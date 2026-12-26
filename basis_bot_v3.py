#!/usr/bin/env python3
"""Bybit 现货多头 + USDT 永续空头，单交易对，Python 3.10+。

实时行情安装 websockets==16.0，可选。未安装时继续使用 REST。
python3 basis_bot_v3.py --demo           纯离线，演示评分
python3 basis_bot_v3.py --rank           只读，扫描并排序

python3 basis_bot_v3.py --once           只用公开行情，模拟一次
python3 basis_bot_v3.py                  持续模拟（默认）
python3 basis_bot_v3.py --help           查看测试网、实盘和只读检查选项

真实订单只接受 DRY_RUN=0 且显式选择目标环境。只适用于独立、单向持仓的
统一账户。不要同时运行旧版。STOP 阻止新开仓，HALT 阻止后续所有写请求。
订单状态未确认或账实不符时先查交易所，切勿删除状态文件来解除保护。
"""
from __future__ import annotations

import argparse
from collections import OrderedDict
import hashlib
import hmac
import http.client
import io
import json
import logging
import os
import re
import queue
import threading
from html.parser import HTMLParser
from statistics import median
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP, getcontext
from pathlib import Path
from typing import Callable

D = Decimal
getcontext().prec = 36
ZERO = D(0)
MIN_BASIS, EXIT_BASIS = D("0.04"), D("0.015")
PROFIT_TAKE_RATIO, FUNDING_CAP_RATIO = D("0.60"), D("0.5")
MIN_FUNDING_CYCLES, STOP_MULT = 8, 2
MIN_NOTIONAL, MAX_NOTIONAL, DAILY_LOSS_LIMIT = D(10), D(30), D(5)
MIN_TURNOVER_24H, MAX_BOOK_SPREAD = D(100000), D("0.02")
DEPTH_BAND, DEPTH_FRACTION = D("0.01"), D("0.5")
MAX_RESIDUAL_USDT = D("0.10")  # 仅允许小于一个下单步长的尾差
MAX_MM_RATE, MIN_LIQ_BUFFER = D("0.70"), D("0.20")
FUNDING_WINDOW_MS = 180_000
SCAN_INTERVAL, POSITION_INTERVAL = 60, 10
BLACKLIST = {"MOVRUSDT"}
MAX_CLOSE_TRIES = 3
MS_DAY = 86_400_000
# 防插针确认：相邻两次有深度的超标观测间隔不超过 MAX_GAP 才计入时长；超过 EXPIRE 没有任何观测则作废重计。
WIDEN_MAX_GAP_MS, WIDEN_EXPIRE_MS = 30_000, 900_000
WIDEN_KEYS = ("widen_since", "widen_ms", "widen_seen", "widen_liquid")
RATE_HINT_MS = 600_000  # 资金费行情中断时，沿用最近一次费率方向的最长时限
MAX_LOSS_RATIO = D("0.12")  # 单笔预计平仓亏损上限，占入场名义额的比例
MANUAL_FREEZE_MS = MS_DAY  # 未核准损益的人工处置，自解锁时刻起冻结新开仓的时长
CN = timezone(timedelta(hours=8))
LOG = logging.getLogger("basis")
HOSTS = {"paper": "https://api.bybit.com", "testnet": "https://api-testnet.bybit.com",
         "live": "https://api.bybit.com"}
TERMINAL = {"Filled", "Cancelled", "PartiallyFilledCanceled", "Rejected", "Deactivated"}
PHASES = {"BUY", "HEDGE", "TRIM", "OPEN", "EXIT", "SETTLE", "MANUAL"}
DEFINITE_REJECT_CODES = {
    10001, 110006, 110007, 110012, 110017, 110020, 110021, 110023, 110044,
    110045, 110090, 110094, 170131, 170136, 170137, 170140, 170148, 170157,
}


class StopBot(RuntimeError):
    """文件、模式或账户身份异常。停止进程，人工核实。"""


class Wait(RuntimeError):
    """暂时不能确定事实。保留原状态，下一轮重新查询。"""


class HedgeBlocked(Wait):
    """现货已核实、尚无空仓，但交易所已不允许按原计划开空。"""


class APIError(Wait):
    def __init__(self, path, code):
        self.code = code
        super().__init__(f"{path} retCode={code}")


def ms():
    return time.time_ns() // 1_000_000


def trading_day(t):
    return datetime.fromtimestamp(t / 1000, CN).date().isoformat()


def num(x) -> Decimal:
    try:
        v = D(str(x))
    except (ValueError, InvalidOperation, TypeError) as exc:
        raise Wait("数字字段缺失或无效") from exc
    if not v.is_finite():
        raise Wait("拒绝非有限数")
    return v


def positive(x):
    v = num(x)
    if v <= 0:
        raise Wait("数量、价格或步长必须大于零")
    return v


def fmt(x):
    s = format(num(x), "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def floor_step(x, step):
    return (num(x) / positive(step)).to_integral_value(rounding=ROUND_DOWN) * num(step)


def ceil_step(x, step):
    return (num(x) / positive(step)).to_integral_value(rounding=ROUND_UP) * num(step)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False, default=fmt).encode("utf-8")


def select_mode(live=False, testnet=False):
    raw = os.environ.get("DRY_RUN", "1")
    if live and testnet:
        raise StopBot("环境选择冲突")
    if live or testnet:
        if raw != "0":
            raise StopBot("交易模式需同时指定 DRY_RUN=0 和 --live 或 --testnet")
        return "live" if live else "testnet"
    if raw.strip().lower() in {"1", "true", "on", "yes"}:
        return "paper"
    raise StopBot("未明确选择交易环境或 DRY_RUN 值无效，已禁止启动")


@dataclass(frozen=True)
class Config:
    mode: str
    legacy: Path
    stop: Path
    halt: Path
    log: Path
    audit: bool = False

    @property
    def paper(self):
        return self.mode == "paper"

    @property
    def state(self):
        return self.legacy.with_name(f"{self.legacy.stem}.{self.mode}.v2.json")

    @classmethod
    def read(cls, mode, audit=False):
        home = Path(os.getenv("BASIS_HOME") or
                    (Path.home() / ".bybit-basis" if mode == "paper" else "/opt/bybit")).expanduser()
        legacy = Path(os.getenv("STATE_FILE", str(home / "state.json"))).expanduser()
        base_log = Path(os.getenv("LOG_FILE", str(home / "bot.log"))).expanduser()
        return cls(mode, legacy, Path(os.getenv("STOP_FILE", str(home / "STOP"))).expanduser(),
                   Path(os.getenv("HALT_FILE", str(home / "HALT"))).expanduser(),
                   base_log.with_name(f"{base_log.stem}.{mode}.log"), audit)

    def stopped(self):
        return self.stop.exists() or (self.mode == "live" and Path("/opt/bybit/STOP").exists())

    def guard(self, entry=False):
        if self.audit or self.halt.exists() or (entry and self.stopped()):
            raise Wait("只读检查、HALT 或禁止开仓标志已生效")


def credentials(mode):
    if mode == "paper":
        return None
    if mode == "testnet":
        path = os.getenv("BYBIT_TESTNET_SECRET_FILE", "/opt/bybit/secret.testnet.json")
    else:
        path = os.getenv("BYBIT_SECRET_FILE", "/opt/bybit/secret.json")
    try:
        raw = json.loads(Path(path).expanduser().read_text("utf-8"))
        if "result" in raw:
            raw = raw["result"]["accounts"][0]
        k, s = raw["api_key"], raw["api_secret"]
        if not all(isinstance(v, str) and v and v.strip() == v for v in (k, s)):
            raise ValueError()
        return k, s
    except (OSError, KeyError, TypeError, ValueError, IndexError) as exc:
        raise StopBot("凭据文件不可用或格式错误，不打印内容") from exc


@contextmanager
def exclusive(path):
    """同一路径只允许一个进程。锁文件兼作状态曾经存在的标记。"""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = path.with_suffix(".lock")
    with lock.open("a+b") as f:
        try:
            f.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise StopBot("无法获取独占锁，另一个实例可能正在运行") from exc
        if f.read(1) and not path.exists():
            raise StopBot("状态文件丢失，保留锁并核对交易所，禁止按空仓启动")
        yield f


class Journal:
    def __init__(self, cfg, account):
        self.cfg, self.path, self.account = cfg, cfg.state, account

    def load(self):
        legacy_loss = ZERO
        if self.cfg.mode == "live":
            paths = {self.cfg.legacy, Path("/opt/bybit/state.json")}
            for path in paths:
                if not path.exists():
                    continue
                try:
                    old = json.loads(path.read_text("utf-8"))
                    pos = old["position"]
                    if pos is not None and pos.get("dry") is not True:
                        raise StopBot("旧版留有实盘或未知仓位，需先核对处理，拒绝自动接管")
                    if pos is None and old["day"] == trading_day(ms()):
                        legacy_loss = min(legacy_loss, num(old["day_pnl"]))
                except (OSError, ValueError, KeyError, AttributeError, TypeError, Wait) as exc:
                    raise StopBot("旧版状态无法验证，停止实盘启动") from exc
        if not self.path.exists():
            cash = num(os.getenv("PAPER_BALANCE", "100")) if self.cfg.paper else ZERO
            if cash < 0:
                raise StopBot("模拟本金不能为负")
            return {"version": 2, "mode": self.cfg.mode, "account": self.account,
                    "daily": {trading_day(ms()): fmt(legacy_loss)}, "balance": fmt(cash),
                    "position": None, "dust": {}, "last_closed": None}
        try:
            env = json.loads(self.path.read_text("utf-8"))
            data = env["data"]
            if not hmac.compare_digest(hashlib.sha256(canonical(data)).hexdigest(), env["sha256"]):
                raise StopBot("状态校验失败，停止运行")
            if (data["version"], data["mode"], data["account"]) != (2, self.cfg.mode, self.account):
                raise StopBot("状态版本、账户或环境不匹配")
            for group in ("daily", "dust"):
                for v in data[group].values():
                    num(v)
            num(data["balance"])
            p = data["position"]
            if p is not None:
                if p["phase"] not in PHASES or not p["symbol"].endswith("USDT"):
                    raise ValueError()
                if p.get("pending") is not None and not p["pending"].get("link"):
                    raise ValueError()
                if p.get("pendings") is not None:
                    if (not isinstance(p["pendings"], list) or p.get("pending") is not None or
                            any(not isinstance(x, dict) or not x.get("link") for x in p["pendings"])):
                        raise ValueError()
                inventory(p)
            return data
        except (ValueError, OSError, TypeError, AttributeError, KeyError, Wait) as exc:
            raise StopBot("状态损坏或结构不完整，停止运行，不会重置仓位") from exc

    def save(self, data):
        if (data["mode"], data["account"]) != (self.cfg.mode, self.account) or self.cfg.audit:
            raise StopBot("阻止跨环境或只读模式写入")
        body = canonical({"data": data, "sha256": hashlib.sha256(canonical(data)).hexdigest()})
        temp = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False) as f:
                temp = f.name
                f.write(body)
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp, self.path)
            if os.name != "nt":
                fd = os.open(self.path.parent, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        except OSError as exc:
            raise StopBot("状态写入失败，立即停机，核对最后订单") from exc
        finally:
            if temp:
                Path(temp).unlink(missing_ok=True)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # 不转发签名请求或 API Key


class KeepAliveHTTPSHandler(urllib.request.HTTPSHandler):
    """线程安全的 TLS Keep-Alive 连接池。只读 GET 空闲断连可换新连接，POST 绝不重试。"""
    IDLE_TTL = 45.0
    MAX_PER_HOST = 8

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()
        self._pool: dict[tuple[str, int], list[tuple[float, http.client.HTTPSConnection]]] = {}

    def _checkout(self, key, timeout):
        now = time.monotonic()
        with self._lock:
            bucket = self._pool.get(key, [])
            while bucket:
                ts, conn = bucket.pop()
                if now - ts < self.IDLE_TTL and getattr(conn, "sock", None) is not None:
                    conn.timeout = timeout
                    if conn.sock is not None:
                        conn.sock.settimeout(timeout)
                    return conn, True
                try:
                    conn.close()
                except OSError:
                    pass
        return http.client.HTTPSConnection(key[0], key[1], timeout=timeout), False

    def _checkin(self, key, conn):
        with self._lock:
            bucket = self._pool.setdefault(key, [])
            if len(bucket) >= self.MAX_PER_HOST:
                _, old = bucket.pop(0)
                try:
                    old.close()
                except OSError:
                    pass
            bucket.append((time.monotonic(), conn))

    def close_all(self):
        with self._lock:
            items = [conn for bucket in self._pool.values() for _, conn in bucket]
            self._pool.clear()
        for conn in items:
            try:
                conn.close()
            except OSError:
                pass

    def https_open(self, req):
        parts = urllib.parse.urlsplit(req.full_url)
        if not parts.hostname:
            raise urllib.error.URLError("缺少目标主机")
        key = (parts.hostname, parts.port or 443)
        target = (parts.path or "/") + ("?" + parts.query if parts.query else "")
        method = req.get_method()
        timeout = getattr(req, "timeout", None) or 6
        headers = {k: v for k, v in req.header_items()}
        headers.setdefault("Host", parts.netloc)
        headers["Connection"] = "keep-alive"
        conn, reused = self._checkout(key, timeout)
        for attempt in range(2):
            try:
                conn.request(method, target, body=req.data, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                if not resp.will_close and 200 <= resp.status < 400:
                    self._checkin(key, conn)
                else:
                    conn.close()
                out = urllib.response.addinfourl(io.BytesIO(raw), resp.headers,
                                                 req.full_url, resp.status)
                out.msg = resp.reason
                return out
            except (OSError, http.client.HTTPException) as exc:
                try:
                    conn.close()
                except OSError:
                    pass
                if attempt == 0 and reused and method == "GET":
                    conn = http.client.HTTPSConnection(key[0], key[1], timeout=timeout)
                    reused = False
                    continue
                raise urllib.error.URLError(exc) from exc


class Bybit:
    """仅访问固定 Bybit 主机。网络层永不重试 POST。"""
    def __init__(self, cfg, creds=None):
        if cfg.mode not in HOSTS or cfg.paper != (creds is None):
            raise StopBot("凭据与模式不匹配")
        self.cfg, self.creds = cfg, creds
        self.account = ("paper" if cfg.paper else
                        hashlib.sha256(creds[0].encode()).hexdigest()[:20])
        self._keepalive = KeepAliveHTTPSHandler()
        self._fee_cache: dict[tuple[str, str], tuple[int, Decimal]] = {}
        self._last_tickers: tuple[int, dict, dict] | None = None

    def close(self):
        self._keepalive.close_all()

    def request(self, method, path, params, private=False):
        if method not in {"GET", "POST"} or not path.startswith("/v5/"):
            raise StopBot("未知请求")
        if method == "POST":
            if (not private or self.cfg.paper or self.cfg.audit or
                    os.getenv("DRY_RUN") != "0" or path not in
                    {"/v5/order/create", "/v5/order/cancel", "/v5/position/set-leverage"}):
                raise StopBot("交易写入已被底层保护拦截")
            entry = path.endswith("set-leverage") or (
                path.endswith("order/create") and params.get("category") == "spot"
                and params.get("side") == "Buy")
            self.cfg.guard(entry)
        if private and (self.cfg.paper or self.creds is None):
            raise StopBot("模拟模式禁止调用私有接口")
        notice = path == "/v5/announcements/index" and method == "GET" and not private
        if not private and not notice and not path.startswith("/v5/market/"):
            raise StopBot("未授权的接口")
        payload = (canonical(params) if method == "POST"
                   else urllib.parse.urlencode(params).encode("ascii"))
        headers = {"Content-Type": "application/json", "User-Agent": "basis-bot/3"}
        if private:
            key, secret = self.creds
            ts, window = str(ms()), "5000"
            sig = hmac.new(secret.encode(), (ts + key + window).encode() + payload,
                           hashlib.sha256).hexdigest()
            headers.update({"X-BAPI-API-KEY": key, "X-BAPI-TIMESTAMP": ts,
                            "X-BAPI-RECV-WINDOW": window, "X-BAPI-SIGN": sig})
        # 公告仅查询主网公开信息。测试网私有请求始终限定在测试网。
        url = HOSTS["paper" if notice else self.cfg.mode] + path
        if method == "GET" and payload:
            url += "?" + payload.decode("ascii")
        req = urllib.request.Request(url, payload if method == "POST" else None,
                                     headers, method=method)
        try:
            with urllib.request.build_opener(NoRedirect, self._keepalive).open(req, timeout=6) as res:
                data = json.loads(res.read(), parse_float=str)
        except (OSError, ValueError, http.client.HTTPException, urllib.error.URLError) as exc:
            raise Wait(f"{path} 请求或响应异常 ({type(exc).__name__})，需核对状态") from exc
        if not isinstance(data, dict) or type(data.get("retCode")) is not int:
            raise Wait(f"{path} 响应结构异常")
        if data["retCode"] != 0:
            raise APIError(path, data["retCode"])
        if not isinstance(data.get("result"), dict):
            raise Wait(f"{path} 响应缺失 result")
        return data["result"]

    def market(self, name, **kw):
        return self.request("GET", "/v5/market/" + name, kw)

    def announcement_page(self, page):
        return self.request("GET", "/v5/announcements/index",
                            {"locale": "en-US", "type": "delistings", "page": page, "limit": 20})

    def get(self, name, **kw):
        return self.request("GET", "/v5/" + name, kw, True)

    def post(self, name, body):
        return self.request("POST", "/v5/" + name, body, True)

    def pages(self, name, **params):
        seen = set()
        for _ in range(100):
            data = self.get(name, **params)
            yield from rows(data)
            cursor = data.get("nextPageCursor")
            if not cursor:
                return
            if cursor in seen:
                raise Wait("查询游标重复")
            seen.add(cursor)
            params["cursor"] = cursor
        raise Wait("查询页数过多，拒绝用不完整结果对账")


def rows(result):
    items = result.get("list")
    if not isinstance(items, list) or any(not isinstance(r, dict) for r in items):
        raise Wait("缺少有效 list，不能当作空列表")
    return items


def single(items):
    items = list(items)
    if len(items) != 1:
        raise Wait("预期唯一一条记录，需重新核对")
    return items[0]


_IO_LOCK = threading.Lock()
_IO_POOL: ThreadPoolExecutor | None = None
_RANK_POOL: ThreadPoolExecutor | None = None


def _io_pool():
    global _IO_POOL
    if _IO_POOL is None or getattr(_IO_POOL, "_shutdown", False):
        with _IO_LOCK:
            if _IO_POOL is None or getattr(_IO_POOL, "_shutdown", False):
                _IO_POOL = ThreadPoolExecutor(max_workers=24, thread_name_prefix="basis-io")
    return _IO_POOL


def _rank_pool():
    global _RANK_POOL
    if _RANK_POOL is None or getattr(_RANK_POOL, "_shutdown", False):
        with _IO_LOCK:
            if _RANK_POOL is None or getattr(_RANK_POOL, "_shutdown", False):
                _RANK_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="basis-rank")
    return _RANK_POOL


def parallel(*calls: Callable):
    if not calls:
        return []
    if len(calls) == 1 or threading.current_thread().name.startswith("basis-io"):
        return [fn() for fn in calls]
    pool = _io_pool()
    futures = [pool.submit(fn) for fn in calls[1:]]
    first = calls[0]()
    return [first, *(f.result() for f in futures)]


# ---------- 盘口、交易规则和同一套盈亏计算 ----------
def ticker(api, category, sym):
    lst = rows(api.market("tickers", category=category, symbol=sym))
    try:
        item = single(t for t in lst if isinstance(t, dict) and t.get("symbol") == sym)
    except (KeyError, TypeError, ValueError) as exc:
        raise Wait("公开行情快照格式无效") from exc
    return item


def instrument(api, cat, sym):
    lst = rows(api.market("instruments-info", category=cat, symbol=sym))
    try:
        item = single(t for t in lst if isinstance(t, dict) and t.get("symbol") == sym)
    except (KeyError, TypeError, ValueError) as exc:
        raise Wait("品种规格快照格式无效") from exc
    return item


def trading_rules(spot, perp, sym):
    try:
        if (spot["status"] != "Trading" or perp["status"] != "Trading" or
                perp["contractType"] != "LinearPerpetual" or perp["settleCoin"] != "USDT" or
                perp["baseCoin"] != spot["baseCoin"] or spot["baseCoin"] + "USDT" != sym or
                spot["quoteCoin"] != "USDT" or perp["quoteCoin"] != "USDT" or
                str(spot.get("stTag", "0")) == "1" or int(spot.get("deliveryTime") or 0) > 0 or
                perp.get("isPreListing") or int(perp.get("deliveryTime") or 0) > 0):
            raise Wait("品种不匹配、ST、预上市或存在下架风险")
        s, l = spot["lotSizeFilter"], perp["lotSizeFilter"]
        return {k: fmt(positive(v)) for k, v in {
            "s_step": s["basePrecision"], "quote_step": s["quotePrecision"],
            "s_min": s["minOrderAmt"], "s_max": s.get("maxMarketOrderQty") or s.get("maxOrderQty"),
            "p_step": l["qtyStep"], "p_min": l["minOrderQty"], "p_value": l["minNotionalValue"],
            "p_max": min(positive(l["maxMktOrderQty"]), positive(l["maxOrderQty"])),
            "tick": perp["priceFilter"]["tickSize"], "interval": perp["fundingInterval"],
        }.items()}
    except (KeyError, TypeError, ValueError) as exc:
        raise Wait("品种交易规则字段缺失或无效") from exc


def book(api, cat, sym):
    result = api.market("orderbook", category=cat, symbol=sym, limit=50)
    if not isinstance(result, dict):
        raise Wait("订单簿快照格式无效")
    try:
        sym_val = result["s"]
        ts_val = int(result["ts"])
        raw_a, raw_b = result["a"], result["b"]
    except (KeyError, TypeError, ValueError) as exc:
        raise Wait("订单簿快照缺少必要字段") from exc
    if sym_val != sym or not -1500 <= ms() - ts_val < 5000:
        raise Wait("盘口时间过旧或品种不一致，请检查时钟")
    out = {"ts": ts_val}
    for key, raw_side in (("a", raw_a), ("b", raw_b)):
        if not isinstance(raw_side, list):
            raise Wait("订单簿档位格式无效")
        try:
            side = [(positive(p), positive(q)) for p, q in raw_side]
        except (TypeError, ValueError) as exc:
            raise Wait("订单簿档位数值无效") from exc
        if not side or side != sorted(side, key=lambda x: x[0], reverse=(key == "b")):
            raise Wait("订单簿为空或顺序错误")
        out[key] = side
    if out["a"][0][0] < out["b"][0][0]:
        raise Wait("盘口交叉")
    return out


def books(api, sym):
    s, l = parallel(lambda: book(api, "spot", sym), lambda: book(api, "linear", sym))
    if abs(s["ts"] - l["ts"]) > 2000:
        raise Wait("现货与永续行情时间差过大")
    return s, l


def walk(levels, amount, by_quote=False):
    """按指定计价金额或基础币数量逐档成交，返回 (基础币数量, 成交额) 或 None。"""
    remain = positive(amount)
    qty = value = ZERO
    for px, size in levels:
        taken = min(remain, px * size if by_quote else size)
        qty += taken / px if by_quote else taken
        value += taken if by_quote else taken * px
        remain -= taken
        if remain <= 0:
            return qty, value
    return None


def cycles_ok(basis, rate):
    return rate >= 0 or basis >= MIN_FUNDING_CYCLES * abs(rate)


def funding_info(tick, rules):
    try:
        minutes = (positive(tick["fundingIntervalHour"]) * 60 if tick.get("fundingIntervalHour")
                   else positive(rules["interval"]))
        return num(tick["fundingRate"]), int(positive(tick["nextFundingTime"])), minutes
    except (KeyError, TypeError, ValueError) as exc:
        raise Wait("资金费行情字段缺失或无效") from exc


def valid_hedge(qty, sell_px, rules):
    return (num(rules["p_min"]) <= qty <= num(rules["p_max"]) and
            qty * sell_px >= num(rules["p_value"]))


def executable(levels, buy):
    """与市价委托相同的滑点保护区间。"""
    top = levels[0][0]
    if buy:
        return [(px, q) for px, q in levels if px <= top * (1 + DEPTH_BAND)]
    return [(px, q) for px, q in levels if px >= top * (1 - DEPTH_BAND)]


def size_plan(s, l, cap, rules, rate, spot_fee, threshold=MIN_BASIS,
              min_notional=MIN_NOTIONAL, max_notional=MAX_NOTIONAL):
    """原策略的 1% 价格区间、较薄侧一半深度和四挡缩量，同时检查退出流动性。"""
    ask, bid = s["a"][0][0], l["b"][0][0]
    if (ask - s["b"][0][0]) / ask > MAX_BOOK_SPREAD:
        return None
    sd = sum(p * q for p, q in s["a"] if p <= ask * (1 + DEPTH_BAND))
    ld = sum(p * q for p, q in l["b"] if p >= bid * (1 - DEPTH_BAND))
    cap = min(cap, max_notional, DEPTH_FRACTION * min(sd, ld))
    for part in map(D, ("1", ".75", ".5", ".25")):
        n = floor_step(cap * part, rules["quote_step"])
        if n < max(min_notional, num(rules["s_min"])):
            continue
        hit = walk(s["a"], n, True)
        if not hit:
            continue
        qty = floor_step(hit[0], rules["s_step"])
        if not ZERO < qty <= num(rules["s_max"]):
            continue
        net = qty * (1 - spot_fee)
        pq = floor_step(net, rules["p_step"])
        # 步长粗时将买入额对齐至现货扣费后可对冲的数量。
        if pq > 0 and (net - pq) * ask > MAX_RESIDUAL_USDT:
            target = ceil_step(pq / (1 - spot_fee), rules["s_step"])
            adjusted = walk(s["a"], target)
            if not adjusted:
                continue
            new_n = ceil_step(adjusted[1], rules["quote_step"])
            if not max(min_notional, num(rules["s_min"])) <= new_n <= n:
                continue
            n = new_n
            qty = floor_step(walk(s["a"], n, True)[0], rules["s_step"])
            net = qty * (1 - spot_fee)
            pq = floor_step(net, rules["p_step"])
        if pq <= 0 or (net - pq) * ask > MAX_RESIDUAL_USDT:
            continue
        spot_cost = walk(s["a"], qty)[1]
        spot_px = spot_cost / qty
        minimum = ceil_step(spot_px * (1 + threshold), rules["tick"])
        sell = walk([(p, q) for p, q in executable(l["b"], False) if p >= minimum], pq)
        if not sell or not valid_hedge(pq, minimum, rules):
            continue
        eff = (sell[1] / pq) / spot_px - 1
        sale = walk(executable(s["b"], False), net)
        cover = walk(executable(l["a"], True), pq)
        if not sale or not cover or sale[1] < num(rules["s_min"]):
            continue
        exit_basis = (cover[1] / pq) / (sale[1] / net) - 1
        if eff >= threshold and cycles_ok(eff, rate) and exit_basis < STOP_MULT * eff:
            return n, eff
    return None


# ---------- P1：行情历史、基差门槛和可解释的机会排序 ----------
BAR_MS = 300_000
MAX_BARS = 288
MIN_BARS = 48
MODEL_HORIZON = 60  # 最多观察接下来 12 根 5 分钟 K 线


def option_int(name, default, lo, hi):
    try:
        v = int(os.environ.get(name, str(default)))
        if lo <= v <= hi:
            return v
    except ValueError:
        pass
    raise StopBot(f"{name} 必须为 {lo} 到 {hi} 的整数")


def option_dec(name, default, lo, hi):
    try:
        v = D(os.environ.get(name, str(default)).strip())
        if v.is_finite() and D(str(lo)) <= v <= D(str(hi)):
            return v
    except (InvalidOperation, ValueError, AttributeError):
        pass
    raise StopBot(f"{name} 必须为 {lo} 到 {hi} 的数字")


@dataclass(frozen=True)
class Options:
    ws: bool = True
    watch: int = 40
    shortlist: int = 8
    min_score: int = 50
    excluded: frozenset = frozenset()
    private_ws: bool = True
    ws_hold_ms: int = 30_000
    concurrent_exit: bool = True
    salvage_partial: bool = True
    maker_exit_ms: int = 0
    harvest_funding: bool = False
    min_basis: Decimal = MIN_BASIS
    exit_basis: Decimal = EXIT_BASIS
    max_entry_floor: Decimal = D("0.10")
    event_basis: Decimal = D("0.08")
    profile_bars: int = 144
    stop_mult: Decimal = D(STOP_MULT)
    protect_pos_widen: bool = True
    widen_confirm_ms: int = 180_000
    max_loss_ratio: Decimal = MAX_LOSS_RATIO
    min_notional: Decimal = MIN_NOTIONAL
    max_notional: Decimal = MAX_NOTIONAL
    daily_loss_limit: Decimal = DAILY_LOSS_LIMIT
    min_turnover: Decimal = MIN_TURNOVER_24H
    max_mm_rate: Decimal = MAX_MM_RATE
    min_liq_buffer: Decimal = MIN_LIQ_BUFFER

    @classmethod
    def read(cls):
        extra = os.getenv("BASIS_BLOCKLIST", "").split(",")
        min_n = option_dec("BASIS_MIN_NOTIONAL", MIN_NOTIONAL, "5", "100000")
        max_n = option_dec("BASIS_MAX_NOTIONAL", MAX_NOTIONAL, "5", "100000")
        if min_n > max_n:
            raise StopBot("BASIS_MIN_NOTIONAL 不能大于 BASIS_MAX_NOTIONAL")
        min_b = option_dec("BASIS_MIN_BASIS", MIN_BASIS, "0.005", "0.50")
        exit_b = option_dec("BASIS_EXIT_BASIS", EXIT_BASIS, "0", "0.20")
        if exit_b >= min_b:
            raise StopBot("BASIS_EXIT_BASIS 必须小于 BASIS_MIN_BASIS")
        max_floor = option_dec("BASIS_MAX_ENTRY_FLOOR", "0.10", "0.04", "0.50")
        if max_floor < min_b:
            raise StopBot("BASIS_MAX_ENTRY_FLOOR 不能小于 BASIS_MIN_BASIS")
        event_b = option_dec("BASIS_EVENT_BASIS", "0.08", "0", "0.50")
        stop_m = option_dec("BASIS_STOP_MULT", STOP_MULT, "0", "20")
        if ZERO < stop_m <= D(1):
            raise StopBot("BASIS_STOP_MULT 须为 0（关闭基差止损）或大于 1 的倍数")
        max_loss = option_dec("BASIS_MAX_LOSS_RATIO", MAX_LOSS_RATIO, "0", "1")
        if ZERO < max_loss < D("0.02"):
            raise StopBot("BASIS_MAX_LOSS_RATIO 须为 0（关闭单笔亏损上限）或不小于 0.02，避免被手续费和点差反复触发")
        return cls(
            ws=bool(option_int("BASIS_WS", 1, 0, 1)),
            watch=option_int("BASIS_WS_LIMIT", 40, 1, 300),
            shortlist=option_int("BASIS_SHORTLIST", 8, 1, 30),
            min_score=option_int("BASIS_MIN_SCORE", 50, 0, 100),
            excluded=frozenset(x.strip().upper() for x in extra if x.strip()),
            private_ws=bool(option_int("BASIS_PRIVATE_WS", 1, 0, 1)),
            ws_hold_ms=option_int("BASIS_WS_HOLD_MS", 30_000, 4_000, 120_000),
            concurrent_exit=bool(option_int("BASIS_CONCURRENT_EXIT", 1, 0, 1)),
            salvage_partial=bool(option_int("BASIS_SALVAGE_PARTIAL", 1, 0, 1)),
            maker_exit_ms=option_int("BASIS_MAKER_EXIT_MS", 0, 0, 15_000),
            harvest_funding=bool(option_int("BASIS_HARVEST_FUNDING", 0, 0, 1)),
            min_basis=min_b,
            exit_basis=exit_b,
            max_entry_floor=max_floor,
            event_basis=event_b,
            profile_bars=option_int("BASIS_PROFILE_BARS", 144, MIN_BARS, MAX_BARS),
            stop_mult=stop_m,
            protect_pos_widen=bool(option_int("BASIS_PROTECT_POS_WIDEN", 1, 0, 1)),
            widen_confirm_ms=option_int("BASIS_WIDEN_CONFIRM_MS", 180_000, 0, 3_600_000),
            max_loss_ratio=max_loss,
            min_notional=min_n,
            max_notional=max_n,
            daily_loss_limit=option_dec("BASIS_DAILY_LOSS_LIMIT", DAILY_LOSS_LIMIT, "0.5", "100000"),
            min_turnover=option_dec("BASIS_MIN_TURNOVER", MIN_TURNOVER_24H, "1000", "500000000"),
            max_mm_rate=option_dec("BASIS_MAX_MM_RATE", MAX_MM_RATE, "0.20", "0.95"),
            min_liq_buffer=option_dec("BASIS_MIN_LIQ_BUFFER", MIN_LIQ_BUFFER, "0.05", "0.80"),
        )


@dataclass(frozen=True)
class Profile:
    count: int
    center: Decimal
    dispersion: Decimal
    movement: Decimal
    wins: int
    episodes: int
    minutes: int


def paired_profile(spot, perp, now, min_basis=MIN_BASIS, exit_basis=EXIT_BASIS, max_bars=MAX_BARS):
    """用同一时间、已结束的连续 K 线。跳过任一边仍未收盘的 K 线。"""
    end = (now // BAR_MS) * BAR_MS - BAR_MS
    bars_cap = max(MIN_BARS, min(MAX_BARS, int(max_bars)))

    def parse(data):
        result = {}
        for candle in data:
            t = int(candle[0])
            if t % BAR_MS or t > end or t <= end - bars_cap * BAR_MS:
                continue
            px = positive(candle[4])
            if t in result and result[t] != px:
                raise Wait("历史 K 线冲突")
            result[t] = px
        return result

    s, l = parse(spot), parse(perp)
    times = []
    t = end if end in s and end in l else end - BAR_MS
    while t in s and t in l:
        times.append(t)
        t -= BAR_MS
    times.reverse()
    if len(times) < MIN_BARS:
        raise Wait(f"双方连续完整 K 线仅 {len(times)} 根，暂不建仓")
    bases = [l[t] / s[t] - 1 for t in times]
    center = median(bases)
    mad = D("1.4826") * median(abs(x - center) for x in bases)
    movement = median(abs(s[t] / s[t - BAR_MS] - 1) for t in times[1:])
    # 只统计从下往上跨过开仓门槛的独立事件。末尾缺少完整观察窗口的不计。
    lengths = []
    windows = 0
    i, horizon = 1, MODEL_HORIZON // 5
    while i + horizon < len(bases):
        if bases[i - 1] < min_basis <= bases[i]:
            windows += 1
            delay = next((j for j in range(1, horizon + 1)
                          if bases[i + j] <= exit_basis), None)
            if delay:
                lengths.append(delay * 5)
            i += horizon + 1
        else:
            i += 1
    minutes = int(median(lengths)) if len(lengths) >= 3 else MODEL_HORIZON
    return Profile(len(times), center, mad, movement, len(lengths), windows, minutes)


class Profiles:
    def __init__(self, api, options=None):
        self.api, self.cache = api, {}
        self.options = options

    def get(self, sym):
        now = ms()
        bucket = now // BAR_MS
        min_b = self.options.min_basis if self.options else MIN_BASIS
        exit_b = self.options.exit_basis if self.options else EXIT_BASIS
        bars_cap = self.options.profile_bars if self.options else MAX_BARS
        key = (sym, min_b, exit_b, bars_cap)
        if key not in self.cache or self.cache[key][0] != bucket:
            def history(cat):
                out = self.api.market("kline", category=cat, symbol=sym, interval="5",
                                      limit=bars_cap + 1, end=bucket * BAR_MS - 1)
                if out.get("symbol", sym) != sym or out.get("category", cat) != cat:
                    raise Wait("历史行情品种不符")
                return out["list"]
            s, p = parallel(lambda: history("spot"), lambda: history("linear"))
            self.cache[key] = bucket, paired_profile(s, p, now, min_b, exit_b, bars_cap)
        return self.cache[key][1]


def funding_count(now, due, interval_minutes, horizon_minutes):
    if due <= now:
        raise Wait("下一结算时间尚未更新")
    left = int(now + horizon_minutes * 60000 - due)
    step = int(positive(interval_minutes) * 60000)
    if not step:
        raise Wait("结算周期无效")
    return 0 if left < 0 else 1 + left // step


def rigid_cost_floor(sf, pf, rate, periods, exit_basis=EXIT_BASIS):
    return exit_basis + 2 * (sf + pf) + max(ZERO, -rate) * periods + D(".005")


def dynamic_floor(hist, sf, pf, rate, periods, min_basis=MIN_BASIS, exit_basis=EXIT_BASIS,
                  max_floor=D("0.10")):
    """min_basis 为不可降低下限，cost_floor 刚性覆盖成本与负资费；统计波动抬升项按 max_floor 封顶防误拦事件型大基差。"""
    excess = max(ZERO, hist.dispersion - D(".0015"))
    volatility = max(ZERO, hist.movement - D(".005")) / 2
    cost_floor = rigid_cost_floor(sf, pf, rate, periods, exit_basis)
    stat_floor = max(min_basis + excess + volatility,
                     hist.center + 3 * hist.dispersion + volatility)
    if max_floor is not None and max_floor > ZERO:
        stat_floor = min(stat_floor, max(min_basis, max_floor))
    return ceil_step(max(min_basis, stat_floor, cost_floor), D(".0001"))


def clamp(x):
    return max(ZERO, min(D(1), x))


@dataclass(frozen=True)
class Opportunity:
    symbol: str
    amount: Decimal
    basis: Decimal
    threshold: Decimal
    score: Decimal
    edge: Decimal
    profile: Profile
    costs: Decimal
    funding: Decimal
    periods: int
    parts: tuple
    plan_spot_px: Decimal = ZERO
    plan_perp_px: Decimal = ZERO

    def key(self):
        return -self.score, -(self.amount * self.edge), self.symbol

    def summary(self):
        h = self.profile
        history = f"{h.wins}/{h.episodes}" if h.episodes else "未观察到完整事件"
        duration = "历史中位数" if h.wins >= 3 else "假设持有"
        return (f"{self.symbol} 评分={self.score}/100 有效基差={self.basis:.2%} "
                f"门槛={self.threshold:.2%} 金额={self.amount:.2f} USDT "
                f"情景净差={self.edge:.2%} 成本预留={self.costs:.2%} 预计资金费={self.funding:+.3%} "
                f"情景净额={self.amount * self.edge:+.3f} USDT "
                f"历史收敛={history} {duration}={h.minutes}分 "
                f"分项[净差/深度/点差/资金/收敛/波动]={'/'.join(map(str, self.parts))}")

    def record(self):
        rec = {"score": fmt(self.score), "entry_floor": fmt(self.threshold),
               "scenario_edge": fmt(self.edge), "observations": self.profile.count,
               "wins": self.profile.wins, "episodes": self.profile.episodes}
        if self.plan_spot_px > ZERO and self.plan_perp_px > ZERO:
            rec["plan"] = {
                "spot_px": fmt(self.plan_spot_px),
                "perp_px": fmt(self.plan_perp_px),
                "basis": fmt(self.basis),
            }
        return rec


def score_plan(sym, s, l, amount, eff, threshold, hist, sf, pf, rate, periods,
               exit_basis=EXIT_BASIS):
    """当前深度下，假设现货价格不变且退出基差回到目标值。不能当作真实利润。"""
    ask, bid = s["a"][0][0], l["b"][0][0]
    sell, cover = s["b"][0][0], l["a"][0][0]
    spread = (ask - sell) / ask + (cover - bid) / cover
    # 进场已按 VWAP 计算。退场只另计超过最佳档的冲击成本。
    raw_buy = walk(s["a"], amount, True)
    if not raw_buy:
        raise Wait("入场现货深度不足")
    spot_vwap = amount / raw_buy[0]
    perp_vwap = spot_vwap * (1 + eff)
    q = raw_buy[0] * (1 - sf)
    sold, covered = walk(s["b"], q), walk(l["a"], q)
    if not (sold and covered):
        raise Wait("退出深度不足")
    impact = max(ZERO, sell - sold[1] / q) / ask + max(ZERO, covered[1] / q - cover) / ask
    bands = [sum(px * sz for px, sz in executable(levels, buy))
             for levels, buy in ((s["a"], True), (l["b"], False),
                                 (s["b"], False), (l["a"], True))]
    liquidity = min(bands) / amount
    costs = 2 * sf + (2 + eff + exit_basis) * pf + impact + D(".001")
    # 当前费率只作情景假设。正收入贡献封顶，所有负支出保留。
    forecast = min(D(".003"), rate * periods * (1 + eff))
    edge = eff - exit_basis - costs + forecast
    convergence = D(hist.wins + 2) / (hist.episodes + 4)
    speed = clamp(1 - D(hist.minutes) / MODEL_HORIZON) if hist.episodes >= 3 else ZERO
    vol_raw = hist.dispersion + hist.movement / 2
    # 事件型大基差（> 8% 且资金费安全）天然伴随脉冲波动，按基差幅度放宽波动惩罚分母，避免只罚波动错失大基差。
    vol_denom = (max(D(".025"), eff * D("0.6"))
                 if (eff > D(".08") and edge > D(".05") and cycles_ok(eff, rate))
                 else D(".025"))
    parts = (
        35 * clamp(edge / D(".05")),
        20 * clamp(liquidity / 8),
        10 * clamp(1 - spread / D(".02")),
        10 * clamp(D(".75") + forecast / D(".02")),
        12 * convergence + 3 * speed,
        10 * clamp(1 - vol_raw / vol_denom),
    )
    points = tuple(x.quantize(D(".01")) for x in parts)
    score = sum(points, ZERO)
    return Opportunity(sym, amount, eff, threshold, score, edge, hist, costs,
                       forecast, periods, points, spot_vwap, perp_vwap)


def evaluate(sym, s, l, cap, rules, t, sf, pf, hist, options=None):
    min_b = options.min_basis if options else MIN_BASIS
    exit_b = options.exit_basis if options else EXIT_BASIS
    max_f = options.max_entry_floor if options else D("0.10")
    event_b = options.event_basis if options else D("0.08")
    min_n = options.min_notional if options else MIN_NOTIONAL
    max_n = options.max_notional if options else MAX_NOTIONAL
    rate, due, interval = funding_info(t, rules)
    now = ms()
    if due <= now + 15_000 or int(t.get("deliveryTime") or 0):
        raise Wait("临近结算或已有下架时间")
    periods = funding_count(now, due, interval, hist.minutes)
    cost_f = rigid_cost_floor(sf, pf, rate, periods, exit_b)
    floor = dynamic_floor(hist, sf, pf, rate, periods, min_b, exit_b, max_floor=max_f)
    top = l["b"][0][0] / s["a"][0][0] - 1
    # 事件型大基差快速通道：基差 >= 8%、资费撑够 >= 8 周期且超刚性成本线 1.5% 以上时，不再被历史统计门槛卡死（后续仍强制校验深度与点差）。
    if (event_b > ZERO and top >= event_b and cycles_ok(top, rate)
            and top >= cost_f + D(".015")):
        floor = min(floor, ceil_step(max(min_b, cost_f, event_b), D(".0001")))
    if top < floor:
        raise Wait(f"当前基差 {top:.2%} 低于动态门槛 {floor:.2%}")
    plan = size_plan(s, l, cap, rules, rate, sf, floor, min_n, max_n)
    if not plan:
        raise Wait("规模、步长、盘口深度或有效基差未通过")
    return score_plan(sym, s, l, *plan, floor, hist, sf, pf, rate, periods, exit_b)


def passes(op, options):
    return op.score >= options.min_score and op.edge > ZERO and op.basis >= op.threshold


def ticker_universe(api, options=None):
    min_turnover = options.min_turnover if options else MIN_TURNOVER_24H
    min_basis = options.min_basis if options else MIN_BASIS
    spot, perp = parallel(
        lambda: rows(api.market("tickers", category="spot")),
        lambda: rows(api.market("tickers", category="linear")))
    index = {r["symbol"]: r for r in spot}
    perp_index = {r["symbol"]: r for r in perp}
    if hasattr(api, "_last_tickers"):
        api._last_tickers = (ms(), index, perp_index)
    watch, signals = [], []
    for t in perp:
        sym = t["symbol"]
        if sym not in index or sym in BLACKLIST or not sym.endswith("USDT"):
            continue
        s = index[sym]
        try:
            if num(s["turnover24h"]) < min_turnover or int(t.get("deliveryTime") or 0):
                continue
            ask, bid = positive(s["ask1Price"]), positive(s["bid1Price"])
            basis = positive(t["bid1Price"]) / ask - 1
            watch.append((basis, sym))
            if (basis >= min_basis and ZERO <= (ask - bid) / ask <= MAX_BOOK_SPREAD
                    and cycles_ok(basis, num(t["fundingRate"]))):
                signals.append((basis, sym))
        except (Wait, TypeError, KeyError, ValueError):
            continue
    return sorted(watch, reverse=True), sorted(signals, reverse=True)


# ---------- P1：Telegram 单向通知。交易线程仅做有界入队，消息不含密钥 ----------
def silent(key, message, cooldown=300):
    return None


class Telegram:
    def __init__(self, mode, token, chat):
        self.mode, self._token, self._chat = mode, token, chat
        self.items = queue.Queue(maxsize=96)
        self.cooldowns = {}
        self.lock = threading.Lock()
        self.shutdown = threading.Event()
        self.thread = threading.Thread(target=self._worker, name="notify", daemon=True)

    @classmethod
    def create(cls, mode):
        if os.getenv("TELEGRAM_ENABLED") != "1":
            return None
        tok = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        dest = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        if (not re.fullmatch(r"\d+:[\w-]{16,}", tok, re.ASCII)
                or not re.fullmatch(r"-?[1-9]\d*|@[A-Za-z0-9_]{5,}", dest)):
            LOG.error("Telegram 配置无效。通知已禁用，交易监控继续。")
            return None
        return cls(mode, tok, dest)

    def publish(self, key, message, cooldown=300):
        now = time.monotonic()
        with self.lock:
            if now < self.cooldowns.get(key, 0):
                return
            try:
                mode = {"paper": "模拟", "testnet": "测试网", "live": "主网"}[self.mode]
                self.items.put_nowait(f"【Bybit · {mode}】{message[:1200]}")
            except queue.Full:
                LOG.warning("通知队列已满，跳过本次推送")
                return
            self.cooldowns[key] = now + cooldown
            if len(self.cooldowns) > 256:
                self.cooldowns = {k: t for k, t in self.cooldowns.items() if t > now}

    def _send(self, message):
        url = "https://api.telegram.org/bot" + self._token + "/sendMessage"
        req = urllib.request.Request(url, canonical({"chat_id": self._chat, "text": message}),
                                     {"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.build_opener(NoRedirect).open(req, timeout=4) as res:
                result = json.loads(res.read(65536))
        except urllib.error.HTTPError as err:
            if err.code == 429:
                result = json.loads(err.read(65536))
            elif err.code >= 500:
                return 2
            else:
                return -1
        if result.get("ok") is True:
            return 0
        if result.get("error_code") == 429:
            return max(1, int(result.get("parameters", {}).get("retry_after", 5)))
        return -1

    def _worker(self):
        while True:
            try:
                item = self.items.get(timeout=.25)
            except queue.Empty:
                if self.shutdown.is_set():
                    return
                continue
            try:
                for idx in range(3):
                    try:
                        delay = self._send(item)
                    except Exception:
                        # urllib 错误可能把 token 放进 URL，不打印异常、URL 或响应。
                        delay = 2 ** idx
                    if delay == 0:
                        break
                    if delay < 0 or idx == 2 or self.shutdown.wait(delay):
                        LOG.warning("Telegram 通知未送达，请检查配置、网络或发送频率")
                        break
            finally:
                self.items.task_done()

    def close(self):
        self.shutdown.set()
        if self.thread.is_alive():
            self.thread.join(4.5)


def telegram_test():
    """由操作人单独选择，发送一次无仓位信息的通知，不访问交易所。"""
    tg = Telegram.create("paper")
    if tg is None:
        raise StopBot("请先启用 Telegram 并正确配置令牌与接收聊天 ID")
    try:
        code = tg._send("【Bybit 基差机器人 v3】通知通道测试。未执行任何交易。")
    except Exception:
        raise StopBot("测试通知请求失败，请检查网络与配置") from None
    if code != 0:
        raise StopBot("Telegram 未确认发送成功，请核查配置或稍后重试")
    print("Telegram 已确认发送测试消息。")
    return 0


# ---------- P1：下架公告和交易品种状态 ----------
class ArticleText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.skip, self.parts = 0, []

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style", "nav", "footer", "header", "aside", "noscript"):
            self.skip += 1

    def handle_endtag(self, tag):
        if tag in ("script", "style", "nav", "footer", "header", "aside", "noscript"):
            self.skip = max(0, self.skip - 1)

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)


def article_text(url, hops=0):
    parts = urllib.parse.urlsplit(url)
    if (parts.scheme != "https" or parts.netloc != "announcements.bybit.com"
            or "/article/" not in parts.path or parts.fragment):
        raise Wait("非官方公告正文地址")
    req = urllib.request.Request(url, headers={"User-Agent": "basis-bot/3"})
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=4) as response:
            content = response.read(2_000_001)
    except urllib.error.HTTPError as exc:
        # en-US 到 en 的语言路径可能跳转。每一跳都必须重新校验主机与 HTTPS。
        if exc.code in (301, 302, 303, 307, 308) and hops < 2 and exc.headers.get("Location"):
            return article_text(urllib.parse.urljoin(url, exc.headers["Location"]), hops + 1)
        raise
    if len(content) > 2_000_000:
        raise Wait("公告正文超出读取上限")
    parser = ArticleText()
    parser.feed(content.decode("utf-8", errors="replace"))
    return " ".join(parser.parts)


def listed_pairs(text):
    """批量公告也可能只涉及 USDC 或其他计价资产。数量核对与 USDT 过滤分开处理。"""
    return {(base, quote) for base, quote in re.findall(
        r"(?<![A-Z0-9])([A-Z0-9]{1,24}?)(?:\s*[/_-]\s*)?"
        r"(USDT|USDC|BTC|ETH|EUR|BRL|TRY|USDE|DAI|USD1)(?![A-Z0-9])", text)}


def notice_pairs(title, description=""):
    """只认交易对和明确的下架语句，避免把别的保证金公告或子串当成下架。"""
    if not re.search(r"\bdelist(?:s|ed|ing)?\b", title, re.I):
        return set()
    if re.search(r"collateral|lending|loan|options?|cancel.{0,16}delist|postpon", title, re.I):
        return set()
    text = title + " " + description
    all_markets = bool(re.search(r"\bdelist\s+\d+\s+token", title, re.I))
    pairs = {base + "USDT" for base, quote in listed_pairs(text) if quote == "USDT" or all_markets}
    for pattern in (r"\b[Nn]otice of ([A-Z0-9]{1,20}) [Dd]elisting\b",
                    r"\b[Dd]elist(?:ing of)? (?:[\w -]+ )?\(([A-Z0-9]{2,18})\)",
                    r"\b[Dd]elist ([A-Z0-9]{2,18})(?= (?:on|from|token|spot)\b|$)"):
        for base in re.findall(pattern, title):
            if base not in ("USDT", "USDC", "SPOT", "USD") and not base.endswith(("USDT", "USDC")):
                pairs.add(base + "USDT")
    return pairs


class RiskList:
    INTERVAL = 300_000
    MAX_AGE = 900_000

    def __init__(self, api, opts, notify):
        self.api, self.opts, self.notify = api, opts, notify
        self.cache = {}
        self.snapshot = (None, frozenset(), 0)
        self.next_try = 0
        self.stop = threading.Event()
        self.thread = None

    def fetch(self):
        cutoff = ms() - 14 * MS_DAY
        names, unresolved, n = set(), 0, 0
        for page in range(1, 6):
            result = self.api.announcement_page(page)
            batch = rows(result)
            if not batch and (page == 1 or n < int(result["total"])):
                raise Wait("下架公告列表为空")
            n += len(batch)
            past = False
            for row in batch:
                if row.get("type", {}).get("key") != "delistings":
                    raise Wait("公告过滤器返回非下架类别")
                if int(row.get("publishTime") or row["dateTimestamp"]) < cutoff:
                    past = True
                    continue
                title = row["title"]
                text = row.get("description") or ""
                targets = notice_pairs(title, text)
                group = re.search(r"(\d+)\s+(?:trading )?(?:token|pair)", title, re.I)
                if group and int(group[1]) > len(listed_pairs(text)):
                    url = row.get("url", "")
                    try:
                        extra = self.cache.get(url)
                        if extra is None:
                            extra = article_text(url)
                        text += " " + extra
                        targets.update(notice_pairs(title, extra))
                        if len(listed_pairs(text)) >= int(group[1]):
                            self.cache[url] = extra
                    except (Wait, OSError, ValueError, http.client.HTTPException):
                        pass
                    if len(listed_pairs(text)) < int(group[1]):
                        unresolved += 1
                names.update(targets)
            if past or n >= int(result["total"]):
                break
        else:
            raise Wait("14 天内的下架公告超出分页上限")
        return frozenset(names), unresolved

    def refresh(self):
        if ms() < self.next_try:
            return
        self.next_try = ms() + 60_000
        try:
            names, unresolved = self.fetch()
        except (Wait, OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
            LOG.warning("公告更新失败 %s，保留上一次名单", type(exc).__name__)
            self.notify("notice-error", "下架公告更新失败，缓存过期后暂停新开仓。")
            return
        old = self.snapshot[1]
        self.snapshot = ms(), names, unresolved
        self.next_try = ms() + self.INTERVAL
        if names != old or unresolved:
            LOG.info("识别到 %s 个下架交易对，%s 条批量公告未完全解析", len(names), unresolved)
        if unresolved:
            self.notify("notice-incomplete", "有批量下架公告未能完整解析，请核查官方公告。")
        if len(self.cache) > 120:
            self.cache.clear()

    def start(self):
        def loop():
            while not self.stop.is_set():
                self.refresh()
                self.stop.wait(5)
        self.thread = threading.Thread(target=loop, name="delistings", daemon=True)
        self.thread.start()

    def ensure(self):
        if self.thread is None:
            self.refresh()
        last, _, unresolved = self.snapshot
        if last is None or not 0 <= ms() - last <= self.MAX_AGE:
            raise Wait("无有效下架公告缓存，暂停新开仓")
        if unresolved and self.api.cfg.mode == "live":
            raise Wait("批量下架公告尚未解析完整，暂停主网开仓")

    def reason(self, sym):
        if sym in BLACKLIST or sym in self.opts.excluded:
            return "本地排除名单"
        if sym in self.snapshot[1]:
            return "交易所下架公告"
        return ""

    def check(self, sym):
        self.ensure()
        reason = self.reason(sym)
        if reason:
            raise Wait(f"{sym} 已拦截，{reason}")

    def close(self):
        self.stop.set()
        if self.thread:
            self.thread.join(0.2)


# ---------- P1：双路公开 WebSocket。只唤醒主循环，永不在行情线程里下单 ----------
class Radar:
    def __init__(self, mode, options, notify=silent):
        self.host = "stream-testnet.bybit.com" if mode == "testnet" else "stream.bybit.com"
        self.options, self.notify = options, notify
        self.lock = threading.Lock()
        self.quit, self.wake, self.ready = threading.Event(), threading.Event(), threading.Event()
        self.tops = {"spot": {}, "linear": {}}
        self.live_cat = {"spot": False, "linear": False}
        self.watch, self.held = (), None
        self.threads = []
        self.armed = {}

    def targets(self, names, held=None):
        names = tuple(dict.fromkeys([held] if held else names))[:self.options.watch]
        with self.lock:
            if self.watch == names and held == self.held:
                return
            self.watch, self.held = names, held
            for cat in self.tops:
                self.tops[cat] = {k: v for k, v in self.tops[cat].items() if k in names}
            self.armed.clear()
            self.wake.clear()
            if names:
                self.ready.set()
            elif not any(self.live_cat.values()):
                self.ready.clear()

    def clear(self, cat):
        with self.lock:
            self.live_cat[cat] = False
            self.tops[cat].clear()
            self.wake.clear()

    def _pair(self, sym, now):
        a, b = self.tops["spot"].get(sym), self.tops["linear"].get(sym)
        if not a or not b:
            return None
        if self.live_cat["spot"] and self.live_cat["linear"]:
            # 双路会话均存活且有心跳时，允许静止侧保留最近有效买一/卖一，避免现货不动、合约急拉漏报。
            hold = self.options.ws_hold_ms
            if (not -1000 <= now - a[0] <= hold or not -1000 <= now - b[0] <= hold or
                    min(now - a[0], now - b[0]) > 6000):
                return None
            return a, b
        if (not -1000 <= now - a[0] <= 4000 or not -1000 <= now - b[0] <= 4000 or
                abs(a[0] - b[0]) > 2000):
            return None
        return a, b

    def receive(self, cat, raw):
        msg = json.loads(raw)
        if msg.get("success") is False or msg.get("retCode", 0) != 0:
            raise Wait("WebSocket 订阅被拒绝")
        if not str(msg.get("topic", "")).startswith("orderbook.1."):
            return
        if msg.get("type") != "snapshot":
            raise Wait("一级盘口收到非快照消息")
        data = msg["data"]
        sym = data["s"]
        if msg["topic"] != "orderbook.1." + sym:
            raise Wait("行情品种与主题不一致")
        ts, now = int(msg["ts"]), ms()
        min_b = self.options.min_basis
        with self.lock:
            if sym not in self.watch:
                return
            prev = self.tops[cat].get(sym)
            if prev and ts < prev[0]:
                return
            if not -1000 <= now - ts <= 4000 or not data["b"] or not data["a"]:
                self.tops[cat].pop(sym, None)
                return
            bid, ask = positive(data["b"][0][0]), positive(data["a"][0][0])
            if bid > ask or num(data["b"][0][1]) <= 0 or num(data["a"][0][1]) <= 0:
                self.tops[cat].pop(sym, None)
                return
            self.tops[cat][sym] = (ts, bid, ask)
            pair = self._pair(sym, now)
            if not pair:
                return
            spot, perp = pair
            if sym == self.held:
                if not prev or prev[1:] != (bid, ask):
                    self.wake.set()
                return
            basis = perp[1] / spot[2] - 1
            if basis < min_b or (spot[2] - spot[1]) / spot[2] > MAX_BOOK_SPREAD:
                self.armed.pop(sym, None)
                return
            last, old = self.armed.get(sym, (0, ZERO))
            if now - last >= 15_000 or abs(basis - old) >= D(".001"):
                self.armed[sym] = now, basis
                self.wake.set()

    def candidates(self):
        now, result = ms(), []
        min_b = self.options.min_basis
        with self.lock:
            for sym in self.watch:
                pair = self._pair(sym, now)
                if not pair:
                    continue
                s, l = pair
                basis = l[1] / s[2] - 1
                if basis >= min_b and (s[2] - s[1]) / s[2] <= MAX_BOOK_SPREAD:
                    result.append((basis, sym))
        return sorted(result, reverse=True)

    @staticmethod
    def batches(symbols):
        batch, used = [], 0
        for sym in sorted(symbols):
            topic = "orderbook.1." + sym
            if len(batch) >= 10 or used + len(topic) + 4 > 20_000:
                yield batch
                batch, used = [], 0
            batch.append(topic)
            used += len(topic) + 4
        if batch:
            yield batch

    def _session(self, conn, cat):
        sent = set()
        ping_at, heard = time.monotonic() + 20, time.monotonic()
        with self.lock:
            self.live_cat[cat] = True
        while not self.quit.is_set():
            with self.lock:
                wanted = set(self.watch)
            for op, names in (("unsubscribe", sent - wanted), ("subscribe", wanted - sent)):
                for args in self.batches(names):
                    conn.send(json.dumps({"op": op, "args": args}))
            sent = wanted
            now = time.monotonic()
            if now >= ping_at:
                conn.send('{"op":"ping"}')
                ping_at = now + 20
            if now - heard > 35:
                raise Wait("WebSocket 静默超时")
            try:
                message = conn.recv(timeout=.6)
            except TimeoutError:
                continue
            heard = time.monotonic()
            self.receive(cat, message)

    def _worker(self, cat, connect):
        backoff = 1
        while not self.quit.is_set():
            if not self.ready.wait(.4) or self.quit.is_set():
                continue
            start = time.monotonic()
            try:
                url = f"wss://{self.host}/v5/public/{cat}"
                with connect(url, open_timeout=6, close_timeout=1, max_size=262144,
                             ping_interval=20, ping_timeout=12, max_queue=128) as conn:
                    LOG.info("WebSocket %s 已连接", cat)
                    self._session(conn, cat)
                backoff = 1
            except Exception as exc:
                self.clear(cat)
                if self.quit.is_set():
                    return
                if time.monotonic() - start >= 60:
                    backoff = 1
                LOG.warning("WebSocket %s 断开 %s，%ss 后重连，REST 仍可用",
                            cat, type(exc).__name__, backoff)
                self.notify("ws-" + cat, f"{cat} 实时行情中断，正在重连。定时扫描仍在运行。")
                self.quit.wait(backoff)
                backoff = min(60, backoff * 2)
            finally:
                self.clear(cat)

    def start(self, connect=None):
        if not self.options.ws:
            return
        if connect is None:
            try:
                from websockets.sync.client import connect
            except ImportError:
                LOG.warning("未安装 websockets。使用 REST 定时扫描，可安装 websockets==16.0。")
                return
        for cat in self.tops:
            worker = threading.Thread(target=self._worker, args=(cat, connect),
                                      name="bybit-" + cat, daemon=True)
            self.threads.append(worker)
            worker.start()

    def close(self):
        self.quit.set()
        self.ready.set()
        self.wake.set()
        for t in self.threads:
            t.join(1.6)


# ---------- P2：私有 WebSocket 实时订单终态确认，减少轮询等待，断线自动回退 REST ----------
class PrivateStream:
    def __init__(self, mode, creds, options, wake=None, notify=silent):
        self.host = "stream-testnet.bybit.com" if mode == "testnet" else "stream.bybit.com"
        self.creds, self.options, self.wake, self.notify = creds, options, wake, notify
        self.cond = threading.Condition()
        self.quit = threading.Event()
        self.connected = False
        self.orders: OrderedDict[str, dict] = OrderedDict()
        self.thread: threading.Thread | None = None

    def auth_payload(self, now_ms=None):
        key, secret = self.creds
        expires = int((ms() if now_ms is None else now_ms) + 10_000)
        sig = hmac.new(secret.encode(), f"GET/realtime{expires}".encode(),
                       hashlib.sha256).hexdigest()
        return {"op": "auth", "args": [key, expires, sig]}

    def receive(self, raw):
        msg = json.loads(raw)
        op = msg.get("op")
        if op in ("auth", "subscribe") and (msg.get("success") is False or msg.get("retCode", 0) != 0):
            raise Wait(f"私有 WebSocket {op} 被拒绝")
        if msg.get("topic") != "order" or not isinstance(msg.get("data"), list):
            return
        woke = False
        with self.cond:
            for row in msg["data"]:
                if not isinstance(row, dict):
                    continue
                link = row.get("orderLinkId")
                if not link:
                    continue
                self.orders[link] = row
                self.orders.move_to_end(link)
                while len(self.orders) > 256:
                    self.orders.popitem(last=False)
                if row.get("orderStatus") in TERMINAL:
                    woke = True
            if woke:
                self.cond.notify_all()
        if woke and self.wake is not None:
            self.wake.set()

    def get_terminal(self, link, wait_s=0.0):
        deadline = time.monotonic() + max(0.0, wait_s)
        with self.cond:
            while True:
                row = self.orders.get(link)
                if row is not None and row.get("orderStatus") in TERMINAL:
                    return row
                remain = deadline - time.monotonic()
                if remain <= 0 or not self.connected or self.quit.is_set():
                    return None
                self.cond.wait(min(remain, 0.15))

    def _session(self, conn):
        conn.send(json.dumps(self.auth_payload()))
        auth_ok = False
        deadline = time.monotonic() + 5.0
        while not auth_ok and time.monotonic() < deadline and not self.quit.is_set():
            raw = conn.recv(timeout=2.5)
            msg = json.loads(raw)
            if msg.get("op") == "auth":
                if msg.get("success") is not True and msg.get("retCode", -1) != 0:
                    raise Wait("私有 WebSocket 鉴权未通过")
                auth_ok = True
            else:
                self.receive(raw)
        if not auth_ok:
            raise Wait("私有 WebSocket 鉴权超时")
        conn.send(json.dumps({"op": "subscribe", "args": ["order"]}))
        with self.cond:
            self.connected = True
        ping_at, heard = time.monotonic() + 20, time.monotonic()
        try:
            while not self.quit.is_set():
                now = time.monotonic()
                if now >= ping_at:
                    conn.send('{"op":"ping"}')
                    ping_at = now + 20
                if now - heard > 35:
                    raise Wait("私有 WebSocket 静默超时")
                try:
                    message = conn.recv(timeout=.6)
                except TimeoutError:
                    continue
                heard = time.monotonic()
                self.receive(message)
        finally:
            with self.cond:
                self.connected = False
                self.cond.notify_all()

    def _worker(self, connect):
        backoff = 1
        while not self.quit.is_set():
            start = time.monotonic()
            try:
                url = f"wss://{self.host}/v5/private"
                with connect(url, open_timeout=6, close_timeout=1, max_size=262144,
                             ping_interval=20, ping_timeout=12, max_queue=128) as conn:
                    LOG.info("私有 WebSocket 已连接并完成鉴权")
                    self._session(conn)
                backoff = 1
            except Exception as exc:
                if self.quit.is_set():
                    return
                if time.monotonic() - start >= 60:
                    backoff = 1
                LOG.warning("私有 WebSocket 断开 %s，%ss 后重连，自动回退 REST 查询",
                            type(exc).__name__, backoff)
                self.quit.wait(backoff)
                backoff = min(60, backoff * 2)

    def start(self, connect=None):
        if not self.options.private_ws or self.creds is None:
            return
        if connect is None:
            try:
                from websockets.sync.client import connect
            except ImportError:
                return
        self.thread = threading.Thread(target=self._worker, args=(connect,),
                                       name="bybit-private", daemon=True)
        self.thread.start()

    def close(self):
        self.quit.set()
        with self.cond:
            self.connected = False
            self.cond.notify_all()
        if self.thread is not None:
            self.thread.join(1.6)


@dataclass
class Inventory:
    spot: Decimal = ZERO
    short: Decimal = ZERO
    cash: Decimal = ZERO       # 有符号成交额减 USDT 手续费，未平仓时不能单独当利润
    spot_px: Decimal = ZERO
    perp_px: Decimal = ZERO
    hedge_ms: int = 0
    last_perp_ms: int = 0
    fees: Decimal = ZERO       # 仅供展示，基础币手续费按对应成交价折算

    @property
    def basis(self):
        return self.perp_px / positive(self.spot_px) - 1

    @property
    def gross(self):
        return self.short * (self.perp_px - self.spot_px)


def has_pending(p):
    return bool(p and (p.get("pending") or p.get("pendings")))


def inventory(p):
    """从已核实的成交记录重算。基础币手续费只扣数量，绝不再扣一次 USDT。"""
    inv, seen = Inventory(), set()
    for f in p["fills"]:
        if f["link"] in seen:
            raise StopBot("重复订单编号")
        seen.add(f["link"])
        q, value = num(f["q"]), num(f["v"])
        if q == 0 and value == 0:
            continue
        if min(q, value) <= 0:
            raise StopBot("成交额或数量无效")
        base, quote = num(f["base_fee"]), num(f["fee"])
        px = value / q
        inv.cash += (value if f["side"] == "Sell" else -value) - quote
        inv.fees += quote + base * px
        if f["cat"] == "spot":
            if f["side"] == "Buy":
                inv.spot_px = px
            inv.spot += (q if f["side"] == "Buy" else -q) - base
        elif f["cat"] == "linear" and base == 0:
            if f["side"] == "Sell":
                inv.perp_px, inv.hedge_ms = px, f["ts"]
            inv.short += q if f["side"] == "Sell" else -q
            inv.last_perp_ms = f["ts"]
        else:
            raise StopBot("不受支持的成交类型")
        if min(inv.spot, inv.short) < 0:
            raise StopBot("成交造成反向仓位，人工核对")
    return inv


def exposure_metrics(p, now_ms=None):
    """从已落盘成交和计划价重算单边暴露金额、暴露时长与进出场滑点，重启不丢失。"""
    spot = short = ref_px = max_exp = ZERO
    unhedged_since = None
    exp_ms = 0
    exit_spot_q = exit_spot_v = exit_perp_q = exit_perp_v = ZERO
    hedge_seen = False
    ordered = sorted(
        (f for f in p.get("fills", []) if num(f["q"]) > ZERO),
        key=lambda x: int(x["ts"]),
    )
    for f in ordered:
        ts = int(f["ts"])
        q, v = num(f["q"]), num(f["v"])
        px = v / q
        if unhedged_since is not None:
            exp_ms += max(0, ts - unhedged_since)
            unhedged_since = ts
        if f["cat"] == "spot":
            ref_px = px
            if f["side"] == "Buy":
                spot += q - num(f["base_fee"])
            else:
                spot -= q + num(f["base_fee"])
                if hedge_seen:
                    exit_spot_q += q
                    exit_spot_v += v
        else:
            if ref_px == ZERO:
                ref_px = px
            if f["side"] == "Sell":
                short += q
                hedge_seen = True
            else:
                short -= q
                exit_perp_q += q
                exit_perp_v += v
        imbalance = abs(spot - short) * ref_px
        if imbalance > max_exp:
            max_exp = imbalance
        if imbalance > MAX_RESIDUAL_USDT:
            if unhedged_since is None:
                unhedged_since = ts
        else:
            unhedged_since = None
    if unhedged_since is not None and now_ms is not None:
        exp_ms += max(0, int(now_ms) - unhedged_since)
    out = {
        "max_exposure_usdt": fmt(max_exp.quantize(D("0.0001"))),
        "exposure_ms": int(exp_ms),
    }
    inv = inventory(p)
    plan = p.get("plan")
    if isinstance(plan, dict) and plan.get("basis") and inv.spot_px > ZERO and inv.perp_px > ZERO:
        entry_slip = (num(plan["basis"]) - inv.basis) * D(10_000)
        out["entry_slippage_bps"] = fmt(entry_slip.quantize(D("0.01")))
    if p.get("exit_plan_basis") and exit_spot_q > ZERO and exit_perp_q > ZERO:
        real_exit_basis = (exit_perp_v / exit_perp_q) / (exit_spot_v / exit_spot_q) - 1
        exit_slip = (real_exit_basis - num(p["exit_plan_basis"])) * D(10_000)
        out["realized_exit_basis"] = fmt(real_exit_basis.quantize(D("0.000001")))
        out["exit_slippage_bps"] = fmt(exit_slip.quantize(D("0.01")))
    return out


def net_profit(inv, funding, spot_proceeds=ZERO, perp_cost=ZERO, sf=ZERO, pf=ZERO):
    return inv.cash + funding + spot_proceeds * (1 - sf) - perp_cost * (1 + pf)


def exit_estimate(p, s, l, funding):
    inv = inventory(p)
    sq = floor_step(inv.spot, p["rules"]["s_step"])
    if not sq or not inv.short:
        raise Wait("两腿数量不足，无法估算平仓")
    a = walk(executable(s["b"], False), sq)
    b = walk(executable(l["a"], True), inv.short)
    if not a or not b:
        raise Wait("平仓深度不足，不用最优报价虚构整笔利润")
    basis = (b[1] / inv.short) / (a[1] / sq) - 1
    net = net_profit(inv, funding, a[1], b[1], num(p["sf"]), num(p["pf"]))
    return basis, net


def margin_risk(wallet, row, ref_px, options=None):
    """监控统一账户维持保证金率及空仓强平价，防止 0% 折算率小币暴涨导致空单被强平。"""
    max_mm = options.max_mm_rate if options else MAX_MM_RATE
    min_buf = options.min_liq_buffer if options else MIN_LIQ_BUFFER
    if isinstance(wallet, dict):
        mm = wallet.get("accountMMRate")
        if mm not in (None, "") and num(mm) >= max_mm:
            return "margin-risk"
    if isinstance(row, dict) and num(row.get("size") or 0) > ZERO:
        liq = row.get("liqPrice")
        if liq not in (None, "", "0", "0.0"):
            liq_px = num(liq)
            mark = max(ref_px, num(row.get("markPrice") or 0))
            if liq_px > ZERO and mark > ZERO and liq_px <= mark * (1 + min_buf):
                return "liq-risk"
    return None


def widen_state(p):
    return tuple(p.get(k) for k in WIDEN_KEYS)


def widen_clear(p):
    for k in WIDEN_KEYS:
        p.pop(k, None)


def widen_confirmed(p, now, liquid, confirm_ms):
    """累计“有真实深度且仍超标”的持续时长，满确认窗口返回 True。

    只有相邻两次有深度的观测、且间隔不超过 WIDEN_MAX_GAP_MS 时才计入时长；
    深度不足或观测中断期间暂停计时而不清零，超过 WIDEN_EXPIRE_MS 没有任何观测则作废重计。
    """
    now = int(now)
    seen = p.get("widen_seen")
    gap = now - int(seen) if seen is not None else None
    if p.get("widen_since") is not None and (gap is None or not 0 <= gap <= WIDEN_EXPIRE_MS):
        widen_clear(p)
    if p.get("widen_since") is None:
        if not liquid:
            return False
        p["widen_since"], p["widen_ms"] = now, 0
    elif liquid and p.get("widen_liquid") and gap <= WIDEN_MAX_GAP_MS:
        p["widen_ms"] = int(p.get("widen_ms", 0)) + gap
    p["widen_seen"], p["widen_liquid"] = now, bool(liquid)
    return bool(liquid) and int(p["widen_ms"]) >= confirm_ms


def exit_reason(p, basis, net, rate, minutes, now, liquid=True, *,
                spot_px=None, next_due=None, options=None,
                rate_hint=None, close_net=None):
    inv = inventory(p)
    exit_b = options.exit_basis if options else EXIT_BASIS
    stop_m = options.stop_mult if options else D(STOP_MULT)
    protect_pos = options.protect_pos_widen if options is not None else True
    confirm_ms = options.widen_confirm_ms if options is not None else 0
    max_loss = options.max_loss_ratio if options is not None else ZERO
    if p["symbol"] in BLACKLIST:
        return "blacklist"
    # 防插针止损，两个触发条件共用同一套“真实深度 + 持续确认窗口”过滤：
    # 1) 基差止损（widened）：资金费 >= 0 时由正资费护盾屏蔽；费率行情中断时沿用最近一次费率方向（rate_hint），
    #    方向完全未知则不屏蔽，但同样必须通过深度和确认窗口，不在行情超时的瞬间市价割肉；
    # 2) 单笔亏损上限（loss-cap）：按盘口逐档估算的平仓净亏损达到入场名义额的 max_loss_ratio，不看资金费方向。
    shield_rate = rate if rate is not None else rate_hint
    shielded = bool(protect_pos and shield_rate is not None and shield_rate >= ZERO)
    over_basis = stop_m > ZERO and basis >= stop_m * inv.basis and not shielded
    loss_cap = max_loss * inv.short * inv.spot_px
    over_loss = loss_cap > ZERO and close_net is not None and close_net <= -loss_cap
    loss_unknown = loss_cap > ZERO and close_net is None and not liquid
    if over_basis or over_loss:
        if widen_confirmed(p, now, liquid, confirm_ms):
            widen_clear(p)
            return "widened" if over_basis else "loss-cap"
    elif loss_unknown and p.get("widen_since") is not None:
        # 深度不足时无法估算亏损，既不能确认也不能排除，暂停计时等待深度恢复。
        widen_confirmed(p, now, False, confirm_ms)
    else:
        widen_clear(p)
    time_to_due = (int(next_due) - now) if next_due is not None else None
    if rate is not None and rate < 0:
        if liquid and time_to_due is not None and 0 < time_to_due <= FUNDING_WINDOW_MS:
            mark_ref = (spot_px * (1 + basis)) if (spot_px and spot_px > ZERO) else inv.perp_px
            imminent_cost = inv.short * mark_ref * abs(rate)
            if (not cycles_ok(inv.basis, rate) or
                    (net is not None and net > ZERO and imminent_cost >= D("0.5") * net)):
                return "funding-imminent"
        if minutes is not None:
            cap_ms = FUNDING_CAP_RATIO * inv.basis / abs(rate) * minutes * 60_000
            if now - inv.hedge_ms >= cap_ms:
                return "funding-cap"
    # 默认收敛即刻止盈锁利（BASIS_HARVEST_FUNDING=0）；仅显式开启时才在临近正资费结算前短暂等待。
    hold_positive_funding = (
        bool(options and options.harvest_funding)
        and rate is not None and rate >= D("0.0005")
        and time_to_due is not None and 0 < time_to_due <= FUNDING_WINDOW_MS
        and basis < inv.basis * D("0.75")
    )
    if hold_positive_funding:
        return None
    price_ratio = (max(D(1), spot_px / inv.spot_px)
                   if (spot_px is not None and spot_px > ZERO and inv.spot_px > ZERO)
                   else D(1))
    scaled_exit = exit_b / price_ratio
    if liquid and basis <= scaled_exit and (net is None or net > ZERO):
        return "converged"
    if liquid and net is not None and net > 0 and net >= PROFIT_TAKE_RATIO * inv.gross:
        return "profit-take"
    return None


# ---------- 交易所实仓与回报 ----------
def get_wallet(api):
    return single(rows(api.get("account/wallet-balance", accountType="UNIFIED")))


def coin_balance(wallet, coin):
    lines = [r for r in wallet["coin"] if r["coin"] == coin]
    if not lines:
        return ZERO
    item = single(lines)
    if num(item.get("spotBorrow") or 0) or num(item.get("borrowAmount") or 0):
        raise Wait(f"{coin} 存在借款，不支持借币账户")
    return num(item["walletBalance"]) - num(item.get("locked") or 0)


def capacity(wallet, max_notional=MAX_NOTIONAL):
    available = num(wallet["totalAvailableBalance"])
    free = coin_balance(wallet, "USDT")
    return max(ZERO, min(max_notional, available / D("2.2"), free / D("2.2")))


def flat_account(api):
    """独立子账户：阻止在未识别的 USDT 仓位或挂单上叠加新仓。"""
    wallet, positions, spot_orders, perp_orders = parallel(
        lambda: get_wallet(api),
        lambda: rows(api.get("position/list", category="linear", settleCoin="USDT")),
        lambda: rows(api.get("order/realtime", category="spot", openOnly=0)),
        lambda: rows(api.get("order/realtime", category="linear", settleCoin="USDT", openOnly=0)))
    if any(num(row["size"]) for row in positions) or spot_orders or perp_orders:
        raise Wait("发现账户已有合约持仓或挂单，禁止新开仓")
    return wallet


def position_row(api, sym):
    result = api.get("position/list", category="linear", symbol=sym)
    row = single(rows(result))
    if row["symbol"] != sym or int(row["positionIdx"]) != 0:
        raise Wait("只支持单向持仓模式")
    return row


def verify_leverage(api, sym):
    before = position_row(api, sym)
    if num(before["size"]) != 0 or before.get("isReduceOnly"):
        raise Wait("合约已有仓位或只能减仓")
    if num(before["leverage"]) == 1:
        return
    try:
        api.post("position/set-leverage", {"category": "linear", "symbol": sym,
                                           "buyLeverage": "1", "sellLeverage": "1"})
    except APIError as e:
        if e.code != 110043:
            raise
    after = position_row(api, sym)
    if num(after["size"]) != 0 or num(after["leverage"]) != 1:
        raise Wait("未能确认杠杆为 1 倍")


def _validate_account_state(api, p, wallet, row, os_, ol, min_basis=MIN_BASIS, retry_sync=False):
    sym = p["symbol"]
    inv = inventory(p)
    expected = num(p["baseline"]) + inv.spot
    actual = coin_balance(wallet, sym[:-4])
    if (retry_sync and actual != expected and p["phase"] == "HEDGE"
            and p["fills"] and 0 <= ms() - int(p["fills"][0]["ts"]) < 1500):
        time.sleep(0.08)
        wallet = get_wallet(api)
        actual = coin_balance(wallet, sym[:-4])
    if os_ or ol:
        raise Wait(f"{sym} 有未完结挂单，等待对账")
    if (num(row["size"]) != inv.short or (inv.short and row["side"] != "Sell")
            or actual != expected):
        raise Wait(f"{sym} 账实不符，禁止重复交易。现货 账/实={expected}/{actual} "
                   f"空仓 账/实={inv.short}/{row['size']}")
    if p["phase"] in {"BUY", "HEDGE"}:
        if num(row.get("leverage") or 0) != 1 or row.get("isReduceOnly"):
            raise HedgeBlocked("开仓前 1 倍杠杆或交易资格校验失败")
        if p["phase"] == "HEDGE":
            floor = max(min_basis, num(p.get("entry_floor", min_basis)))
            required = inv.spot * inv.spot_px * (1 + floor) * (1 + num(p["pf"]))
            if num(wallet.get("totalAvailableBalance") or 0) < required:
                raise HedgeBlocked("买入现货后保证金不足，无法按 1 倍对冲")
    return wallet, row


def account_snapshot(api, p, min_basis=MIN_BASIS, retry_sync=False):
    sym = p["symbol"]
    def opened(cat):
        return rows(api.get("order/realtime", category=cat, symbol=sym, openOnly=0))
    wallet, row, os_, ol = parallel(
        lambda: get_wallet(api), lambda: position_row(api, sym),
        lambda: opened("spot"), lambda: opened("linear"))
    return _validate_account_state(api, p, wallet, row, os_, ol, min_basis, retry_sync)


def account_matches(api, p):
    return account_snapshot(api, p)[0]


def fee_rate(api, category, sym):
    if api.cfg.paper:
        default = "0.001" if category == "spot" else "0.0005"
        rate = num(os.getenv("PAPER_" + category.upper() + "_FEE", default))
    else:
        now = ms()
        cache = getattr(api, "_fee_cache", None)
        if cache is not None:
            hit = cache.get((category, sym))
            if hit is not None and 0 <= now - hit[0] < 300_000:
                return hit[1]
        rates = rows(api.get("account/fee-rate", category=category, symbol=sym))
        rate = num(single(r for r in rates if r["symbol"] == sym)["takerFeeRate"])
        if cache is not None:
            cache[(category, sym)] = (now, rate)
    if not ZERO <= rate < D("0.1"):
        raise Wait("吃单费率无效")
    return rate


def order_body(sym, a):
    body = {"symbol": sym, "category": a["cat"], "side": a["side"], "qty": a["qty"],
            "orderLinkId": a["link"], "orderType": "Market"}
    positive(body["qty"])
    post_only = bool(a.get("post_only"))
    if a["cat"] == "spot":
        body["isLeverage"] = 0
        if post_only:
            if a["side"] != "Sell":
                raise StopBot("现货被动限价仅用于平仓卖出")
            body.update(orderType="Limit", timeInForce="PostOnly",
                        price=fmt(positive(a["limit"])))
        else:
            body["marketUnit"] = "quoteCoin" if a["side"] == "Buy" else "baseCoin"
    elif a["cat"] == "linear":
        body["positionIdx"] = 0
        if a["side"] == "Buy":
            body["reduceOnly"] = True
            if post_only:
                body.update(orderType="Limit", timeInForce="PostOnly",
                            price=fmt(positive(a["limit"])))
        else:
            body.update(orderType="Limit", timeInForce="IOC", price=fmt(positive(a["limit"])))
    else:
        raise StopBot("不支持的下单类型")
    if body["orderType"] == "Market":
        body.update(slippageToleranceType="Percent", slippageTolerance="1.00")
    return body


def convert_third_fees(api, sym, a, fees):
    """兼容 MNT 等第三币种抵扣手续费：实时查询兑 USDT 卖一价折算入账；无法定价时拒绝静默忽略。"""
    base = sym[:-4]
    allowed = {"USDT", base} if a["cat"] == "spot" else {"USDT"}
    third = {coin: num(val) for coin, val in fees.items() if coin not in allowed and num(val) != 0}
    if not third:
        return fees, None
    if api is None or api.cfg.paper:
        raise Wait("模拟模式不支持第三币种手续费")
    usdt_fee = num(fees.get("USDT", 0))
    extra = {}
    for coin, amt in third.items():
        if amt < ZERO:
            raise Wait(f"发现异常负向第三币种手续费 {coin}={amt}")
        t = ticker(api, "spot", coin + "USDT")
        px = positive(t["ask1Price"])
        usdt_fee += amt * px
        extra[coin] = fmt(amt)
    normalized = {k: v for k, v in fees.items() if k in allowed}
    normalized["USDT"] = usdt_fee
    LOG.info("%s 折算第三币种手续费 %s -> 累计 USDT 手续费=%s", sym, extra, fmt(usdt_fee))
    return normalized, extra


def filled(a, q, v, fees, ts, sym, status, extra_fees=None):
    q, v = num(q), num(v)
    if q < 0 or v < 0 or bool(q) != bool(v) or (status == "Filled" and q == 0):
        raise Wait("订单终态与成交数量不一致")
    quote_buy = (a["cat"], a["side"]) == ("spot", "Buy")
    if (v if quote_buy else q) > positive(a["qty"]):
        raise StopBot("成交数量超过委托，需人工复核")
    base = sym[:-4]
    allowed = {"USDT", base} if a["cat"] == "spot" else {"USDT"}
    if any(num(val) and coin not in allowed for coin, val in fees.items()):
        raise Wait("发现第三币种手续费，已暂停，需核对手续费及仓位")
    rec = {"cat": a["cat"], "side": a["side"], "link": a["link"], "id": a.get("id"),
           "q": fmt(q), "v": fmt(v), "base_fee": fmt(fees.get(base, 0)),
           "fee": fmt(fees.get("USDT", 0)), "ts": int(ts), "status": status}
    if extra_fees:
        rec["extra_fees"] = extra_fees
    return rec


def fee_detail(api, sym, a, row, q):
    detail = row.get("cumFeeDetail")
    if isinstance(detail, str) and detail:
        detail = json.loads(detail)
    if isinstance(detail, dict) and detail:
        return detail
    # 旧回报可能没有 cumFeeDetail。逐笔按 execId 去重，须覆盖全部成交。
    fees, seen, total = {}, set(), ZERO
    for f in api.pages("execution/list", category=a["cat"], symbol=sym,
                       orderId=row["orderId"], limit=100):
        if f["orderId"] != row["orderId"] or f["symbol"] != sym or f["side"] != a["side"]:
            raise Wait("成交明细与订单不匹配")
        key = f["execId"]
        if not key or key in seen:
            continue
        seen.add(key)
        total += positive(f["execQty"])
        fee = num(f["execFee"])
        coin = f.get("feeCurrency")
        if not coin and a["cat"] == "linear":
            coin = "USDT"
        if not coin and fee:
            raise Wait("缺少现货手续费币种")
        if coin:
            fees[coin] = fees.get(coin, ZERO) + fee
    if total != q:
        raise Wait("成交明细尚不完整")
    return fees


def _finalize_order_row(api, sym, a, r):
    if (r["orderLinkId"] != a["link"] or r["symbol"] != sym or r["side"] != a["side"]
            or (a.get("id") and r["orderId"] != a["id"])):
        raise StopBot("订单标识不符，立即核对")
    if r["orderStatus"] not in TERMINAL:
        raise Wait(f"订单 {a['link']} 仍在处理中，等待确认最终成交数量")
    q = num(r["cumExecQty"])
    extra = None
    if q == 0:
        if num(r.get("cumExecValue") or 0):
            raise Wait("零成交订单的成交额异常")
        fees, v = {}, ZERO
    else:
        v = positive(r["cumExecValue"])
        raw_fees = fee_detail(api, sym, a, r, q)
        fees, extra = convert_third_fees(api, sym, a, raw_fees)
    return filled({**a, "id": r["orderId"]}, q, v, fees, positive(r["updatedTime"]),
                  sym, r["orderStatus"], extra)


def lookup(api, sym, a, private_ws=None, wait_ws=0.0):
    """优先读取已鉴权的私有 WebSocket 终态推送；缺失或断线时回退 REST，绝不重发 POST。"""
    if private_ws is not None:
        ws_row = private_ws.get_terminal(a["link"], wait_s=wait_ws)
        if ws_row is not None:
            return _finalize_order_row(api, sym, a, ws_row)
    for name in ("order/realtime", "order/history"):
        try:
            window = {}
            if name == "order/history" and ms() - a["sent"] >= 6 * MS_DAY:
                window = {"startTime": a["sent"] - 60_000, "endTime": a["sent"] + MS_DAY}
            data = rows(api.get(name, category=a["cat"], symbol=sym,
                                orderLinkId=a["link"], **window))
        except Wait:
            if name.endswith("realtime"):
                continue
            raise
        if not data:
            continue
        return _finalize_order_row(api, sym, a, single(data))
    raise Wait(f"订单 {a['link']} 终态未知，只查询不重发。请核查交易所")


def simulated(p, a, ob):
    """纸面成交也逐档吃单。被动 PostOnly 若穿过对手盘则模拟拒单撤单，未穿过则按挂单价视可成交量模拟。"""
    spot, buy = a["cat"] == "spot", a["side"] == "Buy"
    if a.get("post_only"):
        limit_px = positive(a["limit"])
        opp = ob["a" if buy else "b"][0][0]
        if (buy and limit_px >= opp) or (not buy and limit_px <= opp):
            return filled(a, ZERO, ZERO, {}, ms(), p["symbol"], "Cancelled")
        req = positive(a["qty"])
        qty = floor_step(req, p["rules"]["s_step" if spot else "p_step"])
        value = qty * limit_px
        fees = {"USDT": value * num(p["sf" if spot else "pf"])}
        return filled(a, qty, value, fees, ms(), p["symbol"], "Filled" if qty else "Cancelled")
    side = ob["a" if buy else "b"]
    if a.get("limit"):
        levels = [(px, q) for px, q in side if px >= num(a["limit"])]
    else:
        levels = executable(side, buy)
    quote = spot and buy
    requested = positive(a["qty"])
    available = sum(((px * q if quote else q) for px, q in levels), ZERO)
    take = min(requested, available)
    qty = value = ZERO
    if take > 0:
        raw = walk(levels, take, quote)
        if raw:
            qty = floor_step(raw[0], p["rules"]["s_step" if spot else "p_step"])
            if qty:
                value = walk(levels, qty)[1]
    if quote:
        fees = {p["symbol"][:-4]: qty * num(p["sf"])}
    else:
        fees = {"USDT": value * num(p["sf" if spot else "pf"])}
    status = "Filled" if qty and take == requested else (
        "PartiallyFilledCanceled" if qty and spot else "Cancelled")
    return filled(a, qty, value, fees, ms(), p["symbol"], status)


# ---------- 结算事件。持仓期间不按经过的秒数摊销。 ----------
def funding_windows(start, end):
    while start <= end:
        right = min(start + 6 * MS_DAY - 1, end)
        yield start, right
        start = right + 1


def public_rates(api, sym, start, end):
    rates = {}
    for left, right in funding_windows(start, end):
        while left <= right:
            data = rows(api.market("funding/history", category="linear", symbol=sym,
                                   startTime=left, endTime=right, limit=200))
            for row in data:
                ts = int(row["fundingRateTimestamp"])
                if row["symbol"] != sym or not left <= ts <= right:
                    raise Wait("资金费历史范围异常")
                rates[ts] = num(row["fundingRate"])
            if len(data) < 200:
                break
            right = min(int(x["fundingRateTimestamp"]) for x in data) - 1
    return rates


def paper_funding(api, p, rates):
    # 使用结算分钟的标记价开盘价近似，准确反映结算方向及当时剩余空仓数量。
    marks = p.setdefault("marks", {})
    result = ZERO
    for ts, rate in sorted(rates.items()):
        qty = sum((num(f["q"]) * (1 if f["side"] == "Sell" else -1)
                   for f in p["fills"] if f["cat"] == "linear" and f["ts"] < ts), ZERO)
        if qty <= 0 or rate == 0:
            continue
        if str(ts) not in marks:
            minute = ts // 60000 * 60000
            candles = api.market("mark-price-kline", category="linear", symbol=p["symbol"],
                                 interval=1, start=minute, end=minute + 59999, limit=1)["list"]
            mark = positive(single(c[1] for c in candles if int(c[0]) == minute))
            marks[str(ts)] = fmt(mark)
        result += qty * num(marks[str(ts)]) * rate
    return result


def ledger_funding(api, sym, start, end):
    events = {}
    for left, right in funding_windows(start, end):
        for r in api.pages("account/transaction-log", accountType="UNIFIED", category="linear",
                           type="SETTLEMENT", currency="USDT", startTime=left, endTime=right, limit=50):
            if r["symbol"] != sym or r["type"] != "SETTLEMENT":
                continue
            ts = int(r["transactionTime"])
            if not start <= ts <= end:
                continue
            key = r["id"]
            if not key or r["currency"] != "USDT":
                raise Wait("资金流水无效")
            item = (ts, num(r["funding"]))
            if key in events and events[key] != item:
                raise Wait("同一资金流水出现冲突")
            events[key] = item
    return list(events.values())


def funding_total(api, p, final=False):
    inv = inventory(p)
    if not inv.hedge_ms:
        return ZERO
    now = ms()
    start, end = inv.hedge_ms, inv.last_perp_ms if final else now
    if now < end - 1500 or end < start:
        raise Wait("交易时间或本机时钟异常")
    expected = {int(t) for t in [*p.get("due_history", []), p["next_due"]]
                if start < int(t) <= end}
    if not api.cfg.paper and final and now < end + 6000:
        raise Wait("已平仓，等待交易所更新结算记录")
    if not api.cfg.paper and final and end < p["next_due"] <= end + 5000 and now < end + 65000:
        raise Wait("临近结算边界，等待实际账单")
    rates = (public_rates(api, p["symbol"], start + 1, end)
             if expected or end - start >= 3_600_000 else {})
    if expected.difference(rates):
        raise Wait("本期公开资金费历史尚未更新")
    if api.cfg.paper:
        return paper_funding(api, p, rates)
    # 正值为收到，负值为支付。以交易所流水为准，覆盖结算边界的短暂时间差。
    events = ledger_funding(api, p["symbol"], start - 5000, min(now, end + 5000))
    for t, rate in rates.items():
        if rate and not any(abs(ts - t) <= 60_000 for ts, _ in events):
            if final and min(t - start, end - t) <= 5000 and now - t > 60_000:
                continue  # 结算边界是否实际收费由账户流水决定
            raise Wait("有待确认的资金费流水，暂停利润止盈及最终记账")
    return sum((fee for _, fee in events), ZERO)


def new_trade(sym, rules, n, sf, pf, baseline, due):
    return {"symbol": sym, "rules": rules, "notional": fmt(n), "sf": fmt(sf), "pf": fmt(pf),
            "baseline": fmt(baseline), "created": ms(), "next_due": due, "phase": "BUY",
            "due_history": [], "fills": [], "pending": None, "reason": "",
            "close_tries": {"spot": 0, "linear": 0}}


def phase_exit(p, reason, plan_exit_basis=None):
    p["phase"], p["reason"] = "EXIT", reason
    if plan_exit_basis is not None and "exit_plan_basis" not in p:
        p["exit_plan_basis"] = fmt(plan_exit_basis)


def can_salvage_partial_hedge(p, inv, min_notional=MIN_NOTIONAL):
    rules = p["rules"]
    floor = num(p.get("entry_floor", MIN_BASIS))
    if inv.short <= ZERO or inv.basis < floor or not valid_hedge(inv.short, inv.perp_px, rules):
        return False
    kept = floor_step(inv.short, rules["s_step"])
    if kept * inv.spot_px * (1 - DEPTH_BAND) < max(num(rules["s_min"]), min_notional):
        return False
    gap = inv.spot - inv.short
    if gap <= ZERO:
        return False
    sale = floor_step(gap, rules["s_step"])
    return (sale > ZERO
            and sale * inv.spot_px * (1 - DEPTH_BAND) >= num(rules["s_min"])
            and (gap - sale) * inv.spot_px <= MAX_RESIDUAL_USDT)


def accept_fill(p, fill, salvage=True, min_notional=MIN_NOTIONAL):
    """确认终态和实际数量后推进一步。未确认前，pending 永远保留。"""
    a = p["pending"]
    if (not a or (fill["link"], fill["cat"], fill["side"]) !=
            (a["link"], a["cat"], a["side"])):
        raise StopBot("回报与待确认订单不匹配")
    p["fills"].append(fill)
    p["pending"] = None
    inv = inventory(p)
    if p["phase"] == "BUY":
        if not inv.spot:
            phase_exit(p, "spot-zero")
        else:
            p["phase"] = "HEDGE"
    elif p["phase"] == "HEDGE":
        gap = inv.spot - inv.short
        if (inv.short != num(a["qty"]) or inv.short <= 0 or gap < 0 or
                gap >= num(p["rules"]["p_step"]) or gap * inv.spot_px > MAX_RESIDUAL_USDT):
            if salvage and gap > 0 and can_salvage_partial_hedge(p, inv, min_notional):
                p["phase"] = "TRIM"
            else:
                phase_exit(p, "hedge-incomplete")
        elif inv.basis < num(p.get("entry_floor", MIN_BASIS)):
            phase_exit(p, "entry-price-drift")
        else:
            p["phase"] = "OPEN"
    elif p["phase"] == "TRIM":
        p["close_tries"]["spot"] += 1
        gap = inv.spot - inv.short
        if ZERO <= gap < num(p["rules"]["p_step"]) and gap * inv.spot_px <= MAX_RESIDUAL_USDT:
            p["close_tries"]["spot"] = 0
            p["phase"] = "OPEN"
        elif gap < 0 or p["close_tries"]["spot"] >= MAX_CLOSE_TRIES:
            phase_exit(p, "hedge-incomplete")
    elif p["phase"] == "EXIT":
        if not (a.get("post_only") and num(fill["q"]) == ZERO):
            if fill["status"] != "Filled" or num(fill["q"]) < num(a["qty"]):
                p["close_tries"][a["cat"]] += 1
            else:
                p["close_batches"] = int(p.get("close_batches", 0)) + 1
    else:
        raise StopBot("当前阶段不允许写入成交")
    LOG.info("%s %s %s %s q=%s v=%s 现货=%s 空仓=%s -> %s", p["symbol"], a["cat"],
             a["side"], fill["status"], fill["q"], fill["v"], fmt(inv.spot),
             fmt(inv.short), p["phase"])


def accept_concurrent_fill(p, a, fill):
    if (p["phase"] != "EXIT" or (fill["link"], fill["cat"], fill["side"]) !=
            (a["link"], a["cat"], a["side"])):
        raise StopBot("并发平仓回报与待确认订单不匹配")
    p["fills"].append(fill)
    if not (a.get("post_only") and num(fill["q"]) == ZERO):
        if fill["status"] != "Filled" or num(fill["q"]) < num(a["qty"]):
            p["close_tries"][a["cat"]] += 1
            p["concurrent_degraded"] = True
        else:
            p["close_batches"] = int(p.get("close_batches", 0)) + 1
    inv = inventory(p)
    LOG.info("%s [并发平仓] %s %s %s q=%s v=%s 现货=%s 空仓=%s", p["symbol"],
             a["cat"], a["side"], fill["status"], fill["q"], fill["v"],
             fmt(inv.spot), fmt(inv.short))


# ---------- 单仓执行器 ----------
class Bot:
    def __init__(self, api, journal, state, options=None, notify=silent):
        self.options = options or Options.read()
        self.profiles, self.notify = Profiles(api, self.options), notify
        self.risks = RiskList(api, self.options, notify)
        self.radar = Radar(api.cfg.mode, self.options, notify)
        self.private_ws = PrivateStream(
            api.cfg.mode, None if api.cfg.paper or api.cfg.audit else api.creds,
            self.options, self.radar.wake, notify)
        self.held_check = {}
        self._fast_tickers = False
        self.api, self.cfg, self.journal, self.state = api, api.cfg, journal, state
        if state["mode"] != self.cfg.mode or state["account"] != api.account:
            raise StopBot("账户或环境不一致")

    def save(self):
        self.journal.save(self.state)

    def daily(self):
        return num(self.state["daily"].get(trading_day(ms()), "0"))

    def audit(self):
        p = self.state["position"]
        LOG.info("环境=%s 当天已结算净盈亏=%s 仓位阶段=%s", self.cfg.mode,
                 fmt(self.daily()), p["phase"] if p else "FLAT")
        if p:
            inv = inventory(p)
            metrics = exposure_metrics(p, ms())
            LOG.info("%s 本地现货=%s 空仓=%s 原因=%s 峰值单边暴露=%s USDT 累计暴露=%sms",
                     p["symbol"], fmt(inv.spot), fmt(inv.short), p["reason"],
                     metrics["max_exposure_usdt"], metrics["exposure_ms"])
            pendings = ([p["pending"]] if p.get("pending")
                        else list(p.get("pendings") or []))
            if pendings:
                if self.cfg.paper:
                    raise StopBot("模拟状态中不应出现未决订单")
                for item in pendings:
                    f = lookup(self.api, p["symbol"], item)
                    LOG.info("未决订单 %s 已查到 %s 数量=%s。只读模式未提交变动",
                             f["link"], f["status"], f["q"])
            elif not self.cfg.paper:
                account_matches(self.api, p)
                LOG.info("该交易对账实一致")
        elif not self.cfg.paper:
            wallet = flat_account(self.api)
            LOG.info("未发现 USDT 永续仓位及现货/USDT 永续挂单，资金上限=%s",
                     fmt(capacity(wallet, self.options.max_notional)))

    @staticmethod
    def _reconcile_manual_fills(api, p, inv, leftover, step_tol):
        """按不超过 7 天的时间窗分段还原人工平仓成交；接口超时/异常时直接抛出 Wait 保留原仓保护。"""
        sym = p["symbol"]
        base = sym[:-4]
        known_ids = {f["id"] for f in p["fills"] if f.get("id")}
        known_links = {f["link"] for f in p["fills"] if f.get("link")}
        need_spot = abs(inv.spot - leftover) > step_tol
        need_perp = inv.short > ZERO
        manual_fills = []
        start_ms = max(0, int(p["created"]) - 1000)
        end_ms = max(start_ms, ms() + 60_000)
        for cat, needed in (("spot", need_spot), ("linear", need_perp)):
            if not needed:
                continue
            grouped = OrderedDict()
            seen_exec = set()
            for left, right in funding_windows(start_ms, end_ms):
                for row in api.pages("execution/list", category=cat, symbol=sym,
                                     startTime=left, endTime=right, limit=100):
                    if not isinstance(row, dict):
                        raise Wait("成交明细格式无效")
                    if row.get("symbol") != sym:
                        continue
                    if row.get("category") and row["category"] != cat:
                        continue
                    if row.get("execType") and row["execType"] != "Trade":
                        continue
                    oid = row.get("orderId") or ""
                    olink = row.get("orderLinkId") or ""
                    if (oid and oid in known_ids) or (olink and olink in known_links):
                        continue
                    eid = row.get("execId") or ""
                    if not oid or not eid or (cat, eid) in seen_exec:
                        continue
                    seen_exec.add((cat, eid))
                    try:
                        side = row["side"]
                        q = positive(row["execQty"])
                        raw_val = row.get("execValue")
                        v = (positive(raw_val) if raw_val not in (None, "")
                             else q * positive(row["execPrice"]))
                        ts = int(positive(row.get("execTime") or ms()))
                        fee = num(row.get("execFee") or 0)
                    except (KeyError, TypeError, ValueError) as exc:
                        raise Wait("成交明细字段缺失或无效") from exc
                    coin = row.get("feeCurrency") or ("USDT" if cat == "linear" else "")
                    if not coin and fee:
                        raise Wait("缺少人工成交手续费币种")
                    g = grouped.get(oid)
                    if g is None:
                        g = {"cat": cat, "side": side, "id": oid, "link": olink,
                             "q": ZERO, "v": ZERO, "ts": ts, "fees": {}}
                        grouped[oid] = g
                    elif g["side"] != side:
                        raise Wait("同一订单方向冲突")
                    g["q"] += q
                    g["v"] += v
                    g["ts"] = max(g["ts"], ts)
                    if coin:
                        g["fees"][coin] = g["fees"].get(coin, ZERO) + fee
            for oid, g in grouped.items():
                fees, extra = convert_third_fees(
                    api, sym, {"cat": cat, "side": g["side"]}, g["fees"])
                rec = {
                    "cat": cat, "side": g["side"],
                    "link": g["link"] or f"manual-{cat}-{oid}",
                    "id": oid, "q": fmt(g["q"]), "v": fmt(g["v"]),
                    "base_fee": fmt(fees.get(base, 0)),
                    "fee": fmt(fees.get("USDT", 0)),
                    "ts": int(g["ts"]), "status": "Filled", "manual": True,
                }
                if extra:
                    rec["extra_fees"] = extra
                manual_fills.append(rec)
        if not manual_fills:
            return None
        manual_fills.sort(key=lambda x: int(x["ts"]))
        merged = list(p["fills"]) + manual_fills
        rec_inv = inventory({"fills": merged})
        if rec_inv.short == ZERO and abs(rec_inv.spot - leftover) <= step_tol:
            return merged, rec_inv
        return None

    def resolve_manual(self):
        """人工在交易所处置完 MANUAL 仓位后，核实无合约持仓、无活动挂单且无可卖现货后安全归档解锁。"""
        if self.cfg.audit:
            raise StopBot("解锁人工状态不可与 --audit 同时使用")
        p = self.state["position"]
        if not p or p["phase"] != "MANUAL":
            raise StopBot("当前没有处于 MANUAL 阶段的状态，无需解锁")
        if has_pending(p):
            if self.cfg.paper:
                raise StopBot("模拟状态中存在异常未决订单")
            self.resolve(p)
        sym = p["symbol"]
        inv = inventory(p)
        rules = p.get("rules") or {}
        s_step = rules.get("s_step")
        step_tol = num(s_step) if s_step else D("0.00000001")
        min_spot_amt = num(rules["s_min"]) if rules.get("s_min") else self.options.min_notional
        baseline = num(p.get("baseline", 0))
        if not self.cfg.paper:
            wallet = flat_account(self.api)
            actual_coin = coin_balance(wallet, sym[:-4])
        else:
            if inv.short > ZERO:
                raise StopBot(f"{sym} 模拟仓位仍持有空仓 {fmt(inv.short)}，不可解锁")
            actual_coin = baseline + inv.spot
        leftover = max(ZERO, actual_coin - baseline)
        sellable = floor_step(leftover, s_step) if s_step else leftover
        bid = ZERO
        if not self.cfg.paper:
            try:
                bid = positive(ticker(self.api, "spot", sym)["bid1Price"])
            except (Wait, KeyError, ValueError, TypeError):
                if sellable > ZERO:
                    raise StopBot(f"{sym} 仍有现货残量 {fmt(leftover)} 且无法获取现货买一价核验可卖性，拒绝盲目解锁")
                bid = inv.spot_px
        else:
            bid = inv.spot_px
        if sellable > ZERO and (bid <= ZERO or sellable * bid >= min_spot_amt):
            est_usdt = fmt((sellable * bid).quantize(D("0.01"))) if bid > ZERO else "未知"
            raise StopBot(
                f"{sym} 账户仍持有可卖出现货 {fmt(leftover)}（约 {est_usdt} USDT >= 最小下单额 "
                f"{fmt(min_spot_amt)} USDT），请先在交易所卖出现货后再执行 --resolve-manual"
            )

        # 先合并已核实的人工成交明细，再按真实最终平仓时点核算持仓期间全部资金费流水；查询异常一律抛出 Wait 保留原仓保护。
        all_fills = list(p["fills"])
        acct_inv = inv
        reconciled = (inv.short == ZERO and abs(inv.spot - leftover) <= step_tol)
        accounting = "local-complete"
        if not reconciled and not self.cfg.paper:
            matched = self._reconcile_manual_fills(self.api, p, inv, leftover, step_tol)
            if matched is not None:
                all_fills, acct_inv = matched
                reconciled = True
                accounting = "reconciled"
        merged_p = {**p, "fills": all_fills}
        funding = funding_total(self.api, merged_p, final=True)
        closed = max((int(f["ts"]) for f in all_fills), default=ms())
        day = trading_day(closed)
        daily = self.state["daily"]
        if reconciled:
            held_val = ZERO
            if leftover > ZERO and bid > ZERO and leftover * bid > MAX_RESIDUAL_USDT:
                held_val = leftover * bid * (1 - num(p.get("sf", 0)))
            net = net_profit(acct_inv, funding) + held_val
            net_str = fmt(net)
            daily[day] = fmt(num(daily.get(day, 0)) + net)
            if self.cfg.paper:
                self.state["balance"] = fmt(num(self.state["balance"]) + net)
        else:
            accounting = "manual-unreconciled"
            net_str = None
            LOG.warning("%s 未能在成交明细中完整还原人工平仓流水，不将单边残缺账面计入当日盈亏，自解锁起 %s 小时内冻结自动新开仓",
                        sym, MANUAL_FREEZE_MS // 3_600_000)

        if actual_coin > ZERO:
            self.state["dust"][sym] = fmt(actual_coin)
        else:
            self.state["dust"].pop(sym, None)
        reason = f"manual-resolved:{p.get('pause', p.get('reason', ''))}".rstrip(":")
        metrics = exposure_metrics(merged_p, closed)
        self.state["last_closed"] = {
            "symbol": sym, "ts": closed, "resolved_ts": ms(), "net": net_str,
            "funding": fmt(funding), "fees": fmt(acct_inv.fees),
            "reason": reason, "accounting": accounting, "fills": all_fills,
            "entry_floor": p.get("entry_floor", fmt(self.options.min_basis)),
            "score": p.get("score"), "metrics": metrics,
        }
        self.state["position"] = None
        self.save()
        LOG.info("已核实账户无挂单、无合约残仓且无可卖现货，归档解锁 %s 原因=%s 记账=%s 净额=%s 现货基准=%s",
                 sym, reason, accounting, net_str or "外部处置未核准（自解锁起冻结新开仓）", fmt(actual_coin))
        return 0

    def rank(self, cap, fast=False):
        if fast:
            signals = self.radar.candidates()
        else:
            watch, signals = ticker_universe(self.api, self.options)
            self.radar.targets([sym for _, sym in watch
                                if not self.risks.reason(sym)])
        LOG.info("%s 初筛 %s 个候选，实时关注 %s 个交易对",
                 "WebSocket" if fast else "全市场", len(signals),
                 len(self.radar.watch) if self.radar.threads else 0)
        if not signals:
            return []
        self.risks.ensure()
        names = []
        for _, sym in signals:
            reason = self.risks.reason(sym)
            if reason:
                LOG.warning("跳过 %s，%s", sym, reason)
                self.notify("risk-" + sym, f"{sym} 触发{reason}，已禁止开仓。", 3600)
            elif len(names) < self.options.shortlist:
                names.append(sym)
        if not names:
            return []

        def assess(sym):
            try:
                return self.quote(sym, cap)[0]
            except (Wait, KeyError, ValueError, TypeError, InvalidOperation) as exc:
                LOG.info("跳过 %s，%s", sym, exc)
                return None

        # 外层候选评估使用独立线程池 _rank_pool，彻底杜绝与内层 _io_pool 嵌套互等死锁。
        pool = _rank_pool()
        self._fast_tickers = not fast
        try:
            ranking = sorted((op for op in pool.map(assess, names) if op), key=Opportunity.key)
        finally:
            self._fast_tickers = False
        for idx, op in enumerate(ranking, 1):
            LOG.info("第%s名 %s %s", idx, op.summary(),
                     "通过" if passes(op, self.options) else "未通过评分或净差条件")
        return ranking

    def quote(self, sym, cap):
        self.risks.check(sym)
        s_info, p_info, sf, pf = parallel(
            lambda: instrument(self.api, "spot", sym), lambda: instrument(self.api, "linear", sym),
            lambda: fee_rate(self.api, "spot", sym), lambda: fee_rate(self.api, "linear", sym))
        rules = trading_rules(s_info, p_info, sym)
        hist = self.profiles.get(sym)
        snap = getattr(self.api, "_last_tickers", None) if self._fast_tickers else None
        if snap and 0 <= ms() - snap[0] < 2000 and sym in snap[1] and sym in snap[2]:
            spot, t = snap[1][sym], snap[2][sym]
        else:
            spot, t = parallel(lambda: ticker(self.api, "spot", sym),
                               lambda: ticker(self.api, "linear", sym))
        if num(spot["turnover24h"]) < self.options.min_turnover:
            raise Wait("现货成交额不足")
        s, l = books(self.api, sym)
        op = evaluate(sym, s, l, cap, rules, t, sf, pf, hist, self.options)
        return op, s, rules, sf, pf, int(t["nextFundingTime"])

    def scan(self, fast=False):
        if self.state["position"] is not None:
            raise StopBot("已有仓位或待对账交易，拒绝重复开仓")
        if self.cfg.stopped() or self.cfg.halt.exists():
            LOG.warning("STOP / HALT 已生效，跳过新开仓")
            return
        today = trading_day(ms())
        last = self.state.get("last_closed")
        if isinstance(last, dict) and last.get("accounting") == "manual-unreconciled":
            # 冻结从解锁时刻起算而不是最后一笔成交的日期：仓位可能昨天进入 MANUAL、今天才解锁，也不因跨过零点而提前解除。
            frozen_from = int(last.get("resolved_ts") or last.get("ts") or 0)
            left_ms = frozen_from + MANUAL_FREEZE_MS - ms()
            if left_ms > 0:
                self.notify("unrec-" + str(frozen_from),
                            f"存在未核准损益的人工处置记录，自解锁起 {MANUAL_FREEZE_MS // 3_600_000} 小时内冻结自动新开仓。",
                            86400)
                LOG.warning("存在未核准损益的人工处置记录，拒绝把未知损益当作零，约 %s 分钟后恢复新开仓",
                            left_ms // 60_000 + 1)
                return
        if self.daily() <= -self.options.daily_loss_limit:
            self.notify("day-" + today, "当日已达净亏损限额，暂停新开仓。", 86400)
            LOG.warning("当日净亏损已达限额，跳过新开仓")
            return
        if self.cfg.paper:
            cap = min(self.options.max_notional, num(self.state["balance"]) / D("2.2"))
        else:
            cap = capacity(flat_account(self.api), self.options.max_notional)
        if cap < self.options.min_notional:
            LOG.info("余额不足，跳过开仓")
            return
        for op in self.rank(cap, fast):
            if not passes(op, self.options):
                continue
            try:
                candidate = self.prepare(op.symbol, cap)
            except (Wait, KeyError, ValueError, TypeError, InvalidOperation) as exc:
                LOG.warning("复核跳过 %s，%s", op.symbol, exc)
                continue
            if candidate is None:
                continue
            # 进入下单阶段后禁止切换到下一个候选。只有主循环能推进订单。
            p, spot_book = candidate
            self.cfg.guard(entry=True)
            self.risks.check(p["symbol"])
            self.state["position"] = p
            self.submit(p, "spot", "Buy", num(p["notional"]), spot_book)
            return

    def prepare(self, sym, cap):
        self.cfg.guard(entry=True)
        self.risks.check(sym)
        baseline = num(self.state["dust"].get(sym, 0))
        if not self.cfg.paper:
            wallet = flat_account(self.api)
            if coin_balance(wallet, sym[:-4]) != baseline:
                raise Wait("存在未归属本程序的现货，不接管")
            cap = min(cap, capacity(wallet, self.options.max_notional))
            if cap < self.options.min_notional:
                return None
            ledger_funding(self.api, sym, ms() - 60_000, ms())
            verify_leverage(self.api, sym)
            stub = new_trade(sym, {}, cap, ZERO, ZERO, baseline, 0)
            cap = min(cap, capacity(account_matches(self.api, stub), self.options.max_notional))
            if cap < self.options.min_notional:
                return None
        # 评分所用的旧盘口绝不直接用于下单，重新读取规则、费率、资金费和盘口。
        op, s, rules, sf, pf, due = self.quote(sym, cap)
        if not passes(op, self.options):
            LOG.info("复核得分不足 %s", op.summary())
            return None
        LOG.info("最终候选 %s", op.summary())
        p = new_trade(sym, rules, op.amount, sf, pf, baseline, due)
        p.update(op.record())
        return p, s

    def held_risk(self, p):
        sym = p["symbol"]
        if self.risks.thread is None:
            self.risks.refresh()
        flag = self.risks.reason(sym)
        if flag:
            self.notify("held-risk-" + sym, f"{sym} 持仓命中{flag}。请核查交易所及可平仓时间。")
        if sym in BLACKLIST:
            return True
        if ms() < self.held_check.get(sym, 0):
            return False
        self.held_check[sym] = ms() + 60_000
        try:
            s, l = parallel(lambda: instrument(self.api, "spot", sym),
                            lambda: instrument(self.api, "linear", sym))
            if s["status"] != "Trading" or l["status"] != "Trading":
                self.notify("offline-" + sym, f"{sym} 一侧可能已停牌，请立即核查两边仓位。")
                LOG.warning("%s 交易状态异常，不能假设两边都能成交", sym)
            elif int(l.get("deliveryTime") or 0) > 0 or int(s.get("deliveryTime") or 0) > 0:
                return True
            if str(s.get("stTag", "0")) == "1":
                self.notify("st-" + sym, f"{sym} 现货新增 ST 风险标记，请尽快检查。")
        except (Wait, KeyError, TypeError, ValueError) as exc:
            LOG.warning("持仓品种风险复核失败 %s，仍执行持仓风控", exc)
        return False

    def submit(self, p, cat, side, qty, ob, price=None):
        if self.state["position"] is not p or has_pending(p):
            raise StopBot("不能覆盖待确认订单")
        allowed = {"BUY": {("spot", "Buy")}, "HEDGE": {("linear", "Sell")},
                   "TRIM": {("spot", "Sell")},
                   "EXIT": {("linear", "Buy"), ("spot", "Sell")}}
        if (cat, side) not in allowed.get(p["phase"], set()):
            raise StopBot("阶段与交易方向不匹配")
        self.cfg.guard(entry=(p["phase"] == "BUY"))
        inv = inventory(p)
        if p["phase"] in {"EXIT", "TRIM"}:
            limit = inv.short if cat == "linear" else inv.spot - inv.short
            if qty > limit:
                raise StopBot("试图超额减仓")
        if p["phase"] == "HEDGE" and qty > inv.spot:
            raise StopBot("试图超额对冲")
        if p["phase"] == "BUY" and not self.options.min_notional <= qty <= self.options.max_notional:
            raise StopBot("现货下单金额超出策略限制")
        a = {"cat": cat, "side": side, "qty": fmt(positive(qty)),
             "link": "bb3-" + uuid.uuid4().hex, "sent": ms(),
             "limit": fmt(price) if price is not None else None}
        body = order_body(p["symbol"], a)
        if self.cfg.paper:
            fill = simulated(p, a, ob)
            p["pending"] = a
            accept_fill(p, fill, self.options.salvage_partial, self.options.min_notional)
            self.save()
            return
        p["pending"] = a
        self.save()  # 原子持久化必须先于任何可能被交易所接受的下单请求
        LOG.info("委托 %s %s %s 数量=%s link=%s", p["symbol"], cat, side, a["qty"], a["link"])
        try:
            response = self.api.post("order/create", body)
        except APIError as exc:
            # 仅处理明确表示没有接受订单的业务拒绝。网络、重复请求、系统异常均查原单。
            if exc.code not in DEFINITE_REJECT_CODES:
                raise
            LOG.error("明确拒单 %s，后续按实际余额对账", exc)
            accept_fill(p, filled(a, 0, 0, {}, ms(), p["symbol"], "Rejected"),
                        self.options.salvage_partial, self.options.min_notional)
            self.save()
            return
        if not response.get("orderId") or response.get("orderLinkId") not in (None, "", a["link"]):
            raise Wait("确认回报缺失或不一致，查询原委托")
        a["id"] = response["orderId"]
        self.save()
        self.resolve(p, wait_ws=0.25)

    def submit_concurrent(self, p, perp_qty, spot_qty, l_ob, s_ob,
                          perp_price=None, spot_price=None, post_only=False):
        """智能并发平仓：双边订单意图先单次原子落盘，再双线程同时发单，任一侧异常均保留原 link 对账。"""
        if self.state["position"] is not p or p["phase"] != "EXIT" or has_pending(p):
            raise StopBot("并发平仓前置状态非法")
        self.cfg.guard(entry=False)
        inv = inventory(p)
        if not (ZERO < perp_qty <= inv.short and ZERO < spot_qty <= inv.spot):
            raise StopBot("并发平仓数量越界")
        now_ts = ms()
        a_perp = {"cat": "linear", "side": "Buy", "qty": fmt(positive(perp_qty)),
                  "link": "bb3-" + uuid.uuid4().hex, "sent": now_ts,
                  "limit": fmt(perp_price) if perp_price is not None else None}
        a_spot = {"cat": "spot", "side": "Sell", "qty": fmt(positive(spot_qty)),
                  "link": "bb3-" + uuid.uuid4().hex, "sent": now_ts,
                  "limit": fmt(spot_price) if spot_price is not None else None}
        if post_only:
            a_perp["post_only"] = True
            a_spot["post_only"] = True
        b_perp = order_body(p["symbol"], a_perp)
        b_spot = order_body(p["symbol"], a_spot)
        if self.cfg.paper:
            f_perp = simulated(p, a_perp, l_ob)
            f_spot = simulated(p, a_spot, s_ob)
            accept_concurrent_fill(p, a_perp, f_perp)
            accept_concurrent_fill(p, a_spot, f_spot)
            self.save()
            return
        p["pending"] = None
        p["pendings"] = [a_perp, a_spot]
        self.save()  # 双腿下单前一次性原子落盘
        LOG.info("并发平仓委托 %s 合约买回=%s(%s) 现货卖出=%s(%s)%s",
                 p["symbol"], a_perp["qty"], a_perp["link"], a_spot["qty"], a_spot["link"],
                 " [PostOnly]" if post_only else "")

        def send_one(intent, body):
            try:
                return ("ok", self.api.post("order/create", body))
            except BaseException as exc:
                return ("err", exc)

        pool = _io_pool()
        fut_perp = pool.submit(send_one, a_perp, b_perp)
        fut_spot = pool.submit(send_one, a_spot, b_spot)
        results = [(a_perp, *fut_perp.result()), (a_spot, *fut_spot.result())]

        remaining = []
        deferred_exc = None
        for intent, tag, outcome in results:
            if tag == "ok":
                if (isinstance(outcome, dict) and outcome.get("orderId")
                        and outcome.get("orderLinkId") in (None, "", intent["link"])):
                    intent["id"] = outcome["orderId"]
                remaining.append(intent)
            elif isinstance(outcome, APIError) and outcome.code in DEFINITE_REJECT_CODES:
                LOG.error("并发平仓单腿明确拒单 %s %s", intent["cat"], outcome)
                accept_concurrent_fill(
                    p, intent, filled(intent, 0, 0, {}, ms(), p["symbol"], "Rejected"))
            else:
                remaining.append(intent)
                if deferred_exc is None or isinstance(outcome, StopBot):
                    deferred_exc = outcome
        self._store_pendings(p, remaining)
        self.save()
        if not remaining:
            if deferred_exc is not None:
                raise deferred_exc
            return
        wait_s = (self.options.maker_exit_ms / 1000.0) if post_only else 0.25
        try:
            self.resolve(p, wait_ws=wait_s)
        except Wait:
            if deferred_exc is not None and not isinstance(deferred_exc, Wait):
                raise deferred_exc
            raise
        if deferred_exc is not None and not isinstance(deferred_exc, Wait):
            raise deferred_exc

    @staticmethod
    def _store_pendings(p, items):
        if not items:
            p["pending"] = None
            p.pop("pendings", None)
        elif len(items) == 1:
            p["pending"] = items[0]
            p.pop("pendings", None)
        else:
            p["pending"] = None
            p["pendings"] = items

    def _cancel_expired_maker(self, sym, a):
        if not a.get("post_only"):
            return
        if ms() - int(a["sent"]) < self.options.maker_exit_ms:
            return
        try:
            self.api.post("order/cancel", {
                "category": a["cat"], "symbol": sym, "orderLinkId": a["link"],
            })
        except (APIError, Wait):
            pass  # 已成交、已撤单或网络抖动时统一以随后的 lookup 终态为准

    def resolve(self, p, wait_ws=0.0):
        if self.cfg.paper:
            raise StopBot("禁止在模拟模式恢复外部订单")
        sym = p["symbol"]
        if p.get("pending") is not None:
            a = p["pending"]
            self._cancel_expired_maker(sym, a)
            f = lookup(self.api, sym, a, self.private_ws, wait_ws=wait_ws)
            accept_fill(p, f, self.options.salvage_partial, self.options.min_notional)
            self.save()
            return
        items = list(p.get("pendings") or [])
        if not items:
            return
        if wait_ws > 0 and all(a.get("post_only") for a in items):
            # 被动限价挂单给足成交窗口；若任一侧未达终态，到期后主动撤单并核对终态。
            deadline = time.monotonic() + wait_ws
            while time.monotonic() < deadline:
                if all(self.private_ws.get_terminal(a["link"], 0.0) is not None for a in items):
                    break
                time.sleep(min(0.1, max(0.01, deadline - time.monotonic())))
        for a in items:
            self._cancel_expired_maker(sym, a)

        def check_one(intent):
            try:
                w = 0.0 if intent.get("post_only") else wait_ws
                return ("ok", lookup(self.api, sym, intent, self.private_ws, wait_ws=w))
            except BaseException as exc:
                return ("err", exc)

        pool = _io_pool()
        futs = [pool.submit(check_one, a) for a in items]
        unresolved = []
        first_err = None
        changed = False
        for a, fut in zip(items, futs):
            tag, res = fut.result()
            if tag == "ok":
                accept_concurrent_fill(p, a, res)
                changed = True
            else:
                unresolved.append(a)
                if first_err is None or isinstance(res, StopBot):
                    first_err = res
        self._store_pendings(p, unresolved)
        if changed or len(unresolved) != len(items):
            self.save()
        if first_err is not None:
            raise first_err

    def hedge(self, p, prefetched=None):
        inv, rules = inventory(p), p["rules"]
        qty = floor_step(inv.spot, rules["p_step"])
        threshold = max(self.options.min_basis, num(p.get("entry_floor", self.options.min_basis)))
        price = ceil_step(inv.spot_px * (1 + threshold), rules["tick"])
        reason = None
        if (not valid_hedge(qty, price, rules) or
                (inv.spot - qty) * inv.spot_px > MAX_RESIDUAL_USDT):
            reason = "unhedgeable-size"
        elif self.risks.reason(p["symbol"]):
            reason = "new-delisting"
        elif ms() - p["fills"][0]["ts"] > 15_000 or self.cfg.stopped():
            reason = "stale-entry-or-stop"
        if not reason:
            if prefetched is not None:
                t_box, ob_box = prefetched
                if isinstance(t_box, tuple) and len(t_box) == 2 and t_box[0] in ("ok", "err"):
                    if t_box[0] == "err":
                        raise t_box[1]
                    t = t_box[1]
                else:
                    t = t_box
                if isinstance(ob_box, tuple) and len(ob_box) == 2 and ob_box[0] in ("ok", "err"):
                    if ob_box[0] == "err":
                        raise ob_box[1]
                    ob = ob_box[1]
                else:
                    ob = ob_box
            else:
                t, ob = parallel(lambda: ticker(self.api, "linear", p["symbol"]),
                                 lambda: book(self.api, "linear", p["symbol"]))
            rate, due, _ = funding_info(t, rules)
            hit = walk([(px, q) for px, q in ob["b"] if px >= price], qty)
            if (not hit or not cycles_ok(hit[1] / qty / inv.spot_px - 1, rate) or
                    int(t.get("deliveryTime") or 0) or due <= ms() + 5000):
                reason = "hedge-quote-changed"
            else:
                p["next_due"] = due
                self.submit(p, "linear", "Sell", qty, ob, price)
                return
        phase_exit(p, reason)
        self.save()

    def trim(self, p):
        """部分对冲保留：仅卖掉未对冲的多余现货，把已锁定高基差的对冲仓位转入 OPEN。"""
        inv, rules = inventory(p), p["rules"]
        gap = inv.spot - inv.short
        if ZERO <= gap < num(rules["p_step"]) and gap * inv.spot_px <= MAX_RESIDUAL_USDT:
            p["close_tries"]["spot"] = 0
            p["phase"] = "OPEN"
            self.save()
            return
        sale = floor_step(gap, rules["s_step"])
        ob = book(self.api, "spot", p["symbol"])
        bid = ob["b"][0][0]
        if (gap < ZERO or sale <= ZERO or sale * bid < num(rules["s_min"])
                or p["close_tries"]["spot"] >= MAX_CLOSE_TRIES):
            phase_exit(p, "hedge-incomplete")
            self.save()
            return
        self.submit(p, "spot", "Sell", sale, ob)

    def monitor(self, p, acct=None):
        sym = p["symbol"]
        # 最高优先级：统一账户维持保证金率与合约强平价直接来自账户快照，绝不能被任何公开行情/现货盘口故障阻塞。
        if acct is not None:
            m_reason = margin_risk(acct[0], acct[1], ZERO, self.options)
            if m_reason:
                LOG.warning("%s 触发统一账户保证金/强平预警 %s，立即紧急减仓", sym, m_reason)
                phase_exit(p, m_reason)
                self.save()
                return
        try:
            if self.held_risk(p):
                phase_exit(p, "delist")
                self.save()
                return
        except Wait as exc:
            LOG.warning("%s 持仓规则复查暂不可用，继续执行风控与价差检查 %s", sym, exc)
        try:
            t = ticker(self.api, "linear", sym)
            if int(t.get("deliveryTime") or 0):
                phase_exit(p, "delist")
                self.save()
                return
            ask1 = num(t.get("ask1Price") or 0)
            if acct is not None and ask1 > ZERO:
                m_reason = margin_risk(acct[0], acct[1], ask1, self.options)
                if m_reason:
                    LOG.warning("%s 触发统一账户保证金/强平预警 %s，立即紧急减仓", sym, m_reason)
                    phase_exit(p, m_reason)
                    self.save()
                    return
            if not t.get("fundingIntervalHour"):
                spec = instrument(self.api, "linear", sym)
                p["rules"]["interval"] = fmt(positive(spec["fundingInterval"]))
            rate, due, minutes = funding_info(t, p["rules"])
            now = ms()
            p["last_rate"], p["last_rate_ts"] = fmt(rate), now
            if due > now and due != p["next_due"]:
                if p["next_due"] <= now:
                    p["due_history"].append(p["next_due"])
                p["next_due"] = due
                self.save()
        except (Wait, KeyError, ValueError, TypeError) as exc:
            rate = minutes = None
            LOG.warning("资金费行情不可用，仍检查价差和止损 %s", exc)
        rate_hint = None
        if rate is None and p.get("last_rate") is not None:
            if 0 <= ms() - int(p.get("last_rate_ts") or 0) <= RATE_HINT_MS:
                rate_hint = num(p["last_rate"])
        try:
            funding = funding_total(self.api, p)
        except (Wait, KeyError, ValueError, TypeError) as exc:
            funding = None
            LOG.warning("暂不使用利润止盈 %s", exc)
        try:
            s, l = books(self.api, sym)
        except Wait:
            if acct is not None:
                try:
                    l_only = book(self.api, "linear", sym)
                    m_reason = margin_risk(acct[0], acct[1], l_only["a"][0][0], self.options)
                except Wait:
                    m_reason = None
                if m_reason:
                    LOG.warning("%s 现货盘口异常期间触发保证金/强平预警 %s，立即紧急减仓", sym, m_reason)
                    phase_exit(p, m_reason)
                    self.save()
                    return
            raise
        if acct is not None:
            m_reason = margin_risk(acct[0], acct[1], l["a"][0][0], self.options)
            if m_reason:
                LOG.warning("%s 触发统一账户保证金/强平预警 %s，立即双边减仓", sym, m_reason)
                phase_exit(p, m_reason)
                self.save()
                return
        liquid = True
        try:
            basis, estimate = exit_estimate(p, s, l, funding or ZERO)
            net = estimate if funding is not None and rate is not None else None
        except Wait as exc:
            # 流动性不足时禁止用一档价止盈。扩大止损和资金费时限仍生效。
            LOG.warning("%s", exc)
            basis = l["a"][0][0] / s["b"][0][0] - 1
            net, liquid, estimate = None, False, None
        LOG.info("%s 成交基差=%.4f%% 退出基差=%.4f%% 预计净盈亏=%s 已结资金费=%s",
                 sym, inventory(p).basis * 100, basis * 100,
                 fmt(net) if net is not None else "待确认",
                 fmt(funding) if funding is not None else "待确认")
        prev_widen = widen_state(p)
        reason = exit_reason(p, basis, net, rate, minutes, ms(), liquid,
                             spot_px=s["b"][0][0], next_due=p.get("next_due"),
                             options=self.options, rate_hint=rate_hint, close_net=estimate)
        if reason:
            widen_clear(p)
            phase_exit(p, reason, plan_exit_basis=basis)
            self.save()
        elif widen_state(p) != prev_widen:
            if p.get("widen_since") is not None and p.get("widen_since") != prev_widen[0]:
                LOG.warning("%s 基差扩大至 %.2f%%（预计平仓净盈亏 %s），进入 %ss 防插针确认观察窗口",
                            sym, basis * 100, fmt(estimate) if estimate is not None else "待确认",
                            self.options.widen_confirm_ms // 1000)
            self.save()

    def pause(self, p, note):
        inv = inventory(p)
        exposure = f"现货={fmt(inv.spot)} 空仓={fmt(inv.short)}"
        p["phase"], p["pause"] = "MANUAL", note
        self.save()
        self.notify("manual-" + p["symbol"], f"{p['symbol']} 人工核对，{note}（{exposure}）。")
        raise StopBot(f"{p['symbol']} {note}（{exposure}），保留仓位和成交记录，请人工核实")

    def _check_emergency_margin(self, p, acct):
        """在未决委托已确认且账实一致后，为所有仍持有空仓的阶段检查最新保证金/强平风险，支持普通退出升级为紧急减仓。"""
        if acct is None or p["phase"] not in {"TRIM", "OPEN", "EXIT"}:
            return
        inv = inventory(p)
        if inv.short <= ZERO:
            return
        m_reason = margin_risk(acct[0], acct[1], ZERO, self.options)
        if not m_reason and isinstance(acct[1], dict) and acct[1].get("liqPrice") not in (None, "", "0", "0.0"):
            try:
                ask1 = positive(ticker(self.api, "linear", p["symbol"])["ask1Price"])
                m_reason = margin_risk(acct[0], acct[1], ask1, self.options)
            except (Wait, KeyError, TypeError, ValueError) as exc:
                # 卖一价缺失只是少一个参考价，不能中断整轮：账户快照里的标记价已在上一步检查过，后续平仓步骤照常执行。
                LOG.warning("%s 合约卖一价不可用，本轮仅按账户快照评估强平风险 %s", p["symbol"], exc)
        if not m_reason:
            return
        sym = p["symbol"]
        if p["phase"] != "EXIT":
            LOG.warning("%s 在 %s 阶段触发统一账户保证金/强平预警 %s，立即转入紧急退出",
                        sym, p["phase"], m_reason)
            p["emergency_risk"] = m_reason
            phase_exit(p, m_reason)
            self.save()
        elif not p.get("emergency_risk"):
            LOG.warning("%s 退出途中触发保证金/强平预警 %s，升级为紧急减仓（保留初始退出原因 %s）",
                        sym, m_reason, p["reason"])
            p["emergency_risk"] = m_reason
            p["concurrent_degraded"] = True
            self.save()
            self.notify("margin-escalate-" + str(p["created"]),
                        f"{sym} 退出途中触发 {m_reason}，已升级为紧急优先平空（剩余现货={fmt(inv.spot)} 空仓={fmt(inv.short)}）。")

    def close_step(self, p):
        """智能并发平仓：先检查是否已满足安全结算；未平完时正常深度同步发单、薄深度自动分批、异常时优先平空兜底。"""
        inv, rules = inventory(p), p["rules"]
        sym = p["symbol"]
        s_step, p_step = rules["s_step"], rules["p_step"]
        min_spot_val = num(rules["s_min"])
        min_perp_qty, min_perp_val = num(rules["p_min"]), num(rules["p_value"])
        excess = inv.spot - inv.short
        sale = floor_step(max(ZERO, excess), s_step)
        emergency_margin = (p.get("reason") in {"margin-risk", "liq-risk"}
                            or bool(p.get("emergency_risk")))

        # 0) 先检查是否已经全部结清，避免恰好在第 N 批完成归零后被批次上限误拦进 MANUAL。
        if inv.short == ZERO and sale == ZERO:
            if inv.spot * inv.spot_px > MAX_RESIDUAL_USDT:
                self.pause(p, "剩余现货超出允许尾差")
            p["phase"] = "SETTLE"
            self.save()
            return

        est_notional = max(
            num(p.get("notional", 30)),
            inv.spot * max(inv.spot_px, D(1)),
            inv.short * max(inv.perp_px, D(1)),
        )
        max_exit_fills = max(
            120,
            int(ceil_step(est_notional / max(min_spot_val, D(1)), D(1))) * 4 + 20,
        )
        if int(p.get("close_batches", 0)) >= max_exit_fills:
            self.pause(p, "分批平仓累计成交笔数已达安全上限")

        # 1) 若并发部分成交导致空仓多于现货（存在裸空敞口），最高优先级先只减仓买回空单。
        if excess < ZERO:
            if p["close_tries"]["linear"] >= MAX_CLOSE_TRIES:
                self.pause(p, "合约减仓次数已达上限（现货少于空仓）")
            if floor_step(inv.short, p_step) != inv.short:
                self.pause(p, "剩余空仓数量不符合步长")
            try:
                l_ob = book(self.api, "linear", sym)
            except Wait as exc:
                if self.cfg.paper or not emergency_margin:
                    raise
                LOG.warning("%s 合约盘口异常（%s），强平预警下直接市价减仓裸空", sym, exc)
                l_ob = None
            self.submit(p, "linear", "Buy", inv.short, l_ob)
            return

        # 2) 双边均有待平仓位且启用智能并发平仓（且前序并发未出现部分成交/拒单退化）时，评估整体或分批并发。
        spot_total = floor_step(inv.spot, s_step)
        if (self.options.concurrent_exit and not p.get("concurrent_degraded")
                and inv.short > ZERO and spot_total > ZERO
                and floor_step(inv.short, p_step) == inv.short
                and p["close_tries"]["linear"] < MAX_CLOSE_TRIES
                and p["close_tries"]["spot"] < MAX_CLOSE_TRIES):
            try:
                s_ob, l_ob = books(self.api, sym)
            except Wait as exc:
                LOG.warning("%s 双边盘口暂不可用（%s），降级为分步先平合约空仓", sym, exc)
                s_ob = l_ob = None
            if s_ob is not None and l_ob is not None:
                s_bid, l_ask = s_ob["b"][0][0], l_ob["a"][0][0]
                if (self.options.maker_exit_ms > 0
                        and not emergency_margin
                        and p["reason"] in {"converged", "profit-take"}
                        and not p.get("maker_tried")
                        and spot_total * s_bid >= min_spot_val
                        and abs(spot_total - inv.short) * s_bid <= MAX_RESIDUAL_USDT):
                    p["maker_tried"] = True
                    self.submit_concurrent(p, inv.short, spot_total, l_ob, s_ob,
                                           perp_price=l_ob["b"][0][0], spot_price=s_ob["a"][0][0],
                                           post_only=True)
                    return
                s_avail = sum((q for _, q in executable(s_ob["b"], False)), ZERO)
                l_avail = sum((q for _, q in executable(l_ob["a"], True)), ZERO)
                if (spot_total * s_bid >= min_spot_val
                        and s_avail >= spot_total and l_avail >= inv.short):
                    self.submit_concurrent(p, inv.short, spot_total, l_ob, s_ob)
                    return
                # 流动性不足以一次吃穿时，自动计算满足最小下单额与剩余可平额的分批并发数量。
                coarse = max(num(s_step), num(p_step))
                batch = floor_step(min(s_avail, l_avail, inv.short, spot_total) * D("0.8"), coarse)
                min_rem_perp = ceil_step(max(min_perp_qty, min_perp_val / l_ask), p_step)
                min_rem_spot = ceil_step(min_spot_val / (s_bid * (1 - DEPTH_BAND)), s_step)
                max_safe_batch = floor_step(
                    min(inv.short - min_rem_perp, spot_total - min_rem_spot), coarse)
                if max_safe_batch > ZERO and batch > max_safe_batch:
                    batch = max_safe_batch
                rem_spot = floor_step(inv.spot - batch, s_step)
                rem_perp = inv.short - batch
                if (batch >= min_perp_qty and batch * l_ask >= min_perp_val
                        and batch * s_bid >= min_spot_val
                        and rem_perp >= min_perp_qty and rem_perp * l_ask >= min_perp_val
                        and rem_spot * s_bid * (1 - DEPTH_BAND) >= min_spot_val):
                    LOG.info("%s 1%% 盘口深度不足以整单平仓，自动切换分批并发平仓 本批=%s", sym, fmt(batch))
                    self.submit_concurrent(p, batch, batch, l_ob, s_ob)
                    return

        # 3) 分步安全兜底：强平预警或现货盘口异常时优先买回合约空仓消除爆仓风险，随后合并卖出现货。
        if (sale > 0 and not (emergency_margin and inv.short > ZERO)
                and (not inv.short or excess * inv.spot_px > MAX_RESIDUAL_USDT)):
            bid = None
            try:
                ob = book(self.api, "spot", sym)
                bid = ob["b"][0][0]
            except Wait as exc:
                ob = None
                if inv.short:
                    LOG.warning("%s 现货盘口暂不可用（%s），优先减仓买回合约空单", sym, exc)
                elif self.cfg.paper:
                    raise
                else:
                    try:
                        bid = positive(ticker(self.api, "spot", sym)["bid1Price"])
                    except (Wait, KeyError, ValueError, TypeError):
                        if not emergency_margin or inv.spot_px <= ZERO:
                            raise exc
                        bid = inv.spot_px
                    LOG.warning("%s 现货盘口暂不可用（%s），改用参考买价 %s 市价卖出现货",
                                sym, exc, fmt(bid))
            if bid is not None:
                remaining = floor_step(inv.spot - sale, s_step)
                can_split = not inv.short or remaining * bid * (1 - DEPTH_BAND) >= min_spot_val
                if can_split and sale * bid >= min_spot_val:
                    if p["close_tries"]["spot"] >= MAX_CLOSE_TRIES:
                        self.pause(p, "现货卖出次数已达上限")
                    self.submit(p, "spot", "Sell", sale, ob)
                    return
                if not inv.short:
                    self.pause(p, "剩余现货低于最小成交额，未视作已卖出")
        if inv.short:
            if p["close_tries"]["linear"] >= MAX_CLOSE_TRIES:
                self.pause(p, "合约减仓次数已达上限")
            if floor_step(inv.short, p_step) != inv.short:
                self.pause(p, "剩余空仓数量不符合步长")
            try:
                ob = book(self.api, "linear", sym)
            except Wait as exc:
                if self.cfg.paper or not emergency_margin:
                    raise
                LOG.warning("%s 合约盘口异常（%s），强平预警下直接市价只减仓平空", sym, exc)
                ob = None
            self.submit(p, "linear", "Buy", inv.short, ob)
            return
        if sale or inv.spot * inv.spot_px > MAX_RESIDUAL_USDT:
            self.pause(p, "剩余现货超出允许尾差")
        p["phase"] = "SETTLE"
        self.save()

    def settle(self, p):
        inv = inventory(p)
        if (has_pending(p) or inv.short or inv.spot >= num(p["rules"]["s_step"]) or
                inv.spot * inv.spot_px > MAX_RESIDUAL_USDT):
            raise StopBot("不可结算未完成的仓位")
        funding = funding_total(self.api, p, final=True)
        net = net_profit(inv, funding)
        closed = max((f["ts"] for f in p["fills"]), default=ms())
        day = trading_day(closed)
        daily = self.state["daily"]
        daily[day] = fmt(num(daily.get(day, 0)) + net)
        if self.cfg.paper:
            self.state["balance"] = fmt(num(self.state["balance"]) + net)
        sym = p["symbol"]
        if inv.spot:
            self.state["dust"][sym] = fmt(num(p["baseline"]) + inv.spot)
            LOG.warning("%s 剩余不可下单尾差 %s，按零变现价值记账", sym, fmt(inv.spot))
        metrics = exposure_metrics(p, closed)
        self.state["last_closed"] = {"symbol": sym, "ts": closed, "net": fmt(net),
                                     "funding": fmt(funding), "fees": fmt(inv.fees),
                                     "reason": p["reason"], "fills": p["fills"],
                                     "entry_floor": p.get("entry_floor", fmt(self.options.min_basis)),
                                     "score": p.get("score"), "metrics": metrics}
        self.state["position"] = None
        self.save()
        slip_info = ""
        if "exit_slippage_bps" in metrics:
            slip_info = f"，退出滑点 {metrics['exit_slippage_bps']}bps"
        self.notify("close-" + str(p["created"]),
                    f"{sym} 已结算，原因 {p['reason']}，净盈亏 {net:+.4f} USDT，"
                    f"资金费 {funding:+.4f}，暴露 {metrics['exposure_ms']}ms{slip_info}，"
                    f"当日 {num(daily[day]):+.4f} USDT。")
        LOG.info("已结算 %s 原因=%s 净盈亏=%s 交易费折算=%s 资金费=%s 峰值暴露=%sUSDT/%sms 当日净盈亏=%s",
                 sym, p["reason"], fmt(net), fmt(inv.fees), fmt(funding),
                 metrics["max_exposure_usdt"], metrics["exposure_ms"], daily[day])

    def tick(self, fast=False):
        if self.cfg.audit:
            self.audit()
            return
        if self.cfg.halt.exists():
            raise Wait("HALT 已生效，暂停所有交易动作，现存风险须自行核实")
        if self.state["position"] is None:
            self.scan(fast)
        for _ in range(256):
            p = self.state["position"]
            if not p:
                return
            if p["phase"] == "MANUAL":
                raise StopBot(f"需要人工复核 {p['symbol']} {p['pause']}")
            if has_pending(p):
                self.resolve(p)
            acct = None
            prefetched_hedge = None
            if not self.cfg.paper:
                try:
                    hedge_expired = (
                        p["phase"] == "HEDGE" and bool(p["fills"])
                        and (ms() - int(p["fills"][0]["ts"]) > 15_000 or self.cfg.stopped())
                    )
                    if p["phase"] == "HEDGE" and not hedge_expired:
                        # 仅在 15s 对冲窗口内并发预取合约行情；超过窗口后直接核账回退，绝不等待无用行情。
                        sym = p["symbol"]
                        def _capture_wait(fn):
                            try:
                                return ("ok", fn())
                            except Wait as exc:
                                return ("err", exc)
                        wallet, row, os_, ol, t_box, ob_box = parallel(
                            lambda: get_wallet(self.api),
                            lambda: position_row(self.api, sym),
                            lambda: rows(self.api.get("order/realtime", category="spot", symbol=sym, openOnly=0)),
                            lambda: rows(self.api.get("order/realtime", category="linear", symbol=sym, openOnly=0)),
                            lambda: _capture_wait(lambda: ticker(self.api, "linear", sym)),
                            lambda: _capture_wait(lambda: book(self.api, "linear", sym)),
                        )
                        acct = _validate_account_state(
                            self.api, p, wallet, row, os_, ol, self.options.min_basis, retry_sync=True)
                        prefetched_hedge = (t_box, ob_box)
                    else:
                        acct = account_snapshot(self.api, p, self.options.min_basis)
                except HedgeBlocked:
                    if p["phase"] != "HEDGE" or has_pending(p) or inventory(p).short:
                        raise
                    phase_exit(p, "hedge-precondition-changed")
                    self.save()
                    continue
                self._check_emergency_margin(p, acct)
            phase = p["phase"]
            if phase == "BUY":
                # 未写下单意图前就被 STOP / 本地检查阻止。已有意图绝不从此分支重发。
                if p["fills"]:
                    raise StopBot("BUY 阶段存在异常成交")
                phase_exit(p, "buy-not-submitted")
                self.save()
            elif phase == "HEDGE":
                self.hedge(p, prefetched=prefetched_hedge)
            elif phase == "TRIM":
                self.trim(p)
            elif phase == "OPEN":
                if not p.get("open_reported"):
                    inv = inventory(p)
                    metrics = exposure_metrics(p, ms())
                    p["open_reported"] = True
                    self.save()
                    slip_note = (f"，入场滑点 {metrics['entry_slippage_bps']}bps"
                                 if "entry_slippage_bps" in metrics else "")
                    self.notify("open-" + str(p["created"]),
                                f"{p['symbol']} 双边仓位已核实，现货 {fmt(inv.spot)}，"
                                f"空仓 {fmt(inv.short)}，基差 {inv.basis:.2%}，"
                                f"建仓暴露 {metrics['exposure_ms']}ms{slip_note}，"
                                f"评分 {p.get('score', '未记录')}。")
                self.monitor(p, acct=acct)
                if p["phase"] == "OPEN":
                    return
            elif phase == "EXIT":
                if p["reason"] not in {"converged", "profit-take"}:
                    self.notify("risk-exit-" + str(p["created"]),
                                f"{p['symbol']} 触发风险退出或回退，原因 {p['reason']}，正在核对成交。")
                self.close_step(p)
            elif phase == "SETTLE":
                self.settle(p)
                return
            else:
                raise StopBot("无法识别当前状态")
        raise Wait("单轮步骤已达上限，将从最近确认状态恢复")


def demonstration():
    """完全离线的样例。与实际扫描调用同一评分及动态门槛逻辑。"""
    now = ms()
    ts = (now // BAR_MS - 1) * BAR_MS
    s = [[ts - i * BAR_MS, "1", "1", "1", "1"] for i in range(144)]
    rules = {"s_step": ".0001", "p_step": ".001", "quote_step": ".01",
             "tick": ".0001", "s_min": "5", "p_min": ".001", "s_max": "10000",
             "p_max": "10000", "p_value": "5", "interval": "60"}
    opts = Options.read()
    print("离线演示 · 全部为合成数据 · 仅展示筛选，不访问网络或提交交易")
    demo = [
        ("ALPHAUSDT", "1.06", "0.0001", 800, ".001", "normal"),
        ("BETAUSDT", "1.08", "-0.004", 68, ".018", "volatile"),
        ("GAMMAUSDT", "1.045", "0", 400, ".004", "persistent"),
        ("DELTAUSDT", "1.041", "0", 65, ".016", "volatile"),
    ]
    result = []
    for sym, price, rate, depth, spread, mode in demo:
        bid, d = D(price), D(spread)
        spot = {"a": [(D(1), D(depth))], "b": [(1 - d, D(depth))]}
        perp = {"a": [(bid + d, D(depth))], "b": [(bid, D(depth))]}
        t = {"fundingRate": rate, "nextFundingTime": now + 120000, "fundingIntervalHour": "1"}
        def past(i):
            if mode == "normal":
                return "1.05" if i % 20 == 5 else "1.003"
            if mode == "persistent":
                return "1.057"
            return "1.017" if i % 2 == 0 else "1.002"
        l = [[row[0], "1", "1", "1", past(i)] for i, row in enumerate(s)]
        try:
            prof = paired_profile(s, l, now, opts.min_basis, opts.exit_basis)
            op = evaluate(sym, spot, perp, opts.max_notional, rules, t, D(".001"), D(".0005"), prof, opts)
            result.append(op)
        except Wait as exc:
            print(f"跳过 {sym}，{exc}")
    for i, op in enumerate(sorted(result, key=Opportunity.key), 1):
        print(f"{i}.", "通过" if passes(op, opts) else "未通过", op.summary())
    return 0


def run_loop(bot, once):
    cfg, state, radar = bot.cfg, bot.state, bot.radar
    fast, next_full = False, 0.0
    first = True
    if not once:
        radar.start()
        bot.private_ws.start()
        if state["position"]:
            radar.targets([], state["position"]["symbol"])
            bot.risks.start()
    while True:
        started = time.monotonic()
        had_position = bool(state["position"])
        radar.wake.clear()
        if not fast and not had_position:
            next_full = started + SCAN_INTERVAL
        try:
            bot.tick(fast=fast)
        except (Wait, KeyError, ValueError, TypeError, InvalidOperation, TimeoutError) as exc:
            p = state["position"]
            phase = p["phase"] if p else "FLAT"
            sym = p["symbol"] if p else ""
            settling = (p and phase == "SETTLE" and p["fills"]
                        and ms() - p["fills"][-1]["ts"] < 15_000)
            if settling:
                LOG.info("%s 等待最终结算确认", sym)
            else:
                LOG.error("本轮暂停 %s %s 仓位阶段=%s", type(exc).__name__, exc, phase)
            pendings = ([p["pending"]] if p and p.get("pending")
                        else list((p or {}).get("pendings") or []))
            if pendings:
                oldest = min(int(x["sent"]) for x in pendings)
                if ms() - oldest >= 6000:
                    bot.notify("pending-" + sym, f"{sym} 委托状态待确认，已禁止重发和新开仓。", 120)
            elif not settling:
                # 不转发原始异常消息，避免错误信息夹带密钥、URL 或账户数据。
                bot.notify("paused-" + phase,
                           f"{sym} 本轮暂停，阶段 {phase}，请查看本地日志及账户。")
            if once:
                return 2
        if once:
            return 0
        if first:
            first = False
            if bot.risks.thread is None:
                bot.risks.start()
        p = state["position"]
        fast = False
        if p:
            radar.targets([], p["symbol"])
            pendings = ([p["pending"]] if p.get("pending")
                        else list(p.get("pendings") or []))
            if pendings or p["phase"] != "OPEN" or cfg.halt.exists():
                oldest = min((int(x["sent"]) for x in pendings), default=ms())
                slow = cfg.halt.exists() or (bool(pendings) and ms() - oldest > 30000)
                # 私有 WebSocket 推送终态时可立即唤醒，无需固定死等 2s。
                radar.wake.wait(10 if slow else 2)
                continue
            deadline = started + POSITION_INTERVAL
            minimum = 2
        else:
            if had_position:
                radar.targets([])
                next_full = time.monotonic() + SCAN_INTERVAL
            deadline, minimum = next_full, 4
        # 限制行情触发的 REST 频率。始终保留独立的全市场定时扫描。
        wait = max(0, deadline - time.monotonic())
        if radar.wake.wait(wait):
            time.sleep(max(0, min(deadline, started + minimum) - time.monotonic()))
            fast = not p and time.monotonic() < deadline
        if time.monotonic() - started < .3:
            time.sleep(.3)


def run(cfg, once, resolve_manual=False):
    options = Options.read()
    api = Bybit(cfg, credentials(cfg.mode))
    journal = Journal(cfg, api.account)
    cfg.log.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(cfg.log, encoding="utf-8")])
    LOG.info("basis bot v3+ 环境=%s 状态=%s 只读=%s", cfg.mode, cfg.state, cfg.audit)
    try:
        with exclusive(cfg.state) as lock:
            state = journal.load()
            notifier = None if (cfg.audit or resolve_manual) else Telegram.create(cfg.mode)
            notify = notifier.publish if notifier else silent
            bot = Bot(api, journal, state, options, notify)
            if cfg.audit:
                bot.audit()
                return 0
            if resolve_manual:
                return bot.resolve_manual()
            if not cfg.state.exists():
                bot.save()
            if os.fstat(lock.fileno()).st_size == 0:
                lock.write(b"2")
                lock.flush()
                os.fsync(lock.fileno())
            if notifier:
                notifier.thread.start()
            try:
                return run_loop(bot, once)
            except StopBot:
                notify("halt", "保护停机，检查持仓、订单和本地日志。")
                raise
            finally:
                bot.private_ws.close()
                bot.radar.close()
                bot.risks.close()
                if notifier:
                    notifier.close()
    finally:
        api.close()


def read_only_rank():
    """临时模拟账户，仅输出本轮排名，不创建仓位、状态或通知。"""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    opts = Options.read()
    cfg = Config.read("paper", True)
    api = Bybit(cfg)
    try:
        bot = Bot(api, None, {"mode": "paper", "account": "paper", "position": None}, opts)
        cap = min(opts.max_notional, num(os.getenv("PAPER_BALANCE", "100")) / D("2.2"))
        ranking = bot.rank(cap)
        if not ranking:
            LOG.info("本轮没有通过深度、历史与下架检查的候选")
        return 0
    finally:
        api.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Bybit 基差机器人。默认只用公开行情模拟。",
                                     allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live", action="store_true", help="主网实盘，另需 DRY_RUN=0")
    mode.add_argument("--testnet", action="store_true", help="Bybit 测试网，另需 DRY_RUN=0")
    opts = parser.add_mutually_exclusive_group()
    opts.add_argument("--once", action="store_true", help="仅模拟，执行一轮后退出")
    opts.add_argument("--audit", action="store_true", help="只读核对状态，不下单、不改仓位")
    opts.add_argument("--resolve-manual", action="store_true",
                      help="核实交易所无残余合约仓位与挂单后，归档解锁 MANUAL 状态")
    opts.add_argument("--rank", action="store_true", help="仅公开行情，打印当轮评分，无交易和通知")
    opts.add_argument("--demo", action="store_true", help="合成行情演示，不联网，无交易和通知")
    opts.add_argument("--telegram-test", action="store_true", help="仅向配置好的聊天发送一次测试消息")
    args = parser.parse_args(argv)
    try:
        if args.telegram_test:
            if args.live or args.testnet:
                raise StopBot("通知自检必须独立使用")
            return telegram_test()
        if args.rank or args.demo:
            if args.testnet or args.live:
                raise StopBot("演示和只读排名不可与账户模式同时使用")
            return demonstration() if args.demo else read_only_rank()
        cfg = Config.read(select_mode(args.live, args.testnet), args.audit)
        if args.once and not cfg.paper:
            raise StopBot("--once 仅允许模拟，避免实盘开仓后无人监控")
        return run(cfg, args.once, resolve_manual=args.resolve_manual)
    except KeyboardInterrupt:
        print("已停止进程。退出进程不会自动撤单或平仓，请核对在途订单。", file=sys.stderr)
        return 130
    except (StopBot, Wait, OSError, ValueError, TypeError, KeyError, InvalidOperation) as exc:
        print(f"停止运行，未重置仓位。{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

