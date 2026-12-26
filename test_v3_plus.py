"""升级特性全量离线测试：智能并发平仓、私有 WS、Keep-Alive、UTA 强平保护、涨幅止盈、资费卡点、MNT 折算与 MANUAL 解锁。"""
import hashlib
import hmac
import io
import json
import os
from contextlib import redirect_stderr
from decimal import Decimal as D
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

import basis_bot_v3 as b
import test_basis_bot_v3 as base

SYM, START, ZERO = base.SYM, base.START, base.ZERO


class V3PlusTests(unittest.TestCase):
    def setUp(self):
        self.fx = base.BasisCase()
        self.fx.setUp()
        self.addCleanup(self.fx.doCleanups)
        self.ex, self.bot = self.fx.ex, self.fx.bot

    def test_smart_concurrent_close_normal_and_journal_before_post(self):
        self.fx.open()
        self.ex.converged()
        seen_pendings = []

        def inspect(body):
            loaded = self.fx.j.load()["position"]
            links = [x["link"] for x in (loaded.get("pendings") or [])]
            if loaded.get("pending"):
                links.append(loaded["pending"]["link"])
            self.assertIn(body["orderLinkId"], links)
            seen_pendings.append(tuple(sorted(links)))

        self.ex.before_order = inspect
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        # 并发平仓在任何一腿发往网络前，两个订单 link 已一次性原子落盘
        self.assertEqual(len(seen_pendings), 2)
        self.assertEqual(len(seen_pendings[0]), 2)
        self.assertEqual(seen_pendings[0], seen_pendings[1])
        self.fx.finish()
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.assertIn("metrics", self.fx.last)

    def test_smart_concurrent_close_partial_perp_recovers_naked_short(self):
        """复现 GPT 场景：持 30 现货 + 30 空单，并发平仓时若空单仅买回 12 而现货卖出 30，立即补平剩余 18 裸空。"""
        self.fx.open()
        self.ex.converged()
        orig_post = self.ex.post

        def partial_perp_post(name, body):
            if name == "order/create" and body["category"] == "linear" and body["side"] == "Buy":
                if not hasattr(partial_perp_post, "done"):
                    partial_perp_post.done = True
                    with self.ex._tx_lock:
                        self.ex.instructions.insert(0, {"q": "12", "status": "Cancelled"})
            return orig_post(name, body)

        with patch.object(self.ex, "post", side_effect=partial_perp_post):
            with self.assertRaises(b.Wait):
                self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        covers = [o for o in self.ex.posted if o["category"] == "linear" and o["side"] == "Buy"]
        self.assertEqual([o["qty"] for o in covers], ["30", "18"])
        self.assertTrue(all(o.get("reduceOnly") is True for o in covers))
        self.fx.finish()

    def test_smart_concurrent_close_thin_book_auto_batches(self):
        """1% 盘口深度不足整单吃穿时，自动切换分批并发平仓，全程保持双边对冲平衡。"""
        self.fx.open()
        self.ex.converged()
        self.ex.book_depth = "18"
        self.ex.perp_depth = "18"
        self.ex.mm_rate = "0.75"  # 深度不足时常规止盈按保护不虚构利润，风控退出进入智能分批并发平仓
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        spot_sells = [D(o["qty"]) for o in self.ex.posted
                      if o["category"] == "spot" and o["side"] == "Sell"]
        perp_buys = [D(o["qty"]) for o in self.ex.posted
                     if o["category"] == "linear" and o["side"] == "Buy"]
        self.assertGreaterEqual(len(spot_sells), 2)
        self.assertEqual(spot_sells[0], D("14.4"))
        self.assertEqual(perp_buys[0], D("14.4"))
        self.assertEqual(sum(spot_sells), D(30))
        self.assertEqual(sum(perp_buys), D(30))
        self.fx.finish()

    def test_concurrent_zero_fill_degrades_to_safe_serial_close(self):
        """首轮并发若两腿均 0 成交撤单，自动降级为分步先平合约，绝不在合约连败时裸卖现货。"""
        self.fx.open()
        self.ex.converged()
        self.ex.instructions = [{"q": "0", "status": "Cancelled"}] * 4
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")
        self.assertEqual((self.ex.coins, self.ex.short), (D(30), D(30)))
        # 首轮并发 1 笔合约 + 1 笔现货（均 0 成交），后续重试 2 笔全为合约，现货不再冒险提交
        spot_sells = [o for o in self.ex.posted if o["category"] == "spot" and o["side"] == "Sell"]
        self.assertEqual(len(spot_sells), 1)

    def test_concurrent_single_leg_timeout_recovers_without_duplicate(self):
        self.fx.open()
        self.ex.converged()
        orig_post = self.ex.post

        def spot_timeout_post(name, body):
            if name == "order/create" and body["category"] == "spot" and body["side"] == "Sell":
                with self.ex._tx_lock:
                    self.ex.instructions.insert(0, {"timeout": True})
            return orig_post(name, body)

        with patch.object(self.ex, "post", side_effect=spot_timeout_post):
            with self.assertRaises(b.Wait):
                self.bot.tick()
        # 合约腿已确认入账，仅剩超时的现货腿留在 pending 等待核查，绝不重发
        self.assertIsNotNone(self.fx.p["pending"])
        self.assertEqual(self.fx.p["pending"]["cat"], "spot")
        self.assertIsNone(self.fx.p.get("pendings"))
        self.fx.restart()
        self.ex.missing = False
        self.fx.finish()
        self.assertEqual(len(self.ex.posted), 4)
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))

    def test_maker_post_only_exit_and_timeout_fallback(self):
        # 1) PostOnly 挂单直接成交
        self.bot.options = b.Options(maker_exit_ms=200)
        self.fx.open()
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        maker_orders = [o for o in self.ex.posted[2:] if o.get("timeInForce") == "PostOnly"]
        self.assertEqual(len(maker_orders), 2)
        self.fx.finish()

        # 2) PostOnly 0 成交撤单后自动回退并发吃单完成平仓，且不消耗正式重试次数上限
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.ex.posted.clear()
        self.bot.options = b.Options(maker_exit_ms=50)
        self.fx.open()
        self.ex.converged()
        self.ex.instructions = [{"q": "0", "status": "Cancelled"},
                                {"q": "0", "status": "Cancelled"}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.assertEqual(len(self.ex.posted), 6)  # 2 开仓 + 2 PostOnly + 2 并发吃单兜底
        self.fx.finish()

    def test_private_websocket_auth_and_zero_rest_order_resolution(self):
        ws = b.PrivateStream("testnet", ("my-key", "my-secret"), b.Options(), self.bot.radar.wake)
        auth = ws.auth_payload(now_ms=1_800_000_000_000)
        expected_sig = hmac.new(b"my-secret", b"GET/realtime1800000010000", hashlib.sha256).hexdigest()
        self.assertEqual(auth, {"op": "auth", "args": ["my-key", 1_800_000_010_000, expected_sig]})

        link = "bb3-ws-fast-1"
        ws.receive(json.dumps({
            "topic": "order",
            "data": [{
                "symbol": SYM, "side": "Sell", "orderLinkId": link, "orderId": "99",
                "orderStatus": "Filled", "cumExecQty": "30", "cumExecValue": "31.2",
                "cumFeeDetail": {"USDT": "0.0156"}, "updatedTime": str(START),
            }],
        }))
        self.assertTrue(self.bot.radar.wake.is_set())
        with patch.object(self.ex, "get", side_effect=AssertionError("不应回退 REST 轮询")):
            fill = b.lookup(self.ex, SYM,
                            {"cat": "linear", "side": "Sell", "qty": "30", "link": link, "sent": START},
                            private_ws=ws)
        self.assertEqual(fill["q"], "30")
        self.assertEqual(fill["fee"], "0.0156")

    def test_radar_stationary_spot_wakes_on_live_perp_spike(self):
        feed = self.bot.radar
        feed.targets([SYM])
        feed.live_cat["spot"] = True
        feed.live_cat["linear"] = True
        # 现货盘口在 START 时刻推送后保持静止 15 秒，合约在 +15 秒时突然拉出 6% 基差
        feed.receive("spot", json.dumps({
            "topic": "orderbook.1." + SYM, "ts": START, "type": "snapshot",
            "data": {"s": SYM, "b": [[".999", "100"]], "a": [["1", "100"]]},
        }))
        self.ex.now += 15_000
        feed.receive("linear", json.dumps({
            "topic": "orderbook.1." + SYM, "ts": self.ex.now, "type": "snapshot",
            "data": {"s": SYM, "b": [["1.06", "100"]], "a": [["1.061", "100"]]},
        }))
        self.assertTrue(feed.wake.is_set())
        # 即使主循环限频等待 4 秒，候选信号依然保留不会丢失
        self.ex.now += 4_000
        self.assertEqual(feed.candidates(), [(D("0.06"), SYM)])

    def test_keepalive_handler_reuses_connection_and_never_retries_post(self):
        created = []

        class FakeResp:
            status = 200
            reason = "OK"
            will_close = False
            headers = {"Content-Type": "application/json"}
            def read(self):
                return b'{"ok":1}'

        class FakeConn:
            def __init__(self, host, port, timeout=6):
                self.host, self.port, self.timeout = host, port, timeout
                self.sock = unittest.mock.MagicMock()
                self.calls = 0
                self.fail_next = False
                created.append(self)

            def request(self, method, target, body=None, headers=None):
                self.calls += 1
                if self.fail_next:
                    self.fail_next = False
                    raise BrokenPipeError("idle disconnect")

            def getresponse(self):
                return FakeResp()

            def close(self):
                self.sock = None

        handler = b.KeepAliveHTTPSHandler()
        with patch("http.client.HTTPSConnection", FakeConn):
            r1 = urllib.request.Request("https://api.bybit.com/v5/market/time", method="GET")
            handler.https_open(r1)
            handler.https_open(r1)
            self.assertEqual(len(created), 1)
            self.assertEqual(created[0].calls, 2)

            # 空闲连接断开时：GET 允许透明换新连接重试 1 次
            created[0].fail_next = True
            handler.https_open(r1)
            self.assertEqual(len(created), 2)

            # POST 即使复用连接遇到断连也绝不自动重发！
            created[1].fail_next = True
            r_post = urllib.request.Request("https://api.bybit.com/v5/order/create",
                                            data=b"{}", method="POST")
            with self.assertRaises(urllib.error.URLError):
                handler.https_open(r_post)
            self.assertEqual(len(created), 2)
        handler.close_all()

    def test_uta_margin_rate_and_liquidation_price_emergency_exit(self):
        # 1) 维持保证金率超阈值主动撤退
        self.fx.open()
        self.ex.mm_rate = "0.72"
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "margin-risk")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.fx.finish()

        # 2) 空单逼近强平价主动撤退（即便基差本身未扩大）
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.mm_rate = "0.20"
        self.fx.open()
        self.ex.book_ask, self.ex.book_bid = "2.01", "2.00"
        self.ex.perp_ask, self.ex.perp_bid = "2.09", "2.08"  # 基差仍是 ~4.5%
        self.ex.mark_price = "2.10"
        self.ex.liq_price = "2.45"  # 距离强平仅 16.7% < 20% 缓冲
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "liq-risk")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.fx.finish()

    def test_price_rally_prevents_loss_making_convergence_until_net_positive(self):
        """币价翻 3 倍时，按未缩放的 1.5% 基差平仓会实亏；程序自动收紧门槛拒绝亏本止盈，待进一步收敛盈利后平仓。"""
        self.bot.reset_paper = self.fx.reset("paper")
        self.bot = self.fx.bot
        self.ex = self.fx.ex
        self.fx.open()
        # 现货从 1 暴涨到 3，此时 1.4% 退出基差会造成约 -0.255 USDT 实际净亏损
        self.ex.book_ask, self.ex.book_bid = "3.003", "3.00"
        self.ex.perp_ask, self.ex.perp_bid = "3.042", "3.039"
        self.bot.tick()
        self.assertIsNotNone(self.fx.p)
        self.assertEqual(self.fx.p["phase"], "OPEN")
        # 基差继续收敛至 0.2%，净收益转正后顺利止盈
        self.ex.perp_ask, self.ex.perp_bid = "3.006", "3.003"
        self.bot.tick()
        self.assertIsNone(self.fx.p)
        self.assertEqual(self.fx.last["reason"], "converged")
        self.assertGreater(D(self.fx.last["net"]), ZERO)

    def test_funding_window_imminent_negative_escape_and_positive_harvest(self):
        # 1) 距离结算仅剩 2 分钟且负资费恶化至 -0.8%（跌破 8 周期安全垫），赶在扣费前逃生
        self.fx.open()
        self.ex.now = self.ex.next_due - 120_000
        self.ex.rate = "-0.008"
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "funding-imminent")
        self.fx.finish()

        # 2) 默认 BASIS_HARVEST_FUNDING=0：收敛后立即止盈锁利，不冒反转风险死等正资费
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.rate = "0.002"
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.fx.open()
        self.ex.now = self.ex.next_due - 120_000
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "converged")
        self.fx.finish()

        # 3) 显式开启 harvest_funding=True：距离结算仅剩 2 分钟且正资费 +0.2% 时短暂持仓收完资费再平
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.rate = "0.002"
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.bot.options = b.Options(harvest_funding=True)
        self.fx.open()
        due_ts = self.ex.next_due
        self.ex.now = due_ts - 120_000
        self.ex.converged()
        self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "OPEN")  # 显式开启时暂缓平仓等待正资费结算
        self.ex.now = due_ts + 10_000
        self.ex.next_due = due_ts + 3_600_000
        self.ex.history = [(due_ts, "0.002")]
        self.ex.event("0.06", time=due_ts, id="pos-fund")
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.fx.finish()
        self.assertEqual(self.fx.last["funding"], "0.06")

    def test_mnt_third_coin_fee_converted_and_hedged(self):
        self.ex.extra_tickers["MNTUSDT"] = {
            "symbol": "MNTUSDT", "ask1Price": "0.80", "bid1Price": "0.799", "turnover24h": "5000000",
        }
        self.ex.instructions = [{"fees": {"MNT": "0.05"}}]
        self.fx.open()
        self.assertEqual(self.fx.p["fills"][0]["fee"], "0.04")
        self.assertEqual(self.fx.p["fills"][0]["extra_fees"], {"MNT": "0.05"})
        self.assertEqual((self.ex.coins, self.ex.short), (D(30), D(30)))

    def test_resolve_manual_requires_flat_exchange_and_syncs_dust(self):
        self.ex.instructions = [{"q": "2", "status": "PartiallyFilledCanceled"}]
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")

        # 若交易所仍有未平合约空单，拒绝解锁
        self.ex.short = D(2)
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", return_value=("k", "s")),
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              patch.dict(os.environ, {"DRY_RUN": "0"}),
              redirect_stderr(io.StringIO())):
            self.assertEqual(b.main(["--testnet", "--resolve-manual"]), 2)
        self.assertEqual(self.fx.j.load()["position"]["phase"], "MANUAL")

        # 人工处理干净合约仓位且剩余现货低于最小成交额（2 枚 < 5 USDT）时，安全同步至 dust 并按公允残值记账
        self.ex.short = ZERO
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", return_value=("k", "s")),
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              patch.dict(os.environ, {"DRY_RUN": "0"})):
            self.assertEqual(b.main(["--testnet", "--resolve-manual"]), 0)
        loaded = self.fx.j.load()
        self.assertIsNone(loaded["position"])
        self.assertEqual(loaded["dust"][SYM], "2")
        self.assertTrue(loaded["last_closed"]["reason"].startswith("manual-resolved:"))
        self.assertEqual(loaded["last_closed"]["accounting"], "local-complete")
        # 2 枚留存现货仍在钱包中，仅记买卖点差与手续费损耗（约 -0.024 USDT），绝不误记 -2 USDT 本金全损
        self.assertGreater(D(loaded["last_closed"]["net"]), D("-0.1"))
        self.assertIn("metrics", loaded["last_closed"])

    def test_fault_resolve_manual_rejects_30_spot_and_reconciles_accounting(self):
        """故障注入 P0-1：还剩 30 枚可卖现货时严禁把 30 枚吞入 dust 清空仓位；人工平仓后精确核销或隔离残缺账面。"""
        # 买入 30 枚现货后对冲 0 成交，随后现货卖出 3 次撤单进入 MANUAL，此时钱包仍持有 30 枚现货
        self.ex.instructions = [
            {},  # spot Buy 30 枚成功
            {"q": "0", "status": "Cancelled"},  # linear Sell 0 成交 -> EXIT
            {"q": "0", "status": "Cancelled"},
            {"q": "0", "status": "Cancelled"},
            {"q": "0", "status": "Cancelled"},  # 现货连败 3 次 -> MANUAL（仍持 30 枚现货）
        ]
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")
        self.assertEqual((self.ex.coins, self.ex.short), (D(30), ZERO))

        # 1) 账户仍剩 30 枚现货（约 29.7 USDT >= 5 USDT 最小成交额）：执行 --resolve-manual 必须报错拒绝！
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", return_value=("k", "s")),
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              patch.dict(os.environ, {"DRY_RUN": "0"}),
              redirect_stderr(io.StringIO())):
            self.assertEqual(b.main(["--testnet", "--resolve-manual"]), 2)
        still_locked = self.fx.j.load()
        self.assertIsNotNone(still_locked["position"])
        self.assertEqual(still_locked["position"]["phase"], "MANUAL")
        self.assertNotIn(SYM, still_locked["dust"])
        self.assertEqual(D(still_locked["daily"][b.trading_day(self.ex.now)]), ZERO)

        # 2) 若人工通过闪兑/划转清掉 30 枚现货（无盘口 execution 流水）：允许解锁，但绝不把 -30.03 买币成本记为当日亏损！
        self.ex.coins = ZERO
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", return_value=("k", "s")),
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              patch.dict(os.environ, {"DRY_RUN": "0"})):
            self.assertEqual(b.main(["--testnet", "--resolve-manual"]), 0)
        unrec = self.fx.j.load()
        self.assertIsNone(unrec["position"])
        self.assertNotIn(SYM, unrec["dust"])
        self.assertEqual(unrec["last_closed"]["accounting"], "manual-unreconciled")
        self.assertIsNone(unrec["last_closed"]["net"])
        self.assertEqual(D(unrec["daily"][b.trading_day(self.ex.now)]), ZERO)

        # 3) 若人工在交易所现货盘口手动卖出 30 枚（有 execution/list 成交明细）：自动还原真实盈亏入账
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.fx.restart()
        self.bot = self.fx.bot
        self.ex.instructions = [
            {},
            {"q": "0", "status": "Cancelled"},
            {"q": "0", "status": "Cancelled"},
            {"q": "0", "status": "Cancelled"},
            {"q": "0", "status": "Cancelled"},
        ]
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")
        # 模拟人工在交易所网页按 1.01 卖出全部 30 枚现货
        self.ex.coins = ZERO
        self.ex.extra_exec = [{
            "category": "spot", "symbol": SYM, "orderId": "manual-sell-1",
            "orderLinkId": "", "execId": "exec-manual-1", "execType": "Trade",
            "side": "Sell", "execQty": "30", "execValue": "30.3",
            "execFee": "0.0303", "feeCurrency": "USDT", "execTime": str(self.ex.now + 1000),
        }]
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", return_value=("k", "s")),
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              patch.dict(os.environ, {"DRY_RUN": "0"})):
            self.assertEqual(b.main(["--testnet", "--resolve-manual"]), 0)
        rec = self.fx.j.load()
        self.assertIsNone(rec["position"])
        self.assertEqual(rec["last_closed"]["accounting"], "reconciled")
        # 买入 -30.03 USDT，人工卖出 +30.3 - 0.0303 = +30.2697 USDT -> 真实净收益 +0.2397 USDT
        self.assertEqual(D(rec["last_closed"]["net"]), D("0.2397"))
        self.assertEqual(D(rec["daily"][b.trading_day(self.ex.now + 1000)]), D("0.2397"))

    def test_fault_hedge_timeout_unwinds_spot_when_linear_market_down_60s(self):
        """故障注入 P0-2：买入现货后合约行情接口（tickers/orderbook）连续异常 60 秒，超过 15 秒后必须立即回退卖出现货。"""
        orig_market = self.ex.market
        linear_down = {"active": False}

        def faulty_market(name, **kw):
            if linear_down["active"] and kw.get("category") == "linear" and name in ("tickers", "orderbook"):
                raise b.Wait("linear market endpoint unavailable")
            return orig_market(name, **kw)

        def after_spot_buy(body):
            if body["category"] == "spot" and body["side"] == "Buy":
                linear_down["active"] = True

        self.ex.before_order = after_spot_buy
        with patch.object(self.ex, "market", side_effect=faulty_market):
            # t = 0s：现货买入 30 枚成交，随后合约行情故障，15 秒窗口内等待重试
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "HEDGE")
            self.assertEqual((self.ex.coins, self.ex.short), (D(30), ZERO))

            # t = +10s（未满 15s）：仍在容忍窗口内等待合约行情恢复
            self.ex.now += 10_000
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "HEDGE")

            # t = +60s（合约行情仍持续故障！）：15 秒超时保护绝不被合约行情接口阻塞，立即清仓卖回现货
            self.ex.now += 50_000
            self.bot.tick()

        self.assertIsNone(self.fx.p)
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.assertEqual(self.fx.last["reason"], "stale-entry-or-stop")

    def test_fault_margin_risk_80pct_exits_when_spot_orderbook_broken(self):
        """故障注入 P0-3：保证金率达到 80% 同时现货盘口接口持续异常，必须立即触发紧急退出并将双腿全部平净。"""
        self.fx.open()
        self.assertEqual((self.ex.coins, self.ex.short), (D(30), D(30)))

        self.ex.mm_rate = "0.80"
        orig_market = self.ex.market

        def faulty_market(name, **kw):
            if name == "orderbook" and kw.get("category") == "spot":
                raise b.Wait("spot orderbook endpoint down")
            return orig_market(name, **kw)

        with patch.object(self.ex, "market", side_effect=faulty_market):
            # 现货盘口全程宕机期间触发 80% 维持保证金预警：优先买回空单并回退参考价卖清现货，直达 SETTLE！
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "SETTLE")
            self.assertEqual(self.fx.p["reason"], "margin-risk")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
            self.fx.finish()

        self.assertIsNone(self.fx.p)
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.assertEqual(self.fx.last["reason"], "margin-risk")

    def test_fault_thin_book_five_batches_closes_all_30_without_manual_pause(self):
        """故障注入 P1-4：双边各 30 枚、单批仅能平 6 枚（需 5 批 > MAX_CLOSE_TRIES=3），全程自动分批平完，不误入 MANUAL。"""
        self.fx.open()
        self.ex.converged()
        # 1% 深度均为 7.5 枚 -> 单批 floor_step(7.5 * 0.8, 0.01) = 6 枚，共需 5 批（30 -> 24 -> 18 -> 12 -> 6 -> 0）
        self.ex.book_depth = "7.5"
        self.ex.perp_depth = "7.5"
        self.ex.mm_rate = "0.75"
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
        self.assertEqual(self.fx.p["close_tries"], {"spot": 0, "linear": 0})
        spot_sells = [D(o["qty"]) for o in self.ex.posted
                      if o["category"] == "spot" and o["side"] == "Sell"]
        perp_buys = [D(o["qty"]) for o in self.ex.posted
                     if o["category"] == "linear" and o["side"] == "Buy"]
        self.assertEqual(spot_sells, [D(6), D(6), D(6), D(6), D(6)])
        self.assertEqual(perp_buys, [D(6), D(6), D(6), D(6), D(6)])
        self.fx.finish()
        self.assertIsNone(self.fx.p)

    def test_r2_cross_phase_margin_escalation_in_trim_and_exit(self):
        """R2 B1/B2：TRIM 与普通 EXIT 途中保证金率升至 80% 且盘口故障时，自动升级紧急减仓并保留首次退出原因。"""
        # B1: 部分对冲进入 TRIM（30 现货 + 12 空仓），现货盘口故障 + 维持保证金率升至 80% -> 立即升级紧急退出清零双腿
        orig_market = self.ex.market
        self.ex.instructions = [{}, {"q": "12", "status": "Cancelled"}]

        def spot_book_down_when_short(name, **kw):
            if name == "orderbook" and kw.get("category") == "spot" and self.ex.short > ZERO:
                raise b.Wait("spot book down during trim")
            return orig_market(name, **kw)

        with patch.object(self.ex, "market", side_effect=spot_book_down_when_short):
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "TRIM")
            self.assertEqual((self.ex.coins, self.ex.short), (D(30), D(12)))
            self.ex.mm_rate = "0.80"
            self.ex.now += 60_000
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "SETTLE")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
            self.fx.finish()

        # B2: 普通 converged 退出时现货 30 已卖、合约 30 撤单未平，随后合约盘口故障且保证金率升至 80% -> 升级紧急平空且保留 reason=converged
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.mm_rate = ""
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.fx.open()
        self.ex.converged()
        orig_post = self.ex.post

        def cancel_first_perp_cover(name, body):
            if (name == "order/create" and body["category"] == "linear"
                    and body["side"] == "Buy" and not hasattr(cancel_first_perp_cover, "done")):
                cancel_first_perp_cover.done = True
                with self.ex._tx_lock:
                    self.ex.instructions.insert(0, {"q": "0", "status": "Cancelled"})
            return orig_post(name, body)

        def perp_book_down_when_naked_short(name, **kw):
            if (name == "orderbook" and kw.get("category") == "linear"
                    and self.ex.coins == ZERO and self.ex.short > ZERO):
                raise b.Wait("perp book down while naked short")
            return orig_market(name, **kw)

        with (patch.object(self.ex, "post", side_effect=cancel_first_perp_cover),
              patch.object(self.ex, "market", side_effect=perp_book_down_when_naked_short)):
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "EXIT")
            self.assertEqual(self.fx.p["reason"], "converged")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, D(30)))
            self.ex.mm_rate = "0.80"
            self.ex.now += 60_000
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "SETTLE")
            self.assertEqual(self.fx.p["reason"], "converged")  # 保留初始退出原因
            self.assertEqual(self.fx.p["emergency_risk"], "margin-risk")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
            self.fx.finish()

    def test_r2_manual_funding_inclusion_timeout_protection_and_7day_windows(self):
        """R2 B3/B4 + 7 天分窗：人工平空先合并流水再计资金费；成交查询超时保留 MANUAL；超 7 天自动分窗查询。"""
        self.fx.open()
        self.ex.converged()
        orig_post = self.ex.post

        def reject_perp_cover(name, body):
            if name == "order/create" and body["category"] == "linear" and body["side"] == "Buy":
                with self.ex._tx_lock:
                    self.ex.instructions.insert(0, {"error": 110017})
            return orig_post(name, body)

        with patch.object(self.ex, "post", side_effect=reject_perp_cover):
            with self.assertRaises(b.StopBot):
                self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, D(30)))

        # B4: 若查询 execution/list 暂时超时，必须抛出 Wait 保留 MANUAL 原仓，绝不归档为 0 亏损放行新开仓
        due = self.fx.p["next_due"]
        self.ex.event("-0.30", time=due)
        self.ex.history = [(due, "-0.01")]
        self.ex.short = ZERO
        # 故意拉长跨度超过 8 天（> 7 天单窗限制），验证分窗查询与资金费合并核算
        close_ts = due + 8 * b.MS_DAY
        self.ex.extra_exec = [{
            "category": "linear", "symbol": SYM, "orderId": "manual-buy-long",
            "orderLinkId": "", "execId": "m-long-1", "execType": "Trade", "side": "Buy",
            "execQty": "30", "execValue": "36", "execFee": "0.018",
            "feeCurrency": "USDT", "execTime": str(close_ts),
        }]
        self.ex.now = close_ts + 60_000
        self.ex.next_due = self.ex.now + 3_600_000
        orig_get = self.ex.get
        seen_windows = []

        def fail_once_then_record(name, **kw):
            if name == "execution/list":
                if not hasattr(fail_once_then_record, "failed"):
                    fail_once_then_record.failed = True
                    raise b.Wait("temporary execution/list timeout")
                seen_windows.append((kw.get("startTime"), kw.get("endTime")))
            return orig_get(name, **kw)

        with patch.object(self.ex, "get", side_effect=fail_once_then_record):
            with self.assertRaises(b.Wait):
                self.bot.resolve_manual()
            self.assertIsNotNone(self.fx.p)
            self.assertEqual(self.fx.p["phase"], "MANUAL")

            # 接口恢复后再次解锁：跨 8 天自动分 2 个 <=6 天窗口查回成交，并把 -0.30 资金费一并计入 -5.1936 日亏损
            self.assertEqual(self.bot.resolve_manual(), 0)

        self.assertGreaterEqual(len(seen_windows), 2)
        self.assertTrue(all(end - start < 7 * b.MS_DAY for start, end in seen_windows))
        self.assertEqual(D(self.fx.last["funding"]), D("-0.30"))
        self.assertEqual(D(self.fx.last["net"]), D("-5.1936"))
        self.assertEqual(self.bot.daily(), D("-5.1936"))
        # 当日净亏 -5.1936 <= -5 限额，下一轮扫描禁止新开仓
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        before_posts = len(self.ex.posted)
        self.bot.tick()
        self.assertEqual(len(self.ex.posted), before_posts)

    def test_r2_malformed_orderbook_missing_ts_normalized_to_wait(self):
        """R2 B5/B6：盘口快照缺少 ts 字段时统一归类为行情不可用，不阻塞 HEDGE 15s 超时与 80% 保证金紧急平仓。"""
        orig_market = self.ex.market
        mode = {"drop_cat": None}

        def drop_ts_market(name, **kw):
            data = orig_market(name, **kw)
            if name == "orderbook" and kw.get("category") == mode["drop_cat"]:
                out = dict(data)
                out.pop("ts", None)
                return out
            return data

        # B5: 买入现货后合约盘口缺少 ts 持续 60 秒 -> 超 15 秒后不发无用预取，直接卖回现货归档
        def on_spot_buy(body):
            if body["category"] == "spot" and body["side"] == "Buy":
                mode["drop_cat"] = "linear"

        self.ex.before_order = on_spot_buy
        with patch.object(self.ex, "market", side_effect=drop_ts_market):
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "HEDGE")
            self.ex.now += 60_000
            self.bot.tick()
        self.assertIsNone(self.fx.p)
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))

        # B6: 持仓期间现货盘口缺少 ts 且保证金率 80% -> 紧急平空并卖清现货直达 SETTLE
        mode["drop_cat"] = None
        self.ex.before_order = lambda body: None
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.fx.open()
        self.ex.mm_rate = "0.80"
        mode["drop_cat"] = "spot"
        with patch.object(self.ex, "market", side_effect=drop_ts_market):
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "SETTLE")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
            self.fx.finish()

    def test_r2_large_50_batch_settlement_and_exposure_timer_and_12_shortlist_pool(self):
        """R2 B7/B8/B9：300 单位 50 批共 100 笔成交正常结算；连续单腿暴露不重复计时；12 候选并发评估无死锁。"""
        # B8: [0, 100, 300] ms 连续存在单腿暴露 -> 累计应为 300ms 而非 400ms
        sample = {
            "fills": [
                {"link": "f1", "cat": "spot", "side": "Buy", "q": "30", "v": "30", "base_fee": "0", "fee": "0.03", "ts": 1000},
                {"link": "f2", "cat": "linear", "side": "Sell", "q": "12", "v": "12.6", "base_fee": "0", "fee": "0.006", "ts": 1100},
                {"link": "f3", "cat": "spot", "side": "Sell", "q": "18", "v": "18", "base_fee": "0", "fee": "0.018", "ts": 1300},
            ],
        }
        self.assertEqual(b.exposure_metrics(sample, 1300)["exposure_ms"], 300)

        # B7: 大仓位 300 单位，单批 6 单位共 50 批（100 笔退出委托）归零后直接进入 SETTLE，绝不误判超限进 MANUAL
        with patch.dict(os.environ, {"BASIS_MAX_NOTIONAL": "300", "BASIS_SHORTLIST": "12"}):
            self.fx.reset()
            self.ex, self.bot = self.fx.ex, self.fx.bot
            self.ex.balance = self.ex.available = "1000"
            self.ex.book_depth = self.ex.perp_depth = "5000"
            # B9: 同时验证 12 个候选并发评估不会在线程池内互等死锁
            symbols = [(D("0.06"), f"CAND{i}USDT") for i in range(12)]
            for _, sym_name in symbols:
                self.ex.instruments["spot"] = self.ex.instruments["spot"]
            with patch.object(b, "ticker_universe", return_value=(symbols, symbols)):
                ranked = self.bot.rank(D("30"))
            self.assertEqual(ranked, [])  # 非 SYM 候选被安全跳过，12 并发评估无死锁返回

            self.fx.open()
            self.assertEqual((self.ex.coins, self.ex.short), (D(300), D(300)))
            self.ex.converged()
            self.ex.book_depth = self.ex.perp_depth = "7.5"
            self.ex.mm_rate = "0.80"
            with self.assertRaises(b.Wait):
                self.bot.tick()
            self.assertEqual(self.fx.p["phase"], "SETTLE")
            self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))
            self.assertEqual(len(self.ex.posted) - 2, 100)
            self.fx.finish()
            self.assertIsNone(self.fx.p)

    def test_live_initusdt_event_high_basis_12_8pct_not_blocked_by_20pct_stat_floor(self):
        """实盘场景 1（photo-1.jpg）：历史中位数+3倍离散度达 20.62% 时，12.8% 事件型大基差安全放行；高负资费陷阱仍被刚性成本拦截。"""
        # 复现 INIT 历史高基差高波动：无封顶时 0.08 + 3*0.04 + (0.0174-0.005)/2 = 0.2062（20.62%）
        init_hist = b.Profile(144, D("0.08"), D("0.04"), D("0.0174"), 0, 2, 60)
        self.assertEqual(
            b.dynamic_floor(init_hist, D("0.001"), D("0.0005"), D("0.0005"), 1, max_floor=None),
            D("0.2062"),
        )
        # 统计项默认封顶 10% 后门槛降至 10.00%；但若负资费高达 -15%（刚性成本 > 17%），绝不封顶放行亏损单！
        self.assertEqual(
            b.dynamic_floor(init_hist, D("0.001"), D("0.0005"), D("0.0005"), 1),
            D("0.10"),
        )
        self.assertGreater(
            b.dynamic_floor(init_hist, D("0.001"), D("0.0005"), D("-0.15"), 1),
            D("0.17"),
        )

        # 盘口出现 12.8% 大基差（现货 0.20，合约 0.2256），正资费 +0.05%，深度充足 -> 事件快通 + 波动宽容评分通过并顺利建仓
        self.ex.book_ask, self.ex.book_bid = "0.20", "0.1995"
        self.ex.perp_ask, self.ex.perp_bid = "0.2260", "0.2256"
        self.ex.rate = "0.0005"
        with patch.object(self.bot.profiles, "get", return_value=init_hist):
            self.bot.tick()
        self.assertIsNotNone(self.fx.p)
        self.assertEqual(self.fx.p["phase"], "OPEN")
        self.assertEqual(self.fx.p["entry_floor"], "0.08")
        self.assertGreaterEqual(D(self.fx.p["score"]), D(50))

    def test_live_initusdt_short_squeeze_wick_does_not_cut_at_top_and_converges_in_profit(self):
        """实盘场景 2（photo-2.png）：合约逼空瞬时插针至 0.3185（基差翻 3 倍）时不盲目在针尖市价割肉，回落收敛后盈利平仓。"""
        self.ex.book_ask, self.ex.book_bid = "0.20", "0.1996"
        self.ex.perp_ask, self.ex.perp_bid = "0.2124", "0.2120"  # 入场基差 +6%
        self.ex.rate = "0.001"
        self.ex.mm_rate = "0.25"
        self.fx.open()
        self.assertEqual((self.ex.coins, self.ex.short), (D(150), D(150)))

        # 1) 合约突发逼空插针：现货 0.265，合约卖一飙至 0.3185（退出基差暴涨至 +20.2% > 3.3 倍入场基差，正资费 +0.1%）
        self.ex.book_ask, self.ex.book_bid = "0.2655", "0.2650"
        self.ex.perp_ask, self.ex.perp_bid = "0.3185", "0.3180"
        self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "OPEN")  # 正资费护盾生效，绝不在 0.3185 针尖市价接飞刀！
        self.assertEqual(len(self.ex.posted), 2)

        # 2) 即便短暂切为小幅负资费（-0.02%）模拟毛刺，60s（< 180s 确认窗口）内插针随后回落至 0.251，自动解除警报不割肉
        self.ex.rate = "-0.0002"
        self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "OPEN")
        self.assertIsNotNone(self.fx.p.get("widen_since"))
        self.ex.now += 60_000
        self.ex.book_ask, self.ex.book_bid = "0.2445", "0.2440"
        self.ex.perp_ask, self.ex.perp_bid = "0.2510", "0.2505"  # 插针回落至 +2.87% 基差
        self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "OPEN")
        self.assertIsNone(self.fx.p.get("widen_since"))

        # 3) 随后基差正常收敛至 +0.4%，双腿盈利止盈出场（净赚正收益，而非针尖巨亏）
        self.ex.rate = "0.0005"
        self.ex.book_ask, self.ex.book_bid = "0.2502", "0.2500"
        self.ex.perp_ask, self.ex.perp_bid = "0.2510", "0.2508"
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual(self.fx.p["reason"], "converged")
        self.fx.finish()
        self.assertGreater(D(self.fx.last["net"]), ZERO)


if __name__ == "__main__":
    unittest.main()
