"""纯离线回归。python3 -m unittest -v test_basis_bot_v3.py"""
import json
import os
import tempfile
import threading
import unittest
from decimal import Decimal as D
from unittest.mock import patch

import basis_bot_v3 as b

SYM = "TESTUSDT"
START = 1_800_000_000_000
ZERO = D(0)


def reply(*rows):
    return {"list": list(rows), "nextPageCursor": ""}


class Exchange(b.Bybit):
    """模拟订单簿、终态回报、可延迟的账单及与机器人独立的账户余额。"""
    def __init__(self, cfg):
        super().__init__(cfg, None if cfg.paper else ("dummy-id", "dummy-test-only"))
        self._tx_lock = threading.Lock()
        self.now = START
        self.balance, self.available = "100", "100"
        self.mm_rate, self.liq_price, self.mark_price = "", "", ""
        self.coins, self.short = ZERO, ZERO
        self.leverage, self.fail_leverage = "1", None
        self.idx, self.busy = 0, False
        self.book_ask, self.book_bid, self.book_depth = "1", ".99", "999"
        self.perp_ask, self.perp_bid, self.perp_depth = "1.06", "1.04", "999"
        self.rate, self.hours, self.next_due = "0", "4", START + 3600000
        self.history, self.events = [], []
        self.missing, self.old_only = False, False
        self.timeout_links = set()
        self.stale = False
        self.orders, self.posted, self.canceled, self.instructions = {}, [], [], []
        self.count_posts, self.public_reads = 0, 0
        self.extra_exec = []
        self.extra_tickers = {}
        self.before_order = lambda body: None
        self.instruments = {
            "spot": {"symbol": SYM, "status": "Trading", "baseCoin": "TEST",
                     "quoteCoin": "USDT", "lotSizeFilter": {"basePrecision": "0.001",
                     "quotePrecision": ".01", "minOrderAmt": "5", "maxMarketOrderQty": "999"}},
            "linear": {"symbol": SYM, "status": "Trading", "baseCoin": "TEST",
                       "contractType": "LinearPerpetual", "settleCoin": "USDT",
                       "quoteCoin": "USDT", "fundingInterval": "240", "deliveryTime": "0",
                       "priceFilter": {"tickSize": ".0001"},
                       "lotSizeFilter": {"qtyStep": ".01", "minOrderQty": ".01",
                       "maxMktOrderQty": "500", "maxOrderQty": "600", "minNotionalValue": "5"}}}

    def announcement_page(self, page):
        return {"total": 1, "list": [{"title": "Delisting of REMOVEDUSDT Perpetual Contract",
                                     "type": {"key": "delistings"}, "publishTime": self.now}]}

    def market(self, name, **kw):
        with self._tx_lock:
            self.public_reads += 1
        spot = kw["category"] == "spot"
        a, bid = ((self.book_ask, self.book_bid) if spot else (self.perp_ask, self.perp_bid))
        depth = self.book_depth if spot else self.perp_depth
        if name == "kline":
            ts = self.now // b.BAR_MS * b.BAR_MS
            return {"list": [[ts-i*b.BAR_MS, "1", "1", "1", "1"] for i in range(1, 100)]}
        if name == "tickers":
            req_sym = kw.get("symbol")
            if req_sym and req_sym != SYM and req_sym in self.extra_tickers:
                return reply(self.extra_tickers[req_sym])
            rows_out = [dict(symbol=SYM, ask1Price=a, bid1Price=bid, turnover24h="200000",
                             fundingRate=self.rate, fundingIntervalHour=self.hours,
                             nextFundingTime=str(self.next_due), deliveryTime="0")]
            if not req_sym and spot:
                rows_out.extend(self.extra_tickers.values())
            return reply(*rows_out)
        if name == "instruments-info":
            return reply(self.instruments[kw["category"]])
        if name == "orderbook":
            return {"s": SYM, "ts": self.now - 7000 if self.stale else self.now,
                    "a": [[a, depth]], "b": [[bid, depth]]}
        if name == "funding/history":
            return reply(*(dict(symbol=SYM, fundingRateTimestamp=str(t), fundingRate=r)
                           for t, r in self.history if kw["startTime"] <= t <= kw["endTime"]))
        if name == "mark-price-kline":
            return {"list": [[str(kw["start"]), "1.2", "1.5", "1.1", "1.3"]]}
        raise AssertionError(name)

    def get(self, name, **kw):
        if self.cfg.paper:
            raise AssertionError("paper made private request")
        if name == "account/fee-rate":
            return reply(dict(symbol=SYM, takerFeeRate="0.001" if kw["category"] == "spot" else ".0005"))
        if name == "account/wallet-balance":
            w = {"totalAvailableBalance": self.available, "coin": [
                dict(coin="USDT", walletBalance=self.balance, locked="0"),
                dict(coin="TEST", walletBalance=str(self.coins), locked="0")]}
            if self.mm_rate:
                w["accountMMRate"] = self.mm_rate
            return reply(w)
        if name == "position/list":
            if not self.short and "symbol" not in kw:
                return reply()
            row = dict(symbol=SYM, positionIdx=self.idx, side="Sell" if self.short else "",
                       size=str(self.short), leverage=self.leverage, isReduceOnly=False)
            if self.liq_price:
                row["liqPrice"] = self.liq_price
            if self.mark_price:
                row["markPrice"] = self.mark_price
            return reply(row)
        if name in ("order/realtime", "order/history"):
            if "orderLinkId" not in kw:
                return reply({"symbol": SYM}) if self.busy else reply()
            link = kw["orderLinkId"]
            with self._tx_lock:
                hidden = self.missing and (not self.timeout_links or link in self.timeout_links)
                if hidden or (self.old_only and name.endswith("realtime")):
                    return reply()
                return reply(self.orders[link]) if link in self.orders else reply()
        if name == "execution/list":
            return reply(*self.extra_exec)
        if name == "account/transaction-log":
            return reply(*(e for e in self.events if kw["startTime"] <= int(e["transactionTime"])
                           <= kw["endTime"]))
        raise AssertionError(name)

    def post(self, name, body):
        if self.cfg.paper or self.cfg.audit:
            raise AssertionError("paper / audit made a write")
        with self._tx_lock:
            self.count_posts += 1
        if name == "position/set-leverage":
            if self.fail_leverage:
                raise b.APIError(name, self.fail_leverage)
            self.leverage = "1"
            return {}
        if name == "order/cancel":
            with self._tx_lock:
                self.canceled.append(body.copy())
                link = body.get("orderLinkId")
                if link in self.orders and self.orders[link]["orderStatus"] not in b.TERMINAL:
                    self.orders[link]["orderStatus"] = "Cancelled"
            return {"orderLinkId": body.get("orderLinkId", "")}
        if name != "order/create":
            raise AssertionError(name)
        self.before_order(body)
        with self._tx_lock:
            cat, side, link = body["category"], body["side"], body["orderLinkId"]
            if link in self.orders:
                raise AssertionError("double submission!")
            self.posted.append(body.copy())
            ins = self.instructions.pop(0) if self.instructions else {}
            if "error" in ins:
                raise b.APIError(name, ins["error"])
            spot, buy = cat == "spot", side == "Buy"
            px = D(body["price"] if body.get("timeInForce") == "PostOnly" and body.get("price")
                   else ((self.book_ask if buy else self.book_bid) if spot
                         else (self.perp_ask if buy else self.perp_bid)))
            q = D(ins.get("q", D(body["qty"]) / px if spot and buy and body.get("orderType") == "Market"
                          else body["qty"]))
            value = q * px
            fees = ins.get("fees", {"USDT": str(value * D(".001" if spot else ".0005"))})
            base_fee = D(fees.get("TEST", 0))
            if spot:
                self.coins += (q if buy else -q) - base_fee
            else:
                self.short += -q if buy else q
            if min(self.coins, self.short) < 0:
                raise AssertionError("oversold")
            r = dict(symbol=SYM, side=side, orderLinkId=link, orderId=str(len(self.posted)),
                     cumExecQty=str(q), cumExecValue=str(value), updatedTime=str(self.now),
                     cumFeeDetail=fees, orderStatus=ins.get("status", "Filled"))
            self.orders[link] = r
            if ins.get("timeout"):
                self.missing = True
                self.timeout_links.add(link)
                raise b.Wait("timeout after exchange accepted")
            return r

    def converged(self):
        self.book_ask, self.book_bid = "1.001", "1"
        self.perp_ask, self.perp_bid = "1.01", "1.009"

    def event(self, amount, time=None, id="abc", sym=SYM):
        t = time if time is not None else self.now
        self.events.append(dict(id=id, symbol=sym, transactionTime=str(t),
                                currency="USDT", type="SETTLEMENT", funding=str(amount)))


class BasisCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        patchers = [
            patch.dict(os.environ, {"BASIS_HOME": self.temp.name, "DRY_RUN": "1"}, clear=True),
            patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("network blocked")),
            patch.object(b, "ms", side_effect=lambda: self.ex.now),
            patch.object(b.LOG, "disabled", True),
        ]
        for p in patchers:
            p.start()
            self.addCleanup(p.stop)
        self.reset()

    def reset(self, mode="testnet"):
        self.cfg = b.Config.read(mode)
        self.ex = Exchange(self.cfg)
        self.j = b.Journal(self.cfg, self.ex.account)
        self.bot = b.Bot(self.ex, self.j, self.j.load())

    def restart(self):
        self.bot = b.Bot(self.ex, self.j, self.j.load())

    @property
    def p(self):
        return self.bot.state["position"]

    @property
    def last(self):
        return self.bot.state["last_closed"]

    def open(self):
        self.bot.tick()
        self.assertIsNotNone(self.p)
        self.assertEqual(self.p["phase"], "OPEN")

    def finish(self):
        self.ex.now += 8000
        self.bot.tick()
        self.assertIsNone(self.p)

    def test_mode_fails_closed(self):
        for raw in ("1", "true", "True", "yes", "on"):
            os.environ["DRY_RUN"] = raw
            self.assertEqual(b.select_mode(), "paper")
            with self.assertRaises(b.StopBot):
                b.select_mode(live=True)
        for raw in ("0", "0 ", "false", "", "testnet", "2"):
            os.environ["DRY_RUN"] = raw
            with self.assertRaises(b.StopBot):
                b.select_mode()
        os.environ["DRY_RUN"] = "0"
        self.assertEqual(b.select_mode(testnet=True), "testnet")
        self.assertEqual(b.select_mode(live=True), "live")
        self.assertIsNone(b.credentials("paper"))

    def test_transport_write_guard_and_read_guard(self):
        client = b.Bybit(b.Config.read("paper"))
        with self.assertRaises(b.StopBot):
            client.post("order/create", {})
        with self.assertRaises(b.StopBot):
            client.get("position/list")
        real = b.Bybit(self.cfg, ("x", "y"))
        with self.assertRaises(b.StopBot):
            real.post("position/set-leverage", {})
        os.environ["DRY_RUN"] = "0"
        with self.assertRaises(b.StopBot):
            b.Bybit(b.Config.read("testnet", True), ("x", "y")).post("order/create", {})
        self.cfg.halt.touch()
        with self.assertRaises(b.Wait):
            real.post("order/create", {})

    def test_dry_never_recovers_real_trade(self):
        self.open()
        real = self.cfg.state
        self.reset("paper")
        self.assertNotEqual(self.cfg.state, real)
        self.cfg.state.write_bytes(real.read_bytes())
        with self.assertRaises(b.StopBot):
            self.j.load()
        self.assertEqual(self.ex.count_posts, 0)

    def test_corrupt_not_treated_as_flat(self):
        self.cfg.state.write_text("{", encoding="utf-8")
        with self.assertRaises(b.StopBot):
            self.j.load()
        self.j.save(self.bot.state)
        data = json.loads(self.cfg.state.read_text("utf-8"))
        data["data"]["daily"] = {}
        self.cfg.state.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaises(b.StopBot):
            self.j.load()

    def test_wrong_account(self):
        self.j.save(self.bot.state)
        with self.assertRaises(b.StopBot):
            b.Journal(self.cfg, "other").load()

    def test_live_legacy_position_refused(self):
        cfg = b.Config.read("live")
        cfg.legacy.write_text('{"day":"","day_pnl":0,"position":{"dry":false}}', encoding="utf-8")
        with self.assertRaises(b.StopBot):
            b.Journal(cfg, "unused").load()

    def test_single_instance_and_missing_state(self):
        with b.exclusive(self.cfg.state) as lock:
            with self.assertRaises(b.StopBot):
                with b.exclusive(self.cfg.state):
                    self.fail("second instance")
            lock.write(b"2")
        with self.assertRaises(b.StopBot):
            with b.exclusive(self.cfg.state):
                self.fail("lost state")

    def test_failed_save_prevents_orders(self):
        with patch.object(self.j, "save", side_effect=b.StopBot("disk")):
            with self.assertRaises(b.StopBot):
                self.bot.tick()
        self.assertEqual(len(self.ex.posted), 0)

    def test_journal_before_both_posts(self):
        seen = []
        def inspect(body):
            pending = self.j.load()["position"]["pending"]
            self.assertEqual(pending["link"], body["orderLinkId"])
            seen.append(pending["link"])
        self.ex.before_order = inspect
        self.open()
        self.assertEqual(len(set(seen)), 2)
        self.assertEqual(self.ex.posted[1]["timeInForce"], "IOC")
        self.assertEqual(self.ex.posted[1]["price"], "1.04")
        self.assertEqual(self.ex.posted[0]["marketUnit"], "quoteCoin")

    def test_zero_invalid_and_insufficient_available(self):
        for v in ("0", "-1", "17.5", "NaN", ""):
            self.ex.available = v
            try:
                self.bot.tick()
            except b.Wait:
                pass
            self.assertFalse(self.ex.posted)
        self.ex.available, self.ex.balance = "100", "0"
        self.bot.tick()
        self.assertFalse(self.ex.posted)

    def test_max_order_respects_balance_and_depth(self):
        self.ex.balance = "33"
        self.open()
        self.assertEqual(self.ex.posted[0]["qty"], "15")

    def test_paper_zero(self):
        os.environ["PAPER_BALANCE"] = "0"
        self.reset("paper")
        self.bot.tick()
        self.assertIsNone(self.p)

    def test_leverage_rejection_or_false_noop(self):
        for error in (110043, 110044):
            self.ex.leverage, self.ex.fail_leverage = "3", error
            self.bot.tick()
            self.assertFalse(self.ex.posted)
        self.ex.fail_leverage = None
        self.open()
        self.assertEqual(self.ex.leverage, "1")

    def test_hedge_mode_and_unknown_inventory(self):
        self.ex.idx = 1
        self.bot.tick()
        self.assertFalse(self.ex.posted)
        self.ex.idx, self.ex.coins = 0, D(1)
        self.bot.tick()
        self.assertFalse(self.ex.posted)
        self.ex.short = D(1)
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.ex.short, self.ex.busy = ZERO, True
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertFalse(self.ex.posted)

    def test_stale_orderbook(self):
        self.ex.stale = True
        self.bot.tick()
        self.assertFalse(self.ex.posted)

    def test_delisting_and_poor_funding_excluded(self):
        self.ex.instruments["linear"]["deliveryTime"] = str(START + 1000)
        self.bot.tick()
        self.ex.instruments["linear"]["deliveryTime"] = "0"
        self.ex.rate = "-0.0051"
        self.bot.tick()
        self.assertFalse(self.ex.posted)
        self.ex.rate = "-0.005"
        self.open()


    def test_paper_false_profit_regression_and_net_consistency(self):
        self.reset("paper")
        self.open()
        self.ex.converged()
        self.ex.perp_ask = "1.04"
        self.bot.tick()
        self.assertEqual(self.p["phase"], "OPEN")  # 旧版 +0.83 触发错误止盈
        s, l = b.books(self.ex, SYM)
        basis, net = b.exit_estimate(self.p, s, l, ZERO)
        self.assertEqual(basis, D(".04"))
        self.assertTrue(D("-.10") < net < D("-.09"))
        self.ex.perp_ask = "1.01"
        estimate = b.exit_estimate(self.p, *b.books(self.ex, SYM), ZERO)[1]
        self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual(D(self.last["net"]), estimate)
        self.assertEqual(self.ex.count_posts, 0)

    def test_actual_profit_after_fees_and_funding(self):
        self.open()
        self.ex.now += 3_601_000
        self.ex.event("-.10", time=self.ex.next_due)
        self.ex.history = [(self.ex.next_due, "-.003")]
        self.ex.next_due += 3_600_000
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["phase"], "SETTLE")
        self.assertEqual(len(self.ex.posted), 4)
        # 两腿并发提交，到达顺序不固定：按品类而不是下标取平仓委托。
        closes = {x["category"]: x for x in self.ex.posted[2:]}
        self.assertTrue(closes["linear"]["reduceOnly"])
        self.assertEqual(closes["spot"]["marketUnit"], "baseCoin")
        self.restart()
        self.finish()
        fees = D(".001") * 60 + D(".0005") * (D("31.2") + D("30.3"))
        expected = D(".9") - fees - D(".10")
        self.assertEqual(D(self.last["net"]), expected)
        self.assertEqual(D(self.last["fees"]), fees)
        self.assertEqual(self.bot.daily(), expected)
        self.assertEqual(len(self.ex.posted), 4)

    def test_spot_fee_in_base_and_residual(self):
        self.ex.instructions = [{"fees": {"TEST": ".0304"}}]
        self.open()
        self.assertEqual(self.ex.short, D("29.96"))
        self.assertEqual(self.ex.coins, D("29.9696"))
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.finish()
        self.assertEqual(self.ex.coins, D(".0006"))
        self.assertEqual(self.ex.short, ZERO)
        self.assertEqual(self.bot.state["dust"][SYM], "0.0006")
        actual = (D("29.969") * D(".999") - 30 + D("29.96") *
                  (D("1.04") * D(".9995") - D("1.01") * D("1.0005")))
        self.assertEqual(actual, D(self.last["net"]))

    def test_partial_spot_hedges_only_filled(self):
        self.ex.instructions = [{"q": "12", "status": "PartiallyFilledCanceled"}]
        self.open()
        self.assertEqual(self.ex.posted[1]["qty"], "12")
        self.assertEqual(self.ex.coins, self.ex.short)

    def test_partial_short_compensates_only_actual(self):
        # 1) 关闭保留开关时：维持原有完整回退行为
        self.bot.options = b.Options(salvage_partial=False, concurrent_exit=False)
        self.ex.instructions = [{}, {"q": "12", "status": "Cancelled"}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["reason"], "hedge-incomplete")
        self.assertEqual([x["qty"] for x in self.ex.posted], ["30", "30", "18", "12", "12"])
        self.assertEqual([x["side"] for x in self.ex.posted], ["Buy", "Sell", "Sell", "Buy", "Sell"])
        self.assertEqual((self.ex.coins, self.ex.short), (0, 0))
        self.finish()
        self.assertLess(self.bot.daily(), 0)

        # 2) 默认启用部分对冲保留（TRIM -> OPEN）：仅卖出 18 个未对冲现货，保留 12 个高基差对冲仓直至收敛获利
        self.ex.now += b.MS_DAY
        self.ex.next_due = self.ex.now + 3_600_000
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.ex.posted.clear()
        self.bot.options = b.Options()
        self.ex.instructions = [{}, {"q": "12", "status": "Cancelled"}]
        self.bot.tick()
        self.assertIsNotNone(self.p)
        self.assertEqual(self.p["phase"], "OPEN")
        self.assertEqual((self.ex.coins, self.ex.short), (D(12), D(12)))
        self.assertEqual([x["qty"] for x in self.ex.posted], ["30", "30", "18"])
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.finish()
        self.assertEqual((self.ex.coins, self.ex.short), (0, 0))

    def test_cancelled_short_zero_unwinds_spot(self):
        self.ex.instructions = [{}, {"q": "0", "status": "Cancelled"}]
        self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual(self.ex.short + self.ex.coins, ZERO)
        self.assertLess(self.bot.daily(), 0)
        self.assertEqual(self.last["reason"], "hedge-incomplete")

    def test_clear_reject_rolls_back(self):
        self.ex.instructions = [{}, {"error": 110044}]
        self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual(self.ex.coins, ZERO)
        self.assertEqual(len(self.ex.posted), 3)

    def test_ambiguous_error_does_not_roll_back(self):
        self.ex.instructions = [{}, {"error": 10016}]
        with self.assertRaises(b.APIError):
            self.bot.tick()
        self.restart()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.ex.coins, 30)
        self.assertEqual(self.p["pending"]["cat"], "linear")
        self.assertEqual(len(self.ex.posted), 2)

    def test_perp_timeout_then_history_recovery(self):
        self.ex.instructions = [{}, {"timeout": True}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        link = self.p["pending"]["link"]
        self.restart()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual((self.ex.coins, self.ex.short), (30, 30))
        self.assertEqual(self.p["pending"]["link"], link)
        self.ex.missing, self.ex.old_only = False, True
        self.open()
        self.assertEqual(len(self.ex.posted), 2)
        self.assertIsNone(self.p["pending"])

    def test_spot_timeout_then_stale_aborts_entry(self):
        self.ex.instructions = [{"timeout": True}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.ex.missing = False
        self.ex.now += 16_000
        self.restart()
        self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual([o["category"] for o in self.ex.posted], ["spot", "spot"])
        self.assertEqual(self.ex.coins, 0)

    def test_zero_exit_never_clears_or_sells_spot(self):
        # 串行模式及并发首轮 0 成交退化为串行模式后，合约连败 3 次均安全进入 MANUAL，绝不裸卖现货
        self.bot.options = b.Options(concurrent_exit=False)
        self.open()
        self.ex.converged()
        self.ex.instructions = [{"q": "0", "status": "Cancelled"}] * 3
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.restart()
        self.bot.options = b.Options(concurrent_exit=False)
        self.assertEqual(self.p["phase"], "MANUAL")
        self.assertIsNone(self.last)
        self.assertEqual(self.bot.daily(), 0)
        self.assertEqual((self.ex.coins, self.ex.short), (30, 30))
        self.assertTrue(all(o["category"] == "linear" for o in self.ex.posted[2:]))
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(len(self.ex.posted), 5)

    def test_partial_close_no_oversell(self):
        self.bot.options = b.Options(concurrent_exit=False)
        self.open()
        self.ex.converged()
        self.ex.instructions = [{"q": "12", "status": "Cancelled"},
                                {"q": "5", "status": "PartiallyFilledCanceled"}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual([o["qty"] for o in self.ex.posted[2:]], ["30", "12", "7", "18", "18"])
        self.assertEqual(self.ex.coins + self.ex.short, 0)
        self.finish()

    def test_exit_timeout_recovers_no_duplicate_sell(self):
        self.bot.options = b.Options(concurrent_exit=False)
        self.open()
        self.ex.converged()
        self.ex.instructions = [{}, {"timeout": True}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["pending"]["side"], "Sell")
        self.restart()
        self.ex.missing = False
        self.finish()
        self.assertEqual(len(self.ex.posted), 4)

    def test_manual_account_change_locks(self):
        self.open()
        self.ex.short = D("20")
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(len(self.ex.posted), 2)
        self.assertEqual(self.p["phase"], "OPEN")

    def test_missing_fee_data_pauses_and_resumes(self):
        self.ex.instructions = [{"fees": {}}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertIsNotNone(self.p["pending"])
        item = dict(symbol=SYM, orderId="1", execId="a", side="Buy", execFee=".03",
                    execQty="30", feeCurrency="USDT")
        self.ex.extra_exec = [item, item]
        self.open()
        self.assertEqual(self.p["fills"][0]["fee"], "0.03")
        self.assertEqual(len(self.ex.posted), 2)

    def test_non_usdt_discount_never_silently_ignored(self):
        self.ex.instructions = [{"fees": {"MNT": "0.05"}}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertIsNotNone(self.p["pending"])
        self.assertEqual(len(self.ex.posted), 1)

    def test_ledger_dedup_sign_filter_and_time(self):
        self.ex.event("1", id="a")
        self.ex.event("1", id="a")
        self.ex.event("-.21", id="b")
        self.ex.event("100", id="c", sym="ETHUSDT")
        self.ex.event("4", id="d", time=START - b.MS_DAY)
        actual = b.ledger_funding(self.ex, SYM, START - 3000, START + b.MS_DAY * 7)
        self.assertEqual(sum(x[1] for x in actual), D(".79"))
        self.assertEqual(len(actual), 2)

    def test_funding_no_linear_accrual_and_multiple_periods(self):
        self.reset("paper")
        self.open()
        self.ex.now += 1_800_000
        self.assertEqual(b.funding_total(self.ex, self.p), ZERO)
        self.ex.now += 6_000_000
        self.ex.history = [(START + 3600000, "-.001"), (START + 7200000, ".002")]
        expected = b.inventory(self.p).short * D("1.2") * D(".001")
        self.assertEqual(b.funding_total(self.ex, self.p), expected)
        self.assertEqual(b.funding_total(self.ex, self.p), expected)

    def test_missing_funding_suspends_final_accounting(self):
        self.open()
        self.ex.now += 3_620_000
        self.ex.history = [(self.ex.next_due, "-.001")]
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.ex.now += 6001
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["phase"], "SETTLE")
        self.assertIsNone(self.last)
        self.ex.event("-.03", time=self.ex.next_due)
        self.finish()
        self.assertEqual(self.last["funding"], "-0.03")

    def test_one_hour_cap_and_minutes_fallback(self):
        self.open()
        t = dict(fundingRate="-.005", nextFundingTime=str(self.ex.next_due),
                 fundingIntervalHour="1")
        rate, _, mins = b.funding_info(t, self.p["rules"])
        limit = START + 4 * 3_600_000
        self.assertEqual(b.exit_reason(self.p, D(".04"), 0, rate, mins, limit), "funding-cap")
        t["fundingIntervalHour"] = ""
        _, _, mins = b.funding_info(t, self.p["rules"])
        self.assertIsNone(b.exit_reason(self.p, D(".04"), 0, rate, mins, limit))
        self.assertEqual(mins, 240)

    def test_loss_limit_and_next_day(self):
        self.bot.state["daily"][b.trading_day(START)] = "-5"
        self.bot.tick()
        self.assertFalse(self.ex.posted)
        self.ex.now += b.MS_DAY
        self.ex.next_due += b.MS_DAY
        self.open()

    def test_stop_and_halt(self):
        self.cfg.stop.touch()
        self.bot.tick()
        self.assertFalse(self.ex.posted)
        self.cfg.stop.unlink()
        self.open()
        self.cfg.stop.touch()
        self.cfg.halt.touch()
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(len(self.ex.posted), 2)
        self.cfg.halt.unlink()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.finish()

    def test_decimal_steps_and_thin_depth(self):
        self.assertEqual(b.floor_step(".29", ".01"), D(".29"))
        self.assertEqual(b.ceil_step("1.04001", ".0001"), D("1.0401"))
        self.assertIsNone(b.walk([(D("1"), D("2"))], D(3)))
        self.assertEqual(b.walk([(D(1), D(10)), (D(2), D(10))], 20, True), (15, 20))
        self.assertTrue(b.cycles_ok(D(".04"), D("-.005")))
        self.assertFalse(b.cycles_ok(D(".04"), D("-.005001")))

    def test_daily_includes_rollback_fees_and_limits_followup(self):
        self.bot.state["daily"][b.trading_day(START)] = "-4.68"
        self.ex.instructions = [{}, {"q": "0", "status": "Cancelled"}]
        self.bot.tick()
        self.assertLess(self.bot.daily(), -5)
        self.restart()
        self.bot.tick()
        self.assertFalse(self.p)
        self.assertEqual(len(self.ex.posted), 3)


    def test_leverage_change_after_buy_trims_verified_spot(self):
        self.ex.before_order = lambda body: setattr(self.ex, "leverage", "3")
        self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual([x["category"] for x in self.ex.posted], ["spot", "spot"])
        self.assertEqual(self.last["reason"], "hedge-precondition-changed")
        self.assertEqual(self.ex.coins, 0)

    def test_disappearing_liquidity_no_profit_take(self):
        self.open()
        self.ex.converged()
        s, l = b.books(self.ex, SYM)
        s["b"] = [(D(1), D(1)), (D(".95"), D(500))]
        with patch.object(b, "books", return_value=(s, l)):
            self.bot.tick()
        self.assertEqual(self.p["phase"], "OPEN")
        self.assertEqual(len(self.ex.posted), 2)

    def test_thin_before_entry_does_not_change_leverage(self):
        self.ex.leverage = "3"
        s, l = b.books(self.ex, SYM)
        s["a"] = [(D(1), D("10")), (D("1.02"), D(1000))]
        with patch.object(b, "books", return_value=(s, l)):
            self.bot.tick()
        self.assertEqual(self.ex.count_posts, 0)

    def test_thin_vwap_shrinks_trade(self):
        s, l = b.books(self.ex, SYM)
        l["b"] = [(D("1.04"), D("19")), (D("1.039"), D(400))]
        r = b.trading_rules(self.ex.instruments["spot"], self.ex.instruments["linear"], SYM)
        self.assertEqual(b.size_plan(s, l, D(30), r, D(0), D(".001")), (D(15), D(".04")))

    def test_widen_stop_if_funding_quote_missing(self):
        """资金费方向完全未知时不启用正资费护盾，但仍须通过深度和确认窗口，不在行情缺失的瞬间割肉。"""
        self.open()
        self.p.pop("last_rate")  # 模拟重启后从未取到过资金费率：没有可沿用的方向
        self.ex.rate = ""
        self.ex.perp_ask = "1.08"
        for _ in range(18):
            self.bot.tick()
            self.assertEqual(self.p["phase"], "OPEN")
            self.ex.now += 10_000
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["reason"], "widened")
        self.assertEqual(self.ex.short + self.ex.coins, 0)
        self.finish()

    def test_second_settlement_is_not_silently_skipped(self):
        self.open()
        first = self.ex.next_due
        self.ex.now, self.ex.next_due = first+6000, first+3600000
        self.ex.history = [(first, ".001")]
        self.ex.event(".031", first)
        self.bot.tick()
        self.assertEqual(b.funding_total(self.ex, self.p), D(".031"))
        self.ex.now += 3600000
        self.ex.next_due += 3600000
        self.bot.tick()
        with self.assertRaises(b.Wait):
            b.funding_total(self.ex, self.p)
        self.ex.history.append((first+3600000, "-.002"))
        self.ex.event("-.062", first+3600000, id="second")
        self.assertEqual(b.funding_total(self.ex, self.p), D("-.031"))

    def test_dry_delisting_closes(self):
        self.reset("paper")
        self.open()
        with patch.object(b, "BLACKLIST", {SYM}):
            self.bot.tick()
        self.assertIsNone(self.p)
        self.assertEqual(self.last["reason"], "delist")

    def test_wallet_mismatch_after_close_prevents_settlement(self):
        self.open()
        self.ex.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.ex.coins = D("12")
        self.ex.now += 7000
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.p["phase"], "SETTLE")
        self.assertIsNone(self.last)
        self.ex.coins = ZERO
        self.finish()

    def test_live_unknown_order_and_mismatched_link(self):
        self.ex.instructions = [{"timeout": True}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.ex.missing = False
        row = self.ex.orders[self.p["pending"]["link"]]
        row["orderStatus"] = "PartiallyFilled"
        with self.assertRaises(b.Wait):
            self.bot.tick()
        row["orderStatus"], row["orderLinkId"] = "Filled", "wrong"
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(len(self.ex.posted), 1)
        self.assertIsNotNone(self.j.load()["position"]["pending"])

    def test_paper_positive_profit_take(self):
        self.reset("paper")
        self.ex.perp_bid = "1.05"
        self.open()
        self.ex.book_bid = "1"
        self.ex.perp_bid, self.ex.perp_ask = "1.015", "1.016"
        self.bot.tick()
        self.assertEqual(self.last["reason"], "profit-take")
        self.assertGreater(self.bot.daily(), 0)

    def test_insufficient_rollback_keeps_residual(self):
        self.ex.instructions = [{"q": "2", "status": "PartiallyFilledCanceled"}]
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.restart()
        self.assertEqual(self.p["phase"], "MANUAL")
        self.assertEqual(b.inventory(self.p).spot, 2)
        self.assertIsNone(self.last)

    def test_audit_is_read_only(self):
        self.open()
        before = self.cfg.state.read_bytes()
        cfg = b.Config.read("testnet", audit=True)
        self.ex.cfg = cfg
        audit = b.Bot(self.ex, b.Journal(cfg, self.ex.account), self.j.load())
        self.ex.converged()
        audit.tick()
        self.assertEqual(self.cfg.state.read_bytes(), before)
        self.assertEqual(len(self.ex.posted), 2)

    def test_cli_paper_two_runs_without_wallet_or_keys(self):
        from contextlib import redirect_stderr
        from io import StringIO
        self.reset("paper")
        with (patch.object(b, "Bybit", return_value=self.ex),
              patch.object(b, "credentials", wraps=b.credentials) as creds,
              patch.object(b.logging, "basicConfig"),
              patch.object(b.logging, "FileHandler"),
              redirect_stderr(StringIO())):
            self.assertEqual(b.main(["--once"]), 0)
            self.assertEqual(self.j.load()["position"]["phase"], "OPEN")
            self.ex.converged()
            self.assertEqual(b.main(["--once"]), 0)
            self.assertIsNone(self.j.load()["position"])
            self.assertTrue(all(call.args[0] == "paper" for call in creds.call_args_list))
            self.assertEqual(self.ex.count_posts, 0)
            self.assertEqual(b.main(["--live"]), 2)
            os.environ["DRY_RUN"] = "0"
            self.assertEqual(b.main(["--live", "--once"]), 2)


    def test_margin_disappears_after_buy(self):
        self.ex.before_order = lambda body: setattr(self.ex, "available", "0")
        self.bot.tick()
        self.assertEqual(self.ex.short + self.ex.coins, 0)
        self.assertEqual(self.last["reason"], "hedge-precondition-changed")
        self.assertEqual([r["category"] for r in self.ex.posted], ["spot", "spot"])

    def test_live_api_permission_check_before_spot_order(self):
        with patch.object(b, "ledger_funding", side_effect=b.Wait("permission")):
            self.bot.tick()
        self.assertFalse(self.ex.posted)

    def test_network_envelope_offline(self):
        import io
        import urllib.parse
        os.environ["DRY_RUN"] = "0"
        api = b.Bybit(self.cfg, ("dummy-id", "dummy-test-only"))
        with patch("urllib.request.build_opener") as op:
            net = op.return_value.open
            net.return_value = io.BytesIO(b'{"retCode":0,"result":{"list":[]}}')
            api.get("position/list", category="linear", symbol=SYM)
            req = net.call_args.args[0]
            self.assertEqual(urllib.parse.urlsplit(req.full_url).netloc, "api-testnet.bybit.com")
            self.assertEqual(req.get_method(), "GET")
            self.assertIn("X-bapi-sign", req.headers)
            net.return_value = io.BytesIO(b'{"retCode":10016,"result":{}}')
            with self.assertRaises(b.APIError):
                api.post("order/create", {"symbol": SYM})
            self.assertEqual(net.call_count, 2)
            net.return_value = io.BytesIO(b'{"retCode":0}')
            with self.assertRaises(b.Wait):
                api.get("position/list")
            net.return_value = io.BytesIO(b'not JSON')
            with self.assertRaises(b.Wait):
                api.get("position/list")

    def test_funding_pagination_repeated_cursor_rejected(self):
        with patch.object(self.ex, "get", return_value={"list": [], "nextPageCursor": "abc"}):
            with self.assertRaises(b.Wait):
                list(self.ex.pages("account/transaction-log"))

    def test_partial_hedge_quantities_conserved(self):
        for qty in ("0", "0.5", "4.99", "5", "12.01", "19.25", "27", "29.99"):
            with self.subTest(hedged=qty):
                self.ex.now += b.MS_DAY
                self.ex.next_due = self.ex.now + 3_600_000
                self.ex.book_ask, self.ex.book_bid = "1", ".99"
                self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
                self.ex.posted.clear()
                self.ex.instructions = [{}, {"q": qty, "status": "Cancelled"}]
                try:
                    self.bot.tick()
                except b.Wait:
                    self.assertEqual(self.p["phase"], "SETTLE")
                    self.finish()
                if self.p is not None and self.p["phase"] == "OPEN":
                    # 被智能保留的部分对冲仓位：已配平，随后收敛平仓核验总量守恒
                    self.assertEqual((self.ex.coins, self.ex.short), (D(qty), D(qty)))
                    self.ex.converged()
                    with self.assertRaises(b.Wait):
                        self.bot.tick()
                    self.assertEqual(self.p["phase"], "SETTLE")
                    self.finish()
                self.assertIsNone(self.p)
                self.assertEqual(self.ex.coins + self.ex.short, 0)
                sold = sum(D(o["qty"]) for o in self.ex.posted
                           if o["category"] == "spot" and o["side"] == "Sell")
                covered = sum(D(o["qty"]) for o in self.ex.posted
                              if o["category"] == "linear" and o["side"] == "Buy")
                self.assertEqual(sold, 30)
                self.assertEqual(covered, D(qty))


if __name__ == "__main__":
    unittest.main()

