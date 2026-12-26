"""风控加固离线测试：跨日人工解锁冻结、卖一价缺失、防插针计时、单笔亏损上限与资金费行情中断。"""
import os
from decimal import Decimal as D
import unittest
from unittest.mock import patch

import basis_bot_v3 as b
import test_basis_bot_v3 as base

SYM, ZERO = base.SYM, base.ZERO
STEP_MS = 10_000


class RiskHardeningTests(unittest.TestCase):
    def setUp(self):
        self.fx = base.BasisCase()
        self.fx.setUp()
        self.addCleanup(self.fx.doCleanups)
        self.ex, self.bot = self.fx.ex, self.fx.bot

    def step(self, ms=STEP_MS):
        """推进一轮持仓监控；触发退出时并发平仓会以 Wait 结束本轮。"""
        self.ex.now += ms
        try:
            self.bot.tick()
        except b.Wait:
            pass
        return self.fx.p["phase"]

    def enter_manual_with_flash_swap(self):
        """买入现货后对冲 0 成交、现货三次卖不掉进入 MANUAL，随后人工闪兑清仓（没有盘口成交明细）。"""
        self.ex.instructions = [{}] + [{"q": "0", "status": "Cancelled"}] * 4
        with self.assertRaises(b.StopBot):
            self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "MANUAL")
        self.ex.coins = ZERO

    def scan_posts(self):
        """行情保持可开仓，执行一轮扫描，返回是否新开了仓。"""
        self.ex.next_due = self.ex.now + 3_600_000
        before = len(self.ex.posted)
        self.bot.tick()
        return len(self.ex.posted) > before

    # ---------- 跨日人工解锁 ----------
    def test_unreconciled_unlock_next_day_still_freezes_new_entries(self):
        self.enter_manual_with_flash_swap()
        self.ex.now += 2 * b.MS_DAY  # 仓位前天进入 MANUAL，今天才解锁
        self.assertEqual(self.bot.resolve_manual(), 0)
        self.assertEqual(self.fx.last["accounting"], "manual-unreconciled")
        self.assertEqual(self.fx.last["resolved_ts"], self.ex.now)
        self.assertFalse(self.scan_posts())

    def test_unreconciled_freeze_survives_midnight_and_lifts_after_24h(self):
        self.enter_manual_with_flash_swap()
        self.assertEqual(self.bot.resolve_manual(), 0)
        unlocked = self.ex.now
        self.ex.now = unlocked + b.MS_DAY - 60_000
        self.assertNotEqual(b.trading_day(unlocked), b.trading_day(self.ex.now))
        self.assertFalse(self.scan_posts())
        self.fx.restart()
        self.bot = self.fx.bot
        self.assertFalse(self.scan_posts())
        self.ex.now = unlocked + b.MS_DAY + 1
        self.assertTrue(self.scan_posts())

    def test_legacy_unreconciled_record_without_unlock_time_freezes_from_last_fill(self):
        self.enter_manual_with_flash_swap()
        self.assertEqual(self.bot.resolve_manual(), 0)
        del self.fx.last["resolved_ts"]
        closed = self.fx.last["ts"]
        self.ex.now = closed + b.MS_DAY - 60_000
        self.assertFalse(self.scan_posts())
        self.ex.now = closed + b.MS_DAY + 1
        self.assertTrue(self.scan_posts())

    # ---------- 合约卖一价缺失 ----------
    def drop_perp_ask(self):
        orig = self.ex.market

        def market(name, **kw):
            data = orig(name, **kw)
            if name == "tickers" and kw.get("category") == "linear":
                for row in data["list"]:
                    row.pop("ask1Price", None)
            return data

        return patch.object(self.ex, "market", side_effect=market)

    def test_missing_perp_ask_does_not_block_convergence_exit(self):
        self.fx.open()
        self.ex.liq_price, self.ex.mark_price = "5", "1.01"
        self.ex.converged()
        with self.drop_perp_ask():
            with self.assertRaises(b.Wait):
                self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))

    def test_missing_perp_ask_still_exits_on_liquidation_risk_from_account_snapshot(self):
        self.fx.open()
        self.ex.liq_price, self.ex.mark_price = "1.2", "1.06"
        with self.drop_perp_ask():
            with self.assertRaises(b.Wait):
                self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "liq-risk")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))

    # ---------- 防插针计时 ----------
    def open_widened_negative_funding(self):
        """入场基差 4%，随后负资费且退出基差约 9.1%（超过 2 倍止损线），亏损远未到单笔上限。"""
        self.fx.open()
        self.ex.rate = "-0.0001"
        self.ex.perp_ask = "1.08"

    def test_widen_timer_pauses_while_depth_is_missing(self):
        self.open_widened_negative_funding()
        self.assertEqual(self.step(), "OPEN")
        started = self.fx.p["widen_since"]
        self.ex.book_depth = self.ex.perp_depth = "1"
        for _ in range(17):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.fx.p["widen_since"], started)
        self.assertEqual(self.fx.p["widen_ms"], 0)

        # 深度恢复时距离起点已满 180s，但有深度的超标观测只有起点一次：不得止损。
        self.ex.book_depth = self.ex.perp_depth = "999"
        self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.fx.p["widen_ms"], 0)

        # 此后每一轮有深度的连续观测才计时，累计满 180s 才止损。
        for _ in range(17):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.fx.p["widen_ms"], 170_000)
        self.assertEqual(self.step(), "SETTLE")
        self.assertEqual(self.fx.p["reason"], "widened")

    def test_widen_timer_ignores_time_without_observations(self):
        self.open_widened_negative_funding()
        self.assertEqual(self.step(), "OPEN")
        # 10 分钟没有任何观测（接口故障、HALT 或重启）后仅超标一次：不得止损。
        self.assertEqual(self.step(600_000), "OPEN")
        self.assertEqual(self.fx.p["widen_ms"], 0)
        for _ in range(17):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.step(), "SETTLE")
        self.assertEqual(self.fx.p["reason"], "widened")

    def test_widen_timer_survives_restart(self):
        self.open_widened_negative_funding()
        for _ in range(10):
            self.assertEqual(self.step(), "OPEN")
        self.fx.restart()
        self.bot = self.fx.bot
        self.assertEqual(self.fx.p["widen_ms"], 90_000)
        for _ in range(8):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.step(), "SETTLE")

    def test_widen_timer_resets_when_basis_recovers(self):
        self.open_widened_negative_funding()
        for _ in range(10):
            self.assertEqual(self.step(), "OPEN")
        self.ex.perp_ask = "1.06"
        self.assertEqual(self.step(), "OPEN")
        for key in b.WIDEN_KEYS:
            self.assertNotIn(key, self.fx.p)

    def test_widen_confirmation_unit_rules(self):
        p = {}
        self.assertFalse(b.widen_confirmed(p, 0, False, 180_000))
        self.assertEqual(p, {})
        self.assertFalse(b.widen_confirmed(p, 0, True, 180_000))
        self.assertFalse(b.widen_confirmed(p, 30_000, True, 180_000))
        self.assertEqual(p["widen_ms"], 30_000)
        self.assertFalse(b.widen_confirmed(p, 60_001, True, 180_000))
        self.assertEqual(p["widen_ms"], 30_000)

        # 超过作废时限没有任何观测：从头重计。
        expired = 60_001 + b.WIDEN_EXPIRE_MS + 1
        self.assertFalse(b.widen_confirmed(p, expired, True, 180_000))
        self.assertEqual((p["widen_since"], p["widen_ms"]), (expired, 0))

        # 旧版状态只有 widen_since：无法证明连续性，从头重计。
        legacy = {"widen_since": 0}
        self.assertFalse(b.widen_confirmed(legacy, 500_000, True, 180_000))
        self.assertEqual((legacy["widen_since"], legacy["widen_ms"]), (500_000, 0))

        # 确认窗口为 0 时，有深度即刻确认，无深度永不确认。
        self.assertTrue(b.widen_confirmed({}, 0, True, 0))
        self.assertFalse(b.widen_confirmed({}, 0, False, 0))

    # ---------- 单笔亏损上限 ----------
    def squeeze(self):
        """持续逼空：现货 1.10、合约 1.40，退出基差 27.27%，资金费为正。"""
        self.ex.rate = "0.0005"
        self.ex.book_ask, self.ex.book_bid = "1.101", "1.10"
        self.ex.perp_ask, self.ex.perp_bid = "1.40", "1.399"

    def test_sustained_squeeze_under_positive_funding_hits_loss_cap(self):
        self.fx.open()
        self.squeeze()
        self.assertEqual(self.step(), "OPEN")
        self.assertEqual(len(self.ex.posted), 2)
        for _ in range(17):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.step(), "SETTLE")
        self.assertEqual(self.fx.p["reason"], "loss-cap")
        self.assertEqual((self.ex.coins, self.ex.short), (ZERO, ZERO))

    def test_squeeze_wick_shorter_than_confirm_window_is_not_cut(self):
        self.fx.open()
        self.squeeze()
        for _ in range(12):
            self.assertEqual(self.step(), "OPEN")
        self.ex.book_ask, self.ex.book_bid = "1", ".99"
        self.ex.perp_ask, self.ex.perp_bid = "1.06", "1.04"
        self.assertEqual(self.step(), "OPEN")
        self.assertNotIn("widen_since", self.fx.p)
        self.assertEqual(len(self.ex.posted), 2)

    def test_positive_funding_shield_holds_below_loss_cap(self):
        """基差扩大到 2 倍以上但亏损未到上限：正资费护盾照旧不割肉。"""
        self.fx.open()
        self.ex.rate = "0.0005"
        self.ex.perp_ask = "1.12"
        for _ in range(40):
            self.assertEqual(self.step(), "OPEN")
        self.assertNotIn("widen_since", self.fx.p)

    def test_loss_cap_can_be_disabled(self):
        self.bot.options = b.Options(max_loss_ratio=ZERO)
        self.fx.open()
        self.squeeze()
        for _ in range(40):
            self.assertEqual(self.step(), "OPEN")

    def test_loss_cap_timer_pauses_without_depth(self):
        self.fx.open()
        self.squeeze()
        for _ in range(10):
            self.assertEqual(self.step(), "OPEN")
        self.ex.book_depth = self.ex.perp_depth = "1"
        for _ in range(30):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.fx.p["widen_ms"], 90_000)
        self.ex.book_depth = self.ex.perp_depth = "999"
        # 深度恢复后的第一轮不计时，之后还需再累计 90s。
        for _ in range(9):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.step(), "SETTLE")
        self.assertEqual(self.fx.p["reason"], "loss-cap")

    def test_loss_cap_scales_with_position_not_entry_basis(self):
        p = {"symbol": SYM, "fills": [
            {"link": "a", "cat": "spot", "side": "Buy", "q": "30", "v": "30",
             "base_fee": "0", "fee": "0", "ts": 1},
            {"link": "b", "cat": "linear", "side": "Sell", "q": "30", "v": "33",
             "base_fee": "0", "fee": "0", "ts": 2},
        ]}
        opts = b.Options(widen_confirm_ms=0)
        self.assertIsNone(b.exit_reason(p, D(".15"), None, D(".001"), 240, 0,
                                        options=opts, close_net=D("-3.59")))
        self.assertEqual(b.exit_reason(p, D(".15"), None, D(".001"), 240, 0,
                                       options=opts, close_net=D("-3.6")), "loss-cap")

    def test_loss_ratio_option_validation(self):
        with patch.dict(os.environ, {"BASIS_MAX_LOSS_RATIO": "0"}):
            self.assertEqual(b.Options.read().max_loss_ratio, ZERO)
        with patch.dict(os.environ, {"BASIS_MAX_LOSS_RATIO": "0.2"}):
            self.assertEqual(b.Options.read().max_loss_ratio, D("0.2"))
        self.assertEqual(b.Options.read().max_loss_ratio, D("0.12"))
        for bad in ("0.01", "-1", "1.5", "abc"):
            with patch.dict(os.environ, {"BASIS_MAX_LOSS_RATIO": bad}):
                with self.assertRaises(b.StopBot):
                    b.Options.read()

    # ---------- 资金费行情中断 ----------
    def test_funding_quote_outage_keeps_last_known_positive_direction(self):
        self.fx.open()
        self.ex.rate = "0.0005"
        self.assertEqual(self.step(), "OPEN")
        self.ex.rate = ""  # 资金费行情中断
        self.ex.perp_ask = "1.12"  # 同时合约插针
        for _ in range(30):
            self.assertEqual(self.step(), "OPEN")
        self.assertNotIn("widen_since", self.fx.p)
        self.assertEqual(len(self.ex.posted), 2)

    def test_stale_funding_direction_expires_and_falls_back_to_confirm_window(self):
        self.fx.open()
        self.ex.rate = "0.0005"
        self.assertEqual(self.step(), "OPEN")
        self.ex.rate = ""
        self.ex.perp_ask = "1.12"
        self.assertEqual(self.step(b.RATE_HINT_MS + 1), "OPEN")
        self.assertIn("widen_since", self.fx.p)
        for _ in range(17):
            self.assertEqual(self.step(), "OPEN")
        self.assertEqual(self.step(), "SETTLE")
        self.assertEqual(self.fx.p["reason"], "widened")

    def test_last_known_negative_direction_does_not_shield(self):
        self.fx.open()
        self.ex.rate = "-0.0001"
        self.assertEqual(self.step(), "OPEN")
        self.ex.rate = ""
        self.ex.perp_ask = "1.08"
        self.assertEqual(self.step(), "OPEN")
        self.assertIn("widen_since", self.fx.p)


if __name__ == "__main__":
    unittest.main()
