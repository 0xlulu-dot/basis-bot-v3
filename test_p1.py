"""P1 单元及交易流程回归。只用合成数据，禁用所有外网接口。"""
import contextlib
import io
import json
import os
import threading
import unittest
import urllib.error
from decimal import Decimal as D
from unittest.mock import Mock, patch

import basis_bot_v3 as b
import test_basis_bot_v3 as fake

SYM, START = fake.SYM, fake.START


def level1(sym=SYM, ts=START, bid=".999", ask="1", size="100", kind="snapshot"):
    return json.dumps({"topic": "orderbook.1." + sym, "ts": ts, "type": kind,
                       "data": {"s": sym, "b": [[bid, size]], "a": [[ask, size]], "u": 4}})


def notice(title, desc="", days=0):
    return {"type": {"key": "delistings"}, "title": title, "description": desc,
            "url": "https://announcements.bybit.com/en/article/example/",
            "publishTime": START - days * b.MS_DAY}


def article_page(*records):
    return {"total": len(records), "list": list(records)}


class P1Tests(unittest.TestCase):
    def setUp(self):
        self.fx = fake.BasisCase()
        self.fx.setUp()
        self.addCleanup(self.fx.doCleanups)
        self.api, self.bot = self.fx.ex, self.fx.bot
        self.feed, self.risk = self.bot.radar, self.bot.risks
        self.notices = []
        self.bot.notify = self.risk.notify = lambda key, msg, *rest: self.notices.append((key, msg))
        self.feed.targets([SYM])

    def candles(self, count=120):
        end = START // b.BAR_MS * b.BAR_MS
        return [[end-i*b.BAR_MS, "1", "1", "1", "1"] for i in range(count)]

    def test_profile_excludes_open_bar_and_checks_alignment(self):
        a, c = self.candles(), self.candles()
        c[0][4] = "999"
        c[50][0] += 1000
        hist = b.paired_profile(a, c, START)
        self.assertEqual(hist.count, 49)
        self.assertEqual(hist.center, 0)
        c[3][0] += 900
        with self.assertRaises(b.Wait):
            b.paired_profile(a, c, START)

    def test_profile_win_windows_are_complete(self):
        a, c = self.candles(), self.candles()
        for i in (1, 18, 40, 70, 95):
            c[i][4] = "1.055"
        hist = b.paired_profile(a, c, START)
        self.assertEqual((hist.wins, hist.episodes, hist.minutes), (4, 4, 5))

    def test_profile_cache_expires_after_bar(self):
        x = self.bot.profiles.get(SYM)
        count = self.api.public_reads
        self.assertIs(self.bot.profiles.get(SYM), x)
        self.assertEqual(self.api.public_reads, count)
        self.api.now += b.BAR_MS
        self.assertIsNot(self.bot.profiles.get(SYM), x)

    def test_dynamic_never_lowers_four_percent(self):
        stats = b.Profile(288, D("-.1"), D(0), D(0), 0, 0, 60)
        self.assertEqual(b.dynamic_floor(stats, D(".001"), D(".0005"), D(".8"), 2), D(".04"))
        self.assertGreater(b.dynamic_floor(stats, D(".001"), D(".0005"), D("-.05"), 1), D(".04"))
        volatile = b.Profile(288, D(".045"), D(".005"), D(".01"), 0, 0, 60)
        self.assertGreater(b.dynamic_floor(volatile, D(".001"), D(".0005"), D(0), 1), D(".06"))

    def test_actual_hedge_limit_and_state_use_dynamic_threshold(self):
        hist = b.Profile(200, D(".045"), D(".002"), D(".001"), 1, 2, 60)
        self.api.perp_bid, self.api.perp_ask = "1.055", "1.056"
        with patch.object(self.bot.profiles, "get", return_value=hist):
            self.bot.tick()
        self.assertEqual(self.fx.p["entry_floor"], "0.051")
        self.assertEqual(self.api.posted[1]["price"], "1.051")
        self.assertTrue(D(self.fx.p["score"]) >= 50)

    def test_dynamic_filter_blocks_without_leverage_call(self):
        self.api.leverage = "4"
        hist = b.Profile(260, D(".055"), D(".01"), D(".002"), 1, 2, 60)
        with patch.object(self.bot.profiles, "get", return_value=hist):
            self.bot.tick()
        self.assertEqual(self.api.count_posts, 0)

    def test_profile_failure_does_not_block_exit(self):
        self.fx.open()
        self.api.converged()
        with patch.object(self.bot.profiles, "get", side_effect=b.Wait("missing")):
            with self.assertRaises(b.Wait):
                self.bot.tick()
        self.assertEqual(self.fx.p["phase"], "SETTLE")
        self.assertEqual(self.api.coins + self.api.short, 0)

    def test_scoring_uses_multiple_factors(self):
        good = b.Profile(200, D(0), D(0), D(0), 8, 9, 20)
        bad = b.Profile(200, D(0), D(".009"), D(".01"), 0, 9, 60)
        def assess(sym, spread, depth, diff, hist, rate):
            s = {"a": [(D(1), depth)], "b": [(1 - spread, depth)]}
            l = {"b": [(1 + diff, depth)], "a": [(1 + diff + spread, depth)]}
            return b.score_plan(sym, s, l, D(30), diff, D(".04"), hist,
                                D(".001"), D(".0005"), rate, 1)
        first = assess("A", D(".001"), D(400), D(".06"), good, D(".0001"))
        second = assess("B", D(".019"), D(64), D(".08"), bad, D("-.005"))
        self.assertEqual(sorted([second, first], key=b.Opportunity.key), [first, second])
        self.assertEqual(first.score, sum(first.parts))
        self.assertLess(first.costs, first.basis)
        self.assertTrue(0 < second.score < first.score <= 100)
        self.assertLess(second.funding, 0)
        self.assertGreater(first.funding, 0)

    def test_funding_impacts_time_window(self):
        self.assertEqual(b.funding_count(START, START+10_000, D(20), 60), 3)
        self.assertEqual(b.funding_count(START, START+3600_001, D(60), 60), 0)
        with self.assertRaises(b.Wait):
            b.funding_count(START, START, D(60), 60)

    def test_bad_score_does_not_create_orders(self):
        self.bot.options = b.Options(min_score=99)
        self.bot.tick()
        self.assertIsNone(self.fx.p)
        self.assertEqual(self.api.count_posts, 0)

    def test_full_scan_chooses_higher_score_not_highest_basis(self):
        from dataclasses import replace
        original = self.bot.quote(SYM, D(30))
        op = original[0]
        large = replace(op, symbol="OTHERUSDT", score=D("52"), basis=D(".12"))
        def quote(sym, cap):
            return original if sym == SYM else (large, *original[1:])
        signals = [(D(".12"), large.symbol), (D(".04"), SYM)]
        with patch.object(b, "ticker_universe", return_value=(signals, signals)), \
                patch.object(self.bot, "quote", side_effect=quote):
            self.bot.tick()
        self.assertEqual(self.api.posted[0]["symbol"], SYM)
        self.assertTrue(all(x["symbol"] == SYM for x in self.api.posted))

    def test_recheck_before_buy(self):
        old = self.bot.rank(D(30))
        self.api.perp_bid = "1.003"
        with patch.object(self.bot, "rank", return_value=old):
            self.bot.tick()
        self.assertFalse(self.api.posted)

    def test_websocket_pair_wakes_only_with_valid_quotes(self):
        self.feed.receive("spot", level1())
        self.assertFalse(self.feed.wake.is_set())
        self.feed.receive("linear", level1(bid="1.05", ask="1.051"))
        self.assertTrue(self.feed.wake.is_set())
        self.assertEqual(self.feed.candidates(), [(D(".05"), SYM)])
        self.api.now += 4001
        self.assertEqual(self.feed.candidates(), [])

    def test_websocket_stale_skew_reordering(self):
        self.feed.receive("spot", level1(ts=START - 3000))
        self.feed.receive("linear", level1(bid="1.05", ask="1.051"))
        self.assertFalse(self.feed.candidates())
        self.feed.receive("spot", level1())
        self.feed.receive("linear", level1(ts=START - 500, bid=".95", ask=".99"))
        self.assertTrue(self.feed.candidates())
        self.feed.receive("spot", level1(size="0"))
        self.assertFalse(self.feed.candidates())

    def test_disconnect_invalidates_and_held_position_wakes(self):
        self.feed.targets([], SYM)
        self.feed.receive("spot", level1())
        self.feed.receive("linear", level1(bid="1.001", ask="1.002"))
        self.assertTrue(self.feed.wake.is_set())
        self.feed.clear("spot")
        self.assertFalse(self.feed.wake.is_set())
        self.assertFalse(self.feed.candidates())

    def test_ws_untrusted_delta_and_error(self):
        with self.assertRaises(b.Wait):
            self.feed.receive("spot", level1(kind="delta"))
        with self.assertRaises(b.Wait):
            self.feed.receive("linear", '{"op":"subscribe","success":false}')
        self.assertLessEqual(max(map(len, self.feed.batches(map(str, range(31))))), 10)
        self.assertIn("testnet", self.feed.host)
        self.assertNotIn("testnet", b.Radar("paper", b.Options()).host)

    def test_ws_fast_path_still_validates_rest(self):
        self.feed.receive("spot", level1())
        self.feed.receive("linear", level1(bid="1.12", ask="1.121"))
        self.api.perp_bid = "1.01"
        with patch.object(b, "ticker_universe", side_effect=AssertionError("no full scan")):
            self.bot.tick(fast=True)
            self.assertFalse(self.api.posted)
            self.api.perp_bid = "1.04"
            self.bot.tick(fast=True)
        self.assertEqual(len(self.api.posted), 2)

    def test_ws_rejected_when_not_watched(self):
        self.feed.receive("spot", level1(sym="XUSDT"))
        self.feed.receive("linear", level1(sym="XUSDT", bid="1.99", ask="2"))
        self.assertFalse(self.feed.candidates())
        self.assertFalse(self.feed.wake.is_set())

    def test_announcements_avoid_substring_matches(self):
        self.assertEqual(b.notice_pairs("Delisting of XTESTUSDT Perpetual Contract"), {"XTESTUSDT"})
        self.assertEqual(b.notice_pairs("Notice of TEST Delisting"), {SYM})
        self.assertEqual(b.notice_pairs("Bybit to Delist 2 Tokens", "Spot pairs TEST/USDT and BTC-USDT."),
                         {SYM, "BTCUSDT"})
        self.assertFalse(b.notice_pairs("Bybit to delist TESTUSDT as collateral"))
        self.assertFalse(b.notice_pairs("Delisting of TESTUSDC Perpetual Contract"))

    def test_batch_detail_lookup_and_cache(self):
        r = article_page(notice("Bybit to Delist 2 Token(s) on Friday"))
        with patch.object(self.api, "announcement_page", return_value=r), \
                patch.object(b, "article_text", return_value="Spot: TESTUSDT,XYZUSDT") as detail:
            self.bot.tick()
            self.api.now += 301000
            self.risk.refresh()
            self.assertEqual(detail.call_count, 1)
        self.assertTrue(self.risk.reason(SYM))
        self.assertEqual(self.api.count_posts, 0)
        self.assertTrue(self.notices)

    def test_official_only_announcement_links(self):
        for url in ["http://announcements.bybit.com/en/article/a",
                    "https://announcements.bybit.com.bad/en/article/x",
                    "https://user@announcements.bybit.com/en/article/y",
                    "https://announcements.bybit.com/redirect"]:
            with self.assertRaises(b.Wait):
                b.article_text(url)

    def test_unparsed_batch_blocks_live_entries(self):
        page = article_page(notice("Bybit to Delist 3 Token(s)"))
        with patch.object(self.api, "announcement_page", return_value=page), \
                patch.object(b, "article_text", return_value="No symbols in summary"):
            self.risk.refresh()
            self.assertEqual(self.risk.snapshot[2], 1)
            self.api.cfg = b.Config.read("live")
            with self.assertRaises(b.Wait):
                self.risk.ensure()

    def test_announcement_cache_failure_and_expiry(self):
        with patch.object(self.api, "announcement_page", side_effect=b.Wait("offline")):
            with self.assertRaises(b.Wait):
                self.bot.tick()
        self.api.now += 61000
        self.risk.ensure()
        with patch.object(self.api, "announcement_page", side_effect=b.Wait("offline")):
            self.api.now += 301000
            self.risk.ensure()
            self.api.now += 601000
            with self.assertRaises(b.Wait):
                self.risk.ensure()
        self.assertEqual(self.api.count_posts, 0)

    def test_st_spot_and_delist_flag(self):
        self.api.instruments["spot"]["stTag"] = "1"
        self.bot.tick()
        self.assertFalse(self.api.posted)
        self.api.instruments["spot"]["stTag"] = "0"
        self.fx.open()
        self.api.now += 61000
        self.api.instruments["linear"]["deliveryTime"] = str(self.api.now + 500000)
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertEqual(self.fx.p["reason"], "delist")
        self.assertEqual(self.api.coins + self.api.short, 0)

    def test_notice_alone_does_not_liquidate_holding(self):
        self.fx.open()
        self.api.now += 310000
        with patch.object(self.api, "announcement_page",
                          return_value=article_page(notice("Delisting of TESTUSDT"))):
            self.bot.tick()
        self.assertTrue(any(key.startswith("held-risk-") for key, _ in self.notices))
        self.assertEqual(self.fx.p["phase"], "OPEN")
        self.assertEqual(len(self.api.posted), 2)

    def test_order_alerts_only_when_confirmed(self):
        self.api.instructions = [{}, {"timeout": True}]
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertFalse(any(key.startswith("open-") for key, _ in self.notices))
        self.api.missing = False
        self.bot.tick()
        self.bot.tick()
        self.assertEqual(sum(k.startswith("open-") for k, _ in self.notices), 1)
        self.api.converged()
        with self.assertRaises(b.Wait):
            self.bot.tick()
        self.assertFalse(any(k.startswith("close-") for k, _ in self.notices))
        self.fx.finish()
        self.assertTrue(any(k.startswith("close-") for k, _ in self.notices))

    def test_telegram_disabled_by_default_and_deduplicated(self):
        self.assertIsNone(b.Telegram.create("paper"))
        with patch.dict(os.environ, {"TELEGRAM_ENABLED": "1", "TELEGRAM_CHAT_ID": "123",
                                     "TELEGRAM_BOT_TOKEN": "999:" + "example" * 4}):
            tg = b.Telegram.create("paper")
        self.assertIsNotNone(tg)
        tg.publish("one", "hello")
        tg.publish("one", "hello")
        self.assertEqual(tg.items.qsize(), 1)
        self.assertIn("模拟", tg.items.get_nowait())

    def test_telegram_transport_429_then_success(self):
        tg = b.Telegram("testnet", "dummy", "1234")
        with patch("urllib.request.build_opener") as op:
            fn = op.return_value.open
            fn.side_effect = [urllib.error.HTTPError("fake", 429, "test", {},
                              io.BytesIO(b'{"ok":false,"error_code":429,"parameters":{"retry_after":3}}')),
                              io.BytesIO(b'{"ok":true}')]
            self.assertEqual(tg._send("hello"), 3)
            self.assertEqual(tg._send("hello"), 0)
            req = fn.call_args.args[0]
            self.assertEqual(json.loads(req.data), {"chat_id": "1234", "text": "hello"})
            self.assertEqual(req.get_method(), "POST")

    def test_notification_worker_does_not_block_and_hides_token(self):
        tg = b.Telegram("paper", "dummy-secret", "123")
        started, release = threading.Event(), threading.Event()
        def failing(_):
            started.set()
            release.wait(2)
            raise ValueError("dummy-secret")
        with patch.object(tg, "_send", side_effect=failing), patch.object(b.LOG, "warning") as warn:
            tg.thread.start()
            try:
                tg.publish("k", "test")
                self.assertTrue(started.wait(1))
                self.fx.open()
                self.assertTrue(tg.thread.is_alive())
            finally:
                release.set()
                tg.close()
            self.assertNotIn("dummy-secret", str(warn.call_args_list))

    def test_read_only_cli_never_posts_or_sends(self):
        with patch.object(b, "Bybit", return_value=self.api), \
                patch.object(b, "credentials", side_effect=AssertionError("keys")), \
                patch.object(b.Telegram, "create", side_effect=AssertionError("message")), \
                patch.object(b.logging, "basicConfig"), contextlib.redirect_stdout(io.StringIO()) as out:
            self.api.cfg, self.api.account = b.Config.read("paper", True), "paper"
            self.assertEqual(b.main(["--rank"]), 0)
            self.assertEqual(b.main(["--demo"]), 0)
            self.assertIn("ALPHAUSDT", out.getvalue())
        self.assertEqual(self.api.count_posts, 0)

    def test_telegram_selfcheck_never_uses_exchange(self):
        fake_tg = Mock()
        fake_tg._send.return_value = 0
        with patch.object(b.Telegram, "create", return_value=fake_tg), \
                patch.object(b, "credentials", side_effect=AssertionError("keys")), \
                patch.object(b, "Bybit", side_effect=AssertionError("exchange")), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(b.main(["--telegram-test"]), 0)
            fake_tg._send.assert_called_once()
            fake_tg._send.side_effect = RuntimeError("hidden-telegram-token")
            self.assertEqual(b.main(["--telegram-test"]), 2)
            self.assertNotIn("hidden-telegram-token", err.getvalue())
            self.assertEqual(b.main(["--telegram-test", "--live"]), 2)

    def test_websocket_absent_preserves_rest_scan(self):
        with patch.dict("sys.modules", {"websockets.sync.client": None}):
            self.feed.start()
        self.assertEqual(self.feed.threads, [])
        self.fx.open()

    def test_event_loop_fast_wake(self):
        ticks = []
        def simulate(fast):
            ticks.append(fast)
            if len(ticks) == 2:
                raise KeyboardInterrupt()
            self.feed.wake.set()
        with patch.object(self.bot, "tick", side_effect=simulate), \
                patch.object(self.feed, "start"), patch.object(self.risk, "start"), \
                patch.object(b.time, "sleep"):
            with self.assertRaises(KeyboardInterrupt):
                b.run_loop(self.bot, False)
        self.assertEqual(ticks, [False, True])

    def test_profile_uses_real_rolling_window_after_gap(self):
        first = self.candles(200)
        second = self.candles(200)
        second.pop(25)
        with self.assertRaises(b.Wait):
            b.paired_profile(first, second, START)
        second = self.candles(200)
        second.pop(90)
        self.assertEqual(b.paired_profile(first, second, START).count, 89)

    def test_cache_retries_incomplete_body(self):
        batch = article_page(notice("Bybit to Delist 2 Trading Pairs"))
        with patch.object(self.api, "announcement_page", return_value=batch), \
                patch.object(b, "article_text", side_effect=["unavailable", "FOOUSDT,TESTUSDT"]):
            self.risk.refresh()
            self.assertEqual(self.risk.snapshot[2], 1)
            self.api.now += 301000
            self.risk.refresh()
            self.assertEqual(self.risk.snapshot[2], 0)
            self.assertTrue(self.risk.reason(SYM))

    def test_legacy_v2_holding_recovers_without_another_buy(self):
        self.fx.open()
        for key in ("score", "scenario_edge", "observations", "wins", "episodes",
                    "open_reported", "entry_floor"):
            self.fx.p.pop(key)
        self.bot.save()
        self.fx.restart()
        self.fx.open()
        self.assertEqual(len(self.api.posted), 2)
        self.api.converged()
        with self.assertRaises(b.Wait):
            self.fx.bot.tick()
        self.fx.finish()
        self.assertEqual(self.fx.last["entry_floor"], "0.04")

    def test_settings_bounds(self):
        with patch.dict(os.environ, {"BASIS_WS_LIMIT": "0"}):
            with self.assertRaises(b.StopBot):
                b.Options.read()
        with patch.dict(os.environ, {"BASIS_BLOCKLIST": " TESTusdt, ETHUSDT"}):
            self.assertEqual(b.Options.read().excluded, {SYM, "ETHUSDT"})

    def test_bulk_usdc_pair_delisting_does_not_block_usdt(self):
        response = article_page(notice("Bybit to Delist 2 Trading Pair(s) on Friday"))
        with patch.object(self.api, "announcement_page", return_value=response), \
                patch.object(b, "article_text", return_value="PYTHUSDC,2ZUSDC"):
            self.risk.refresh()
        self.assertFalse(self.risk.reason("PYTHUSDT"))
        self.assertEqual(self.risk.snapshot[2], 0)

    def test_token_delisting_and_pair_delisting_are_different(self):
        self.assertEqual(b.notice_pairs("Bybit to Delist 2 Token(s)", "SYMUSDC,XYZUSDT"),
                         {"SYMUSDT", "XYZUSDT"})
        self.assertEqual(b.notice_pairs("Bybit to Delist 2 Trading Pairs", "SYMUSDC,XYZUSDT"),
                         {"XYZUSDT"})

    def test_notice_redirect_stays_on_official_host(self):
        with patch("urllib.request.build_opener") as op:
            op.return_value.open.side_effect = urllib.error.HTTPError(
                "fake", 302, "", {"Location": "https://unrelated.example/en/article/other"}, None)
            with self.assertRaises(b.Wait):
                b.article_text("https://announcements.bybit.com/en-US/article/123")
            self.assertEqual(op.return_value.open.call_count, 1)


if __name__ == "__main__":
    unittest.main()

