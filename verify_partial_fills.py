"""额外检查 120 种合约开仓 / 平仓数量。完全离线。"""
from decimal import Decimal as D
import unittest

import basis_bot_v3 as b
import test_basis_bot_v3 as fixtures


class PartialFillMatrix(unittest.TestCase):
    def test_flat_after_confirmed_partial_fill(self):
        for mode in ("hedge", "cover"):
            for x in range(60):
                n = D(x) / 2
                with self.subTest(stage=mode, qty=n):
                    self.one_run(mode, n)

    def one_run(self, mode, n):
        fixture = fixtures.BasisCase()
        try:
            fixture.setUp()
            ex, bot = fixture.ex, fixture.bot
            if mode == "cover":
                bot.tick()
                ex.converged()
            ex.instructions = ([{}] if mode == "hedge" else []) + [
                {"q": str(n), "status": "Cancelled"}]
            try:
                bot.tick()
            except b.Wait:
                self.assertEqual(bot.state["position"]["phase"], "SETTLE")
                ex.now += 7000
                fixture.restart()
                bot = fixture.bot
                bot.tick()
            if bot.state["position"] is not None and bot.state["position"]["phase"] == "OPEN":
                self.assertEqual((ex.coins, ex.short), (n, n))
                ex.converged()
                try:
                    bot.tick()
                except b.Wait:
                    self.assertEqual(bot.state["position"]["phase"], "SETTLE")
                    ex.now += 7000
                    fixture.restart()
                    bot = fixture.bot
                    bot.tick()
            self.assertIsNone(bot.state["position"])
            self.assertEqual(ex.short, 0)
            self.assertEqual(ex.coins, 0)
            covers = [o for o in ex.posted if o["category"] == "linear" and o["side"] == "Buy"]
            self.assertTrue(all(o.get("reduceOnly") is True for o in covers))
            total = sum(D(o["qty"]) for o in ex.posted
                        if o["category"] == "spot" and o["side"] == "Sell")
            self.assertEqual(total, 30)
            self.assertEqual(len(set(o["orderLinkId"] for o in ex.posted)), len(ex.posted))
        finally:
            fixture.doCleanups()


if __name__ == "__main__":
    unittest.main()
