import types, unittest
from unittest import mock
import backtest
import polywatch as p

CFG = types.SimpleNamespace(min_usd=1000, max_price=0.25, min_fill=50, max_pages=10, threshold=6, workers=1)


def fill(ts, usd, price=0.1, outcome="Yes"):
    return {"timestamp": ts, "size": usd / price, "price": price, "outcome": outcome,
            "proxy_wallet": "w", "transaction_hash": f"0x{ts}"}


def flag(**kw):
    return {**{"outcome": "Yes", "usd": 3000, "shares": 30000, "avg_price": 0.1, "fills": 1, "first_trade": 100,
               "last_trade": 100, "age_h": 1, "prior_markets": 0, "score": 8, "why": [], "question": "q",
               "wallet": "w", "condition": "c", "resolution": None}, **kw}


class Filters(unittest.TestCase):
    def test_kept(self):
        for t in ["Trump vs. Powell ruling", "Will a Bitcoin reserve executive order be signed?"]:
            self.assertTrue(p.is_sensitive(t, set()), t)

    def test_dropped(self):
        for t, tags in [("Will Bitcoin hit $100k?", {"economy"}), ("Will ETH launch above 5000?", set()),
                        ("Lakers vs. Celtics", {"world"}), ("UFC: strike leader", {"sports"}),
                        ("Bitcoin Up or Down", set())]:
            self.assertFalse(p.is_sensitive(t, tags), t)


class ClosedMarkets(unittest.TestCase):
    def test_pages_and_stops_at_cutoff(self):
        mk = lambda c, t, q="CEO fired?": {"conditionId": c, "closedTime": t, "question": q, "slug": c,
                                           "volumeNum": 1, "tags": [], "events": [{"title": "", "slug": "e"}]}
        pages = [{"markets": [mk("a", "2026-12-11 10:00:00.5+00")], "next_cursor": "n"},
                 {"markets": [mk("b", "2026-12-11 09:00:00+00"), mk("old", "2026-12-01 00:00:00+00")],
                  "next_cursor": "m"}]
        with mock.patch.object(p, "get", side_effect=pages) as g:
            out = p.closed_markets(p.parse_time("2026-12-10 00:00:00"), 3600, 1)
        self.assertEqual([m["condition"] for m in out], ["a", "b"])
        self.assertEqual(out[0]["until"] - out[0]["since"], 3600)
        self.assertEqual(g.call_args_list[1][0][1]["after_cursor"], "n")


class Positions(unittest.TestCase):
    def test_buys_across_runs_add_up(self):
        h = flag()
        self.assertTrue(p.apply_fills(h, [fill(100, 3000), fill(900, 2500)], CFG, 1))
        self.assertAlmostEqual(h["usd"], 5500)
        self.assertEqual((h["fills"], h["last_trade"], h["score"]), (2, 900, 9))
        self.assertFalse(p.apply_fills(h, [fill(100, 3000), fill(900, 2500)], CFG, 2))

    def test_ignores_other_outcome_earlier_and_expensive_buys(self):
        h = flag()
        self.assertFalse(p.apply_fills(h, [fill(100, 3000), fill(50, 999), fill(200, 999, 0.9),
                                           fill(200, 999, 0.1, "No")], CFG, 1))

    def test_small_pieces_flagged_together(self):
        with mock.patch.object(p, "paged", return_value=iter([fill(300, 400), fill(200, 400), fill(100, 400)])), \
             mock.patch.object(p, "wallet_profile", return_value={"age_h": 1, "markets": 0}):
            hits = p.scan_market({"condition": "c", "question": "q"}, 0, 999, CFG)
        self.assertAlmostEqual(hits[0]["usd"], 1200)


class Profits(unittest.TestCase):
    H = dict(first_trade=100, shares=30000, usd=3000)

    def sell(self, ts, size, price, outcome="Yes"):
        return {"timestamp": ts, "size": size, "price": price, "outcome": outcome, "side": "SELL"}

    def result(self, won, *trades):
        h = flag(resolution={"won": won}, **self.H)
        h["exit"] = p.exits(h, trades, CFG)
        p.settle(h)
        return h["resolution"]["pnl"], h["resolution"]["pnl_if_held"]

    def test_held_to_the_end(self):
        self.assertEqual(self.result(True, fill(100, 3000)), (27000, 27000))
        self.assertEqual(self.result(False, fill(100, 3000)), (-3000, -3000))

    def test_sold_early(self):
        self.assertEqual(self.result(True, fill(100, 3000), self.sell(200, 30000, .15)), (1500, 27000))
        self.assertEqual(self.result(False, fill(100, 3000), self.sell(200, 15000, .2)), (0, -3000))

    def test_sales_only_touch_shares_held_at_the_time(self):
        early = {**fill(10, 3000), "side": "BUY"}  # bought and sold before the flagged buy
        self.assertEqual(self.result(True, early, self.sell(20, 30000, .5), fill(100, 3000)), (27000, 27000))

    def test_sale_is_split_with_other_shares(self):
        pricey = fill(110, 15000, price=.5)  # 30,000 more shares above the price limit
        x = p.exits(flag(**self.H), [fill(100, 3000), pricey, self.sell(200, 30000, .6)], CFG)
        self.assertEqual(x, {"sold": .5, "price": .6})

    def test_other_outcome_and_overselling(self):
        self.assertEqual(self.result(False, fill(100, 3000), self.sell(200, 9000, .9, "No")), (-3000, -3000))
        self.assertEqual(self.result(False, fill(100, 3000), self.sell(200, 90000, .1)), (0, -3000))


class PriceTracking(unittest.TestCase):
    PTS = [(0, .05), (3600, .06), (90000, .08), (100000, .5), (200000, 1.0)]

    def test_moves_are_timed_from_the_last_buy_and_settlement_carries_forward(self):
        h = flag(first_trade=90000, last_trade=96000, resolution={"won": True})
        tr = p.track_prices(h, self.PTS, 10 ** 7)
        self.assertEqual((tr["before_24h"], tr["h1"], tr["h24"], tr["d7"]), (.06, .08, .5, 1.0))
        self.assertEqual((tr["peak"], tr["peak_at"], tr["settled"]), (1.0, 200000, True))

    def test_open_market_horizons_stay_empty_until_reached(self):
        tr = p.track_prices(flag(first_trade=90000, last_trade=96000), self.PTS, 200000)
        self.assertEqual((tr["h24"], tr["d7"], tr["settled"]), (.5, None, False))

    def test_history_is_read_in_chunks_and_latest_price_is_not_settlement(self):
        rows = lambda t: iter([{"timestamp": t, "price": .1, "resolution_seconds": 0}])
        with mock.patch.object(p, "paged", side_effect=[rows(1), rows(2), rows(3)]) as g:
            self.assertEqual(len(p.price_history("t", 0, 40 * 86400)), 3)
        for c in g.call_args_list:
            self.assertLessEqual(c[0][1]["end"] - c[0][1]["start"], 15 * 86400)

    def test_recorded_values_survive_expired_history(self):
        old = {"before_24h": .1, "before_1h": .1, "h1": .2, "h24": .3, "d7": None, "peak": .4, "peak_at": 5, "last_trade": 100}
        blank = {"before_24h": None, "before_1h": None, "h1": None, "h24": None, "d7": .9, "peak": .2, "peak_at": 9}
        new = p.keep_recorded(old, dict(blank), flag(last_trade=100))
        self.assertEqual((new["before_24h"], new["h24"], new["d7"], new["peak"]), (.1, .3, .9, .4))
        self.assertIsNone(p.keep_recorded(old, dict(blank), flag(last_trade=200))["h24"])  # bought again: stale

    def test_summary_counts_events_not_flags(self):
        hs = {i: flag(event="e", avg_price=.1, track={"h1": .2, "h24": None, "d7": None}) for i in range(5)}
        m = p.move_summary(hs, draws=50)
        self.assertEqual((m["h1"]["n"], m["h1"]["events"], m["h1"]["mean"], m["h24"]), (5, 1, .1, None))


class Backtest(unittest.TestCase):
    FRESH = staticmethod(lambda t: {"age_h": 1, "markets": 0})

    def test_first_flag_uses_only_fills_so_far(self):
        first, best = backtest.replay([fill(100, 600), fill(200, 600), fill(300, 9000)], self.FRESH, CFG)
        self.assertEqual((first["at"], first["usd"], best["at"]), (200, 1200, 300))

    def test_old_fills_drop_out_of_the_window(self):
        first, _ = backtest.replay([fill(0, 600), fill(73 * 3600, 600)], self.FRESH, CFG)
        self.assertIsNone(first)

    def test_spike_that_fades_is_not_a_crossing(self):
        self.assertEqual(backtest.crossing([(0, .1), (600, .9), (1200, .1), (9000, .8)], 0), 9000)


class Profile(unittest.TestCase):
    def test_current_market_not_counted(self):
        rows = [{"type": "TRADE", "condition_id": c} for c in ("c", "x", "x")]
        with mock.patch.object(p, "get", return_value={"data": [{"timestamp": 0}]}), \
             mock.patch.object(p, "paged", return_value=iter(rows)):
            self.assertEqual(p.wallet_profile("w", 7200, "c")["markets"], 1)


class Notify(unittest.TestCase):
    def test_title_is_a_plain_argument(self):
        with mock.patch.object(p.sys, "platform", "darwin"), mock.patch.object(p.subprocess, "run") as r:
            p.notify({"score": 9, "usd": 1234, "outcome": "Yes", "avg_price": .1,
                      "market": {"question": "$(touch /tmp/x) `id`"}})
        argv = r.call_args[0][0]
        self.assertIsInstance(argv, list)
        self.assertIn("$(touch /tmp/x) `id`", argv[-1])
        self.assertNotIn("shell", r.call_args[1])


if __name__ == "__main__":
    unittest.main()
