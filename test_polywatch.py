import types, unittest
from unittest import mock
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
