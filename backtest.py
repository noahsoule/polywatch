#!/usr/bin/env python3
"""
Replay publicly reported suspicious-bet cases through polywatch's current rules.

For each wallet it walks the real fills in time order, using only what was known at each moment, and
records when the score first reached the threshold, how long before the market moved past 50%, and why
a case was missed. Also counts how many OTHER wallets the same rules flag in the same market.

Writes backtest.json (shown on the dashboard). Run by hand after changing the rules: python3 backtest.py

Reading the result: these cases became public BECAUSE the bets won, so this measures how often known
cases are caught, never how often a flag is right. The live track record measures that.
"""
import argparse, json, threading, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import polywatch as p

# Wallets were matched to the reports by published address, or by username plus share count and
# price, and their trades checked against the reported bet. "Reported" is what the source says; none of
# it is a finding by this project.
CASES = [
    {"id": "nvidia", "event": "Huang leaves and rejoins NVIDIA", "date": "2026-11", "tuned": True, "status": "reported as suspicious",
     "source": "https://deucalionn.vercel.app/polymarket-delit-initie-jensen-huang-nvidia/",
     "wallets": {"ljhggk": "0xdf8616e18da2ad636713f4bf4367794e810606bb"}},
    {"id": "maduro", "event": "Capture of Maduro", "date": "2026-01", "status": "convicted of wire fraud, acquitted on 4 other counts (Dec 2026)",
     "source": "https://abcnews.com/US/soldier-polymarket-bets-maduro-raid-convicted-wire-fraud/story?id=139022648",
     "wallets": {"Burdensome-Mix": "0x31a56e9e690c621ed21de08cb559e9524cdb8ed9"}},
    {"id": "google", "event": "Google Year in Search", "date": "2025-12", "status": "criminal charges",
     "source": "https://www.npr.org/2026/05/27/nx-s1-5836659/google-polymarket-insider-trading-doj-charges", "match": "google",
     "wallets": {"0xafEe (AlphaRaccoon)": "0xee50a31c3f5a7c77824b12a941a54388a2827ed6"}},
    {"id": "nobel", "event": "Nobel Peace Prize", "date": "2025-10", "status": "investigated by the Nobel Institute",
     "source": "https://www.casino.org/blog/prediction-markets-nobel-peace-prize/",
     "wallets": {"dirtycup": "0x234cc49e43dff8b3207bbd3a8a2579f339cb9867",
                 "6741": "0xa430506774f9efaf39903ee7e0db1351f66891ca"}},
    {"id": "iran-strike", "event": "US strikes on Iran", "date": "2026-02", "status": "flagged by Bubblemaps",
     "source": "https://www.theblock.co/post/391650/fresh-accounts-netted-1-million-on-polymarket-hours-before-us-airstrikes-on-iran-bubblemaps",
     "wallets": {"0x1caA…46a0": "0x1caa6a7ad0c6916aef7b67946de2e57ad24846a0",
                 "Planktonbets": "0x38745db27f7360a287f6ca3c9b6a6a9c76149801",
                 "Dicedicedice": "0xdde15ebd95330ce69136dc0ccd810d22382e02c5",
                 "Neodbs": "0x56efadc9defe5b7a21af751e0d026f2cf54136db",
                 "nothingeverhappens911": "0xa4eb52229991c074bc560f825bf2776d77acd010",
                 "Anon (0x3811…8f61)": "0x3811e09bb2fa30aff16d9be28c09ee9bba478f61"}},
    {"id": "iran-ceasefire", "event": "US-Iran ceasefire", "date": "2026-04", "status": "flagged by Lookonchain",
     "source": "https://defi-planet.com/2026/04/suspected-insider-bets-net-over-600k-on-polymarket-ceasefire-market/",
     "wallets": {"0x6855…655a": "0x68558d37cafd9e6612ab32863f55ccdd798f655a",
                 "0x8039…7421": "0x8039ad26298d7847799899808554474b7fa57421",
                 "0x7555…ecc5": "0x755519c3a4a69469f488197fbd39b12f70b3ecc5"}},
    {"id": "iran-2025", "event": "June 2025 strikes on Iran", "date": "2025-06", "status": "flagged by Bubblemaps",
     "source": "https://ambcrypto.com/bubblemaps-trace-polymarket-accounts-linked-to-iran-strike-bets/",
     "wallets": {"Skoobidoobnj": "0xfe6eee00d36717359578ddb4d6e091d56bc9074e"}},
    {"id": "magamyman", "event": "US strikes on Iran", "date": "2026-02", "status": "reported as suspicious",
     "source": "https://casinobeats.com/2026/03/02/polymarkets-iran-markets-trigger-insider-trading-accusations/",
     "wallets": {"Magamyman": "0x4dfd481c16d9995b809780fd8a9808e8689f6e4a"}},
]
LEFT_OUT = ["Axiom / ZachXBT (Feb 2026): reported wallets could not be matched to an address",
            "Israeli indictment, ricosuave666 (Jun 2025): the profile now holding that name has no trades",
            "Fourth and fifth US-Iran ceasefire wallets (Apr 2026): not enough detail to match"]
WINDOW = 72 * 3600
_prices, _lock = {}, threading.Lock()


def replay(fills, profile_at, cfg):
    """Score a wallet's position after every fill, over a rolling 72h window like the live scan.
    Returns (first moment at or above the threshold or None, best moment)."""
    fills = sorted((f for f in fills if float(f["price"]) <= cfg.max_price
                    and float(f["size"]) * float(f["price"]) >= cfg.min_fill), key=lambda f: f["timestamp"])
    first = best = None
    for i, f in enumerate(fills):
        win = [x for x in fills[:i + 1] if x["timestamp"] >= f["timestamp"] - WINDOW]
        usd = sum(float(x["size"]) * float(x["price"]) for x in win)
        if usd < cfg.min_usd:
            continue
        prof = profile_at(win[0]["timestamp"])
        sc, why = p.score({"usd": usd, "avg_price": usd / sum(float(x["size"]) for x in win), "fills": len(win)}, prof, cfg)
        snap = {"score": sc, "why": why, "at": f["timestamp"], "usd": round(usd), "age_h": round(prof["age_h"], 1),
                "markets": prof["markets"]}
        if best is None or sc > best["score"]:
            best = snap
        if first is None and sc >= cfg.threshold:
            first = snap
    return first, best


def trade_prices(condition, outcome, since, until):
    """Median trade price per 10 minutes. Built from trades because the price feed drops old detail."""
    b = defaultdict(list)
    for t in p.paged("/trades", {"condition": condition, "limit": 1000, "taker_only": "true", "filter_type": "CASH",
                                 "filter_amount": 100}, max_pages=150, stop=lambda r: r["timestamp"] < since):
        if t["timestamp"] <= until:
            px = float(t["price"])
            b[t["timestamp"] // 600 * 600].append(px if t.get("outcome") == outcome else 1 - px)
    return sorted((t + 600, sorted(v)[len(v) // 2]) for t, v in b.items())


def crossing(points, after, level=0.5):
    """First time the price goes above `level` and is still above it an hour later."""
    for t, px in points:
        if t >= after and px > level and (p.price_at(points, t + 3600) or 0) > level:
            return t
    return None


def miss_reason(fills, best, cfg):
    if best:
        return f"best score {best['score']}: " + "; ".join(best["why"])
    usd = sum(float(f["size"]) * float(f["price"]) for f in fills)
    cheap = sum(float(f["size"]) * float(f["price"]) for f in fills if float(f["price"]) <= cfg.max_price)
    if cheap < cfg.min_usd <= usd:
        avg = usd / sum(float(f["size"]) for f in fills)
        return f"paid {avg:.2f} on average, above the {cfg.max_price:.2f} price limit"
    return f"bet under ${cfg.min_usd:,.0f}"


def wallet_result(name, wallet, case, cfg):
    acts = [a for a in p.paged("/activity", {"user": wallet, "start": 1, "limit": 1000}, max_pages=40)]
    by, cash = defaultdict(list), defaultdict(float)
    for a in acts:
        c = a.get("condition_id")
        if a["type"] == "TRADE" and a.get("side") == "BUY":
            by[(c, a.get("outcome"))].append(a)
            cash[c] -= a["usdc_size"]
        elif a["type"] in ("TRADE", "REDEEM") and c:
            cash[c] += a["usdc_size"]
    def market(c):
        for closed in ("true", None):
            r = p.get(p.GAMMA + "/markets", {"condition_ids": c, "closed": closed, "include_tag": "true"})
            if r:
                return r[0]
    # candidate bets: winning sides this wallet actually profited on, biggest profit first
    bets = []
    for (c, outcome), fills in by.items():
        if cash[c] < 1000:
            continue
        m = market(c)
        if not m or (case.get("match") and case["match"] not in m["question"].lower()):
            continue
        outs, px = json.loads(m["outcomes"]), [float(x) for x in json.loads(m["outcomePrices"])]
        if outcome not in outs or px[outs.index(outcome)] < 0.99:
            continue
        closed = p.parse_time(m.get("closedTime")) or 0
        if abs(closed - p.parse_time(case["date"] + "-15 00:00:00")) > 31 * 86400:  # around the case's month
            continue
        first, best = replay(fills, lambda t, c=c: p.wallet_profile(wallet, t, c), cfg)
        start = min(f["timestamp"] for f in fills)
        moved = None
        if best:
            key = (c, outcome)
            with _lock:
                if key not in _prices or _prices[key][0] > start:
                    _prices[key] = (start, trade_prices(c, outcome, start, closed))
            moved = crossing(_prices[key][1], (first or best)["at"]) or closed
        tags = {(t.get("slug") or "").lower() for t in m.get("tags") or []}
        text = f"{((m.get('events') or [{}])[0]).get('title', '')} {m['question']}"
        bets.append({"question": m["question"], "slug": m.get("slug"), "condition": c, "outcome": outcome,
                     "profit": round(cash[c]), "stake": round(sum(f["usdc_size"] for f in fills)),
                     "avg_price": round(sum(f["usdc_size"] for f in fills) / sum(f["size"] for f in fills), 3),
                     "in_scope": p.is_sensitive(text, tags) and float(m.get("volumeNum") or 0) >= cfg.min_volume,
                     "first": first, "best": best, "moved_at": moved,
                     "lead_h": round((moved - first["at"]) / 3600, 1) if first and moved else None,
                     "miss": None if first else miss_reason(fills, best, cfg)})
    bets.sort(key=lambda b: -b["profit"])
    caught = sorted((b for b in bets if b["first"] and b["in_scope"]), key=lambda b: b["first"]["at"])
    # a missed wallet is shown by the bet that came closest
    main = caught[0] if caught else max(bets, key=lambda b: ((b["best"] or {}).get("score", 0), b["profit"]), default=None)
    return {"name": name, "wallet": wallet, "caught": bool(caught), "winning_bets": len(bets),
            "flagged_bets": len(caught), "bet": main}


def crowd(bet, wallets, cfg):
    """Wallets other than the reported ones the same rules flag in this market, over the 72h before it moved."""
    until = bet["moved_at"]
    hits = p.scan_market({"condition": bet["condition"], "question": bet["question"]}, until - WINDOW, until, cfg)
    return len({h["wallet"] for h in hits} - wallets)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", help="run one case id and print it without saving")
    args = ap.parse_args()
    cfg = argparse.Namespace(min_usd=1000, min_fill=50, max_price=0.25, min_volume=10000, threshold=6, max_pages=60, workers=6, profile_workers=12)
    out, everyone = [], {w for c in CASES for w in c["wallets"].values()}
    for case in CASES:
        if args.only and case["id"] != args.only:
            continue
        with ThreadPoolExecutor(3) as pool:
            ws = list(pool.map(lambda kv: wallet_result(*kv, case, cfg), case["wallets"].items()))
        counts = {}
        for w in ws:
            b = w["bet"]
            if b and b["condition"] not in counts and b["moved_at"]:
                counts[b["condition"]] = crowd(b, everyone, cfg)
            w["others_flagged"] = counts.get(b["condition"]) if b else None
            print(f"{case['id']:<15}{w['name']:<24}{'CAUGHT' if w['caught'] else 'missed':<8}"
                  f"{w['flagged_bets']}/{w['winning_bets']} bets  " + (f"{b['question'][:48]} profit ${b['profit']:,} @ {b['avg_price']} scope={b['in_scope']} "
                  f"score={(b['first'] or b['best'] or {}).get('score')} lead={b['lead_h']}h others={w['others_flagged']} {b['miss'] or ''}" if b else "no matching bets"), flush=True)
        out.append({**{k: case.get(k) for k in ("id", "event", "date", "status", "source", "tuned")}, "wallets": ws})
    if not args.only:
        p.save(p.BACKTEST, {"ran_at": int(time.time()), "threshold": cfg.threshold, "cases": out, "left_out": LEFT_OUT})


if __name__ == "__main__":
    main()
