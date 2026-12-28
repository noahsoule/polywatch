# Polywatch

Flags unusual long-shot bets on Polymarket's news-sensitive markets (fresh wallets, little trading
history, size, low prices, accumulation) using only Polymarket's public read-only APIs.
A flag is a pattern worth a closer look, not proof of wrongdoing.

- `polywatch.py run` — scheduled job: scan the last 72h (open markets plus any closed since the previous run), merge into `history.json`, record resolutions, build `site/data.js`
- `polywatch.py case <wallet> --condition 0x…` — forensic profile of one wallet
- `polywatch.py scan|watch` — ad-hoc scans
- `backtest.py` — replay publicly reported cases through the current rules and write `backtest.json`; run by hand after changing the rules
- `test_polywatch.py` — offline tests: `python3 -m unittest test_polywatch`
- `site/` — static dashboard (`index.html` + generated `data.js`), deployed to GitHub Pages

Runs 4×/day (00:17, 06:17, 12:17, 18:17 UTC) via `.github/workflows/daily.yml`. Python 3.9+, standard library only.

Each flag also records how the price moved afterwards (1h, 24h, 7 days, peak). Polymarket drops 10-minute
prices after roughly two months, so recorded values are kept in `history.json`.

Profit counts shares sold before the market settled at their sale price and the rest at the payout.
Hedges on the opposite outcome are not counted.
