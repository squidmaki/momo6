# MOMO6 — Public Momentum Scanner

**Not financial advice (NFA).** This is a paper / educational scanner, not investment advice.

MOMO6 = MOMO (momentum) + 6 (top 6 stocks).

Every month-end, it looks at the S&P 500 and picks the strongest stock in each sector, then buys the top 6 overall — and holds each one for a full year, no matter what. No selling on a dip, no panic-selling, no taking profit early.

## The formula

Buy, monthly at month-end, only if:
- SPY is above its 200-day average — if not, buy nothing, stay in cash
- Stock price is above its 50-day AND 200-day average, and 50-day is above 200-day
- Strong 12-1 momentum (12 months, skipping the last month)
- At least 90% of its 52-week high, with a volume spike (info-only in the scanner)

Pick: top 1 momentum name per sector, then top 6 of those by momentum. Max 1 per sector, max 6 holdings, equal weight.

Hold: 365 days, no exits. No stop-loss, no selling below the 50-day, no dropping it at rebalance. After day 365, normal exits resume.

Do NOT do (all tested, all hurt vs the base): no profit-taking at +100% / +200%, no trailing stop, no daily dip-buying, no fundamentals hard filter, no day trading.

## How to use this scanner

Open `index.html` (GitHub Pages) and tap **Run scan** yourself, any day.
- **Month-end mode** is the official, backtested signal.
- **Daily mode** is a curiosity check only — it is not the backtested signal, and the page says so. Holders should treat daily scans as look-only.

The scanner shows each criterion as YES / NO, with the actual numbers, and the six buys with 365-day hold-until dates, plus a timeline of what was a buy each month and when.

Nothing is saved or tracked. Each visitor runs it alone.

## Daily refresh

Latest scan: 2026-12-11 — DO NOTHING (SPY $705.29 vs 200-day $733.24).

This page is a snapshot that is refreshed every trading day by GitHub Actions
(`.github/workflows/refresh-scan.yml`, Mon–Fri 22:00 UTC / 17:00 ET, after the
US market close). The workflow runs `scripts/refresh_scan.py`, which fetches
fresh S&P 500 prices from the Yahoo v8 chart API (Stooq fallback), recomputes
the scan with the exact MOMO6 criteria above, and commits the updated
`index.html` + `data/scan_data.json` back to `main` — GitHub Pages then
redeploys automatically. If prices can't be fetched, or fewer than 450 of the
~500 tickers come back, the workflow fails without changing anything, so a bad
data day leaves the previous scan live instead of publishing broken data.
The scan history in the page goes back to Jan 2023 (month-ends) plus daily
scans from Nov 2026.

## Paper record

The author's private paper-trade log (hypothetical $500, $0 real money) is tracked separately, monthly, vs SPY, pre-tax and after-tax. Latest: Month 0, Dec 10, 2026 — DO NOTHING, SPY $705.63 vs 200-day $733.14.

Confidence in the formula is low — about 3.5/10, roughly a 35–40% chance it beats SPY after tax over the next 5 years. Backtest only; no live record yet. Do not fund real money on the basis of this scanner.
