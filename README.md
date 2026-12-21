# Short Screen — Reverse Minervini / Weinstein / O'Neil

Daily short-selling screener over the Russell 3000, the mirror image of the
[MM-SW-Screener](https://xxxtopher.github.io/MM-SW-Screener/) long screen.
Same layout: header + funnel strip + ranked card grid with mini candlestick
charts (20DMA grey, 50DMA amber dashed).

## Method

Three schools combined, scored 0–100:

| Block | Weight | What it checks |
|---|---|---|
| Reverse Minervini trend template | 20 | Price < 50 < 150 < 200DMA, 200DMA falling, ≥30% below the 52-week high, RS percentile ≤ 30 |
| Weinstein Stage 4 | 15 | Below a falling 30-week (≈150-day) MA, lower highs/lows, failed retest of the declining 20DMA (LPSY-style) or fresh breakdown |
| O'Neil former leader | 15 | Prior advance ≥40% into the peak, late-stage failed base / head & shoulders / climax top, distribution volume |
| Relative weakness | 25 | 2w/1m/3m underperformance vs SPY (capped), RS percentile |
| Entry quality | 25 | Distance from declining 20DMA, stop distance, room to the 52-week low — **extended names are penalised, not chased** |

Funnel gates before scoring: price > $5, average dollar volume > $10M,
50 < 150 < 200DMA with price below all three, 200DMA falling, ≥25% below the
52-week high, underperforming SPY on 2w/1m/3m, RS percentile ≤ 40, and at
least one named setup. Pending-acquisition targets are excluded (Kresmion +
AlphaRank merger-arb boards) — deal-pinned stocks are merger arbitrage, not
short setups.

## Stage 3 topping watch (pre-Stage 4)

Stage 4 breakdowns can be late — the first leg down is often already gone.
The **Stage 3 topping** tab screens former Stage 2 leaders that are topping
and may enter Stage 4: prior advance ≥40%, 52-week high 3–39 weeks ago,
8–30% below the high, within −10%/+8% of a flattening 150DMA (30-week) that
was rising 3 months ago, below the 50DMA, lower high, underperforming SPY
on 1m/3m, RS percentile ≤ 60, within 12% above topping-range support, same
liquidity/deal exclusions, and not already through the Stage 4 gates.
Topping score /100: topping structure 30 · RS deterioration 25 ·
distribution 20 · trigger proximity/entry 25. Top 40 shown with the
breakdown trigger (support) and invalidation stop above the lower high.
Watchlist, not shorts yet — the trade triggers on the support break.

The header regime line follows O'Neil's rule that shorts belong in a bear /
correction tape: `SHORTS FAVOURED` / `SELECTIVE` / `AVOID — uptrend tape`.

## Data

- **Universe:** Russell 3000 via iShares IWV holdings (BlackRock product-data
  endpoint). IWV uses representative sampling (~2,570 equity lines, not all
  ~3,000 index members); the page labels the holdings as-of date. If the
  fetch fails, the last good snapshot in `data/universe.json` is used.
- **Bars:** Yahoo Finance daily, 2 years, adjusted closes for calculations.
- **Output:** `data/results.json`, refreshed by GitHub Actions at 23:30 UTC
  Mon–Fri (after the US close) and on manual dispatch.

## Run locally

```bash
python3 scripts/screen.py          # stdlib only, no pip install
python3 -m http.server 8000        # then open http://localhost:8000
```

`SCREEN_WORKERS=16 python3 scripts/screen.py` raises fetch concurrency
(default 12; a full Russell 3000 pass is ~2,570 Yahoo requests).

## Deploy on GitHub Pages

1. Create a new public repo (suggested name: `MM-SW-Short-Screener`), empty —
   no README/.gitignore/license.
2. Upload **all** files in this folder, including the hidden
   `.github/workflows/daily.yml` (terminal push is the reliable way:
   `git init && git add -A && git commit -m "Short screener" &&
   git branch -M main && git remote add origin <repo-url> && git push -u origin main`).
3. Repo **Settings → Pages** → Source: *Deploy from a branch*, branch `main`,
   folder `/ (root)`. The site appears at
   `https://<user>.github.io/MM-SW-Short-Screener/`.
4. Repo **Actions** tab → *Daily short screen* → **Run workflow** once to
   verify; if the commit step fails on permissions, set
   **Settings → Actions → General → Workflow permissions** to
   *Read and write permissions* and re-run.

## Caveats

- Short selling carries theoretically unlimited loss, borrow cost/fees and
  squeeze risk. Check borrow availability, short interest and the earnings
  calendar before acting — none of those are in this screen.
- Head-and-shoulders detection is a structural proxy (lower high + neckline
  break), not a pattern-recognition guarantee.
- Not financial advice.
