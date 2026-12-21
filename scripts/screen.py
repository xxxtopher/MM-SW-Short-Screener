#!/usr/bin/env python3
"""
Short Screen — reverse Minervini / Weinstein Stage 4 / O'Neil former-leader
screener over the Russell 3000 (via iShares IWV holdings).

Stdlib only, so the GitHub Actions job needs no pip install.

Pipeline
--------
1. Universe: IWV holdings CSV from BlackRock's product-data endpoint
   (representative sampling, ~2,570 equity lines — labelled as such).
   Falls back to data/universe.json (last good snapshot) if the fetch fails.
2. Daily bars (2y) from Yahoo Finance chart API, bounded concurrency.
3. Pending-acquisition targets excluded (Kresmion + AlphaRank merger-arb
   boards, same sources as the long dashboard) — a deal-pinned stock is
   merger arbitrage, not a short setup.
4. Funnel gates -> setup detection -> 0-100 short score -> data/results.json

Score (100)
-----------
Reverse Minervini trend template   20
Weinstein Stage 4 structure        15
O'Neil former leader / failed base 15
Relative weakness vs SPY           25
Entry quality (anti-extension)     25
(Weights rebalanced 2026-12-20 at user request: weakness + entry first.)
"""

import csv
import io
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")

HOLDINGS_URL = (
    "https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data"
    "/api/v1/get-fund-document?appType=PRODUCT_PAGE&appSubType=ISHARES"
    "&targetSite=us-ishares&locale=en_US&portfolioId=239714"
    "&userType=individual&component=holdings"
)
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}

MIN_PRICE = 5.0
MIN_AVG_DOLLAR_VOL = 10_000_000      # same liquidity floor as the long screener
TOP_N = 80
WORKERS = int(os.environ.get("SCREEN_WORKERS", "12"))


# --------------------------------------------------------------------------- #
# Fetch helpers
# --------------------------------------------------------------------------- #
def http_get(url, timeout=30, headers=None):
    req = urllib.request.Request(url, headers={**UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def fetch_universe():
    """Return (constituents, holdings_as_of, source_label)."""
    try:
        text = http_get(HOLDINGS_URL, headers={"Accept": "text/csv,*/*"})
        lines = text.splitlines()
        as_of = ""
        for line in lines[:12]:
            m = re.search(r'Fund Holdings as of,"([^"]+)"', line)
            if m:
                as_of = m.group(1).strip()
        hi = next(i for i, l in enumerate(lines) if l.startswith("Ticker,Name,Sector"))
        rows = list(csv.DictReader(io.StringIO("\n".join(lines[hi:]))))
        seen, out = set(), []
        for r in rows:
            if (r.get("Asset Class") or "").strip() != "Equity":
                continue
            sym = (r.get("Ticker") or "").strip().replace(" ", "-")
            if not re.fullmatch(r"[A-Z]{1,6}(-[A-Z])?", sym) or sym in seen:
                continue
            seen.add(sym)
            out.append({
                "symbol": sym,
                "name": (r.get("Name") or sym).strip().title(),
                "sector": (r.get("Sector") or "").strip(),
            })
        if len(out) < 2000:
            raise ValueError(f"only {len(out)} equity lines parsed")
        # Refresh the committed snapshot so a future outage still screens.
        os.makedirs(DATA, exist_ok=True)
        with open(os.path.join(DATA, "universe.json"), "w") as f:
            json.dump({"asOf": as_of, "constituents": out}, f)
        return out, as_of, "IWV holdings (BlackRock)"
    except Exception as e:  # noqa: BLE001 - fall back to snapshot, loudly
        print(f"WARNING: IWV holdings fetch failed ({e}); using snapshot", file=sys.stderr)
        with open(os.path.join(DATA, "universe.json")) as f:
            snap = json.load(f)
        return snap["constituents"], snap.get("asOf", ""), "IWV holdings snapshot"


def fetch_pending_deal_targets():
    """Union of Kresmion + AlphaRank signed-deal target tickers."""
    targets = set()
    try:
        html = http_get("https://kresmion.com/tools/merger-arb").replace('\\"', '"')
        # Board embeds completed/withdrawn deals too — keep pending only.
        found = set()
        for chunk in html.split('{"deal_id":')[1:]:
            obj = chunk[:4000]
            t = re.search(r'"target_ticker":"([A-Z.\-]{1,7})"', obj)
            if t and '"status":"pending"' in obj:
                found.add(t.group(1))
        if len(found) >= 25:
            targets |= {t.replace(".", "-") for t in found}
    except Exception as e:  # noqa: BLE001
        print(f"WARNING: Kresmion board unavailable ({e})", file=sys.stderr)
    try:
        html = http_get("https://alpharank.com/spac_001/020101_screener.php")
        found = set()
        for row in re.findall(r"<tr[^>]*>([\s\S]*?)</tr>", html, re.I):
            cells = re.findall(r"<td[^>]*>([\s\S]*?)</td>", row, re.I)
            if len(cells) >= 10:
                t = re.sub(r"<[^>]+>", "", cells[0]).strip().upper()
                if re.fullmatch(r"[A-Z]{1,6}([.\-][A-Z])?", t):
                    found.add(t.replace(".", "-"))
        if len(found) >= 25:
            targets |= found
    except Exception as e:  # noqa: BLE001
        print(f"WARNING: AlphaRank board unavailable ({e})", file=sys.stderr)
    return targets


def fetch_bars(symbol, retries=2):
    url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
           "?range=2y&interval=1d&events=div,splits")
    last = None
    for attempt in range(retries + 1):
        try:
            d = json.loads(http_get(url, timeout=25))
            res = d["chart"]["result"][0]
            q = res["indicators"]["quote"][0]
            adj = res["indicators"].get("adjclose", [{}])[0].get("adjclose")
            bars = []
            for i, ts in enumerate(res["timestamp"]):
                c = q["close"][i]
                if c is None:
                    continue
                bars.append({
                    "t": ts,
                    "o": q["open"][i] or c, "h": q["high"][i] or c,
                    "l": q["low"][i] or c, "c": c,
                    "ac": (adj[i] if adj and adj[i] else c),
                    "v": q["volume"][i] or 0,
                })
            return bars
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.6 * (attempt + 1))
    raise RuntimeError(f"{symbol}: {last}")


# --------------------------------------------------------------------------- #
# Math helpers (on adjusted closes unless noted)
# --------------------------------------------------------------------------- #
def sma(vals, n, end=None):
    end = len(vals) if end is None else end
    if end < n:
        return None
    return sum(vals[end - n:end]) / n


def ret(vals, n):
    if len(vals) <= n or vals[-1 - n] == 0:
        return None
    return vals[-1] / vals[-1 - n] - 1


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def atr(bars, n=14):
    if len(bars) < n + 1:
        return None
    trs = []
    for i in range(len(bars) - n, len(bars)):
        b, p = bars[i], bars[i - 1]
        trs.append(max(b["h"] - b["l"], abs(b["h"] - p["c"]), abs(b["l"] - p["c"])))
    return sum(trs) / n


# --------------------------------------------------------------------------- #
# Per-stock analysis
# --------------------------------------------------------------------------- #
def analyse(sym, bars, spy_ac):
    if len(bars) < 260:
        return None
    ac = [b["ac"] for b in bars]
    price = bars[-1]["c"]
    s20, s30 = sma(ac, 20), sma(ac, 30)
    s50, s150, s200 = sma(ac, 50), sma(ac, 150), sma(ac, 200)
    s200_1m = sma(ac, 200, len(ac) - 21)
    s200_3m = sma(ac, 200, len(ac) - 63)
    s150_1m = sma(ac, 150, len(ac) - 21)
    s150_3m = sma(ac, 150, len(ac) - 63)
    s50_1m = sma(ac, 50, len(ac) - 21)
    s20_prev = sma(ac, 20, len(ac) - 5)
    year = bars[-252:]
    hi52 = max(b["h"] for b in year)
    lo52 = min(b["l"] for b in year)
    range_pos = (price - lo52) / (hi52 - lo52) if hi52 > lo52 else 0.5
    below_hi = 1 - price / hi52
    above_lo = price / lo52 - 1

    vols = [b["v"] for b in bars]
    avg_vol_3m = sum(vols[-63:]) / 63
    avg_dollar_vol = sum(b["c"] * b["v"] for b in bars[-63:]) / 63

    windows = {"2w": 10, "1m": 21, "3m": 63, "6m": 126, "12m": 252}
    rets = {k: ret(ac, n) for k, n in windows.items()}
    spy_rets = {k: ret(spy_ac, n) for k, n in windows.items()}
    excess = {k: (rets[k] - spy_rets[k]) if rets[k] is not None and spy_rets[k] is not None else None
              for k in windows}
    # IBD-style RS raw score (percentile-ranked across the universe later)
    rs_raw = (0.4 * (rets["3m"] or 0) + 0.2 * (rets["6m"] or 0)
              + 0.2 * (ret(ac, 189) or 0) + 0.2 * (rets["12m"] or 0))

    # ---- Reverse Minervini trend template (8 checks, inverted) ----
    checks = [
        price < s150 and price < s200,          # 1 below 150/200
        s150 < s200,                             # 2 150 below 200
        s200 < s200_1m,                          # 3 200 falling >= 1 month
        s50 < s150 and s50 < s200,               # 4 50 below 150/200
        price < s50,                             # 5 below 50
        below_hi >= 0.30,                        # 6 >=30% below 52w high
        above_lo <= 0.40,                        # 7 within 40% above 52w low*
        None,                                    # 8 RS percentile <= 30 (later)
    ]
    # *Mechanical mirror of "within 25% of the high" would select washed-out
    # names at the lows; 40% keeps Stage 4 structure without demanding the
    # stock already sit on its low. Extension is handled in entry quality.

    # ---- Former-leader / O'Neil structure ----
    hi_idx = max(range(len(year)), key=lambda i: year[i]["h"])
    peak_price = year[hi_idx]["h"]
    peak_age = len(year) - 1 - hi_idx                    # sessions since 52w high
    pre_peak = bars[:len(bars) - 252 + hi_idx + 1]
    prior_low = min(b["l"] for b in pre_peak[-252:]) if pre_peak else lo52
    prior_advance = peak_price / prior_low - 1 if prior_low else 0
    # Climax: 15-session run into the peak
    climax_run = None
    peak_abs = len(bars) - 252 + hi_idx
    if peak_abs >= 15:
        climax_run = ac[peak_abs] / ac[peak_abs - 15] - 1
    # Late-stage failed base: recent peak after a big advance, now broken down
    lsfb = (peak_age <= 126 and prior_advance >= 0.50
            and below_hi >= 0.15 and price < s50)
    climax = bool(climax_run is not None and climax_run >= 0.25
                  and peak_age <= 126 and below_hi >= 0.15)
    # Head-and-shoulders proxy: lower high after peak, neckline broken
    hs = False
    neckline = None
    if 20 <= peak_age <= 200:
        after = bars[peak_abs + 1:]
        # First trough >=10% below the peak that is followed by a >=5% rally
        # to a lower high; neckline = that trough, now broken.
        run_min, run_min_i = None, None
        for i, b in enumerate(after):
            if run_min is None or b["l"] < run_min:
                run_min, run_min_i = b["l"], i
            if run_min < peak_price * 0.85 and i > run_min_i + 5:
                rally_hi = max(x["h"] for x in after[run_min_i + 1:i + 1])
                if rally_hi >= run_min * 1.08:
                    neckline = run_min
                    hs = (0.85 * peak_price <= rally_hi < 0.97 * peak_price
                      and neckline * 0.85 <= price < neckline)
                    break
    # Distribution volume: down-day vs up-day volume, last 25 sessions
    dn = [bars[i]["v"] for i in range(len(bars) - 25, len(bars)) if ac[i] < ac[i - 1]]
    up = [bars[i]["v"] for i in range(len(bars) - 25, len(bars)) if ac[i] > ac[i - 1]]
    dist_ratio = (statistics.mean(dn) / statistics.mean(up)) if dn and up else 1.0

    # ---- Weinstein Stage 4 / entry structure ----
    prior_50_low = min(b["l"] for b in bars[-65:-15]) if len(bars) >= 65 else lo52
    fresh_breakdown = price < prior_50_low and min(b["c"] for b in bars[-15:]) < prior_50_low \
        and bars[-16]["c"] >= prior_50_low * 0.99
    dist_20 = price / s20 - 1
    dist_50 = price / s50 - 1
    # Failed retest / LPSY: rallied into declining 20DMA in last 10 sessions,
    # now back below it and turning down
    recent_hi = max(b["h"] for b in bars[-10:])
    recent_close_hi = max(b["c"] for b in bars[-10:])
    failed_retest = (recent_hi >= s20 and recent_close_hi >= s20 * 0.995
                     and price < s20 and ac[-1] < ac[-4]
                     and s20 < s20_prev and -0.08 <= dist_20 <= 0.0)
    lower_structure = (
        max(b["h"] for b in bars[-20:]) < max(b["h"] for b in bars[-60:-20])
        and min(b["l"] for b in bars[-20:]) < min(b["l"] for b in bars[-60:-20])
    )
    stage4 = price < s150 and s150 < s150_1m and s150 < s200

    setups = []
    if lsfb:
        setups.append("Late-stage failed base")
    if hs:
        setups.append("Head & shoulders")
    if climax:
        setups.append("Climax top")
    if failed_retest:
        setups.append("Failed retest")
    if fresh_breakdown:
        setups.append("Stage 4 breakdown")

    # ---- Stop / target / extension ----
    a = atr(bars) or price * 0.02
    swing_hi = max(b["h"] for b in bars[-10:])
    candidates = [s20 * 1.015,
                  max(b["h"] for b in bars[-5:]) * 1.01,
                  swing_hi * 1.01]
    viable = [c for c in candidates if c >= price * 1.015]
    stop = max(min(viable) if viable else price * 1.03, price + 0.5 * a)
    stop_dist = stop / price - 1
    room_to_low = price / lo52 - 1
    extended = dist_20 < -0.10 or (s20 - price) > 3 * a

    # ---- Weinstein Stage 3 (topping, pre-Stage 4) metrics ----
    dist_150 = price / s150 - 1
    dist_200 = price / s200 - 1
    s150_slope_1m = s150 / s150_1m - 1
    s50_slope_1m = s50 / s50_1m - 1
    support_50 = min(b["l"] for b in bars[-55:-5])   # topping-range support
    lower_high = max(b["h"] for b in bars[-20:])
    trigger_dist = price / support_50 - 1            # >0: above breakdown trigger

    return {
        "symbol": sym, "price": price, "bars": bars,
        "s20": s20, "s30": s30, "s50": s50, "s150": s150, "s200": s200,
        "s200_1m": s200_1m, "s200_3m": s200_3m, "s150_1m": s150_1m,
        "hi52": hi52, "lo52": lo52, "range_pos": range_pos,
        "below_hi": below_hi, "above_lo": above_lo,
        "avg_vol_3m": avg_vol_3m, "avg_dollar_vol": avg_dollar_vol,
        "rets": rets, "excess": excess, "rs_raw": rs_raw,
        "checks": checks, "peak_age": peak_age, "prior_advance": prior_advance,
        "climax_run": climax_run, "lsfb": lsfb, "hs": hs, "climax": climax,
        "dist_ratio": dist_ratio, "fresh_breakdown": fresh_breakdown,
        "failed_retest": failed_retest, "lower_structure": lower_structure,
        "stage4": stage4, "setups": setups,
        "dist_20": dist_20, "dist_50": dist_50, "atr": a,
        "stop": stop, "stop_dist": stop_dist, "room_to_low": room_to_low,
        "extended": extended,
        "s150_3m": s150_3m, "dist_150": dist_150, "dist_200": dist_200,
        "s150_slope_1m": s150_slope_1m, "s50_slope_1m": s50_slope_1m,
        "support_50": support_50, "lower_high": lower_high,
        "trigger_dist": trigger_dist,
    }


def passes_gates(m, rs_pct):
    """Funnel stage 2: reverse trend + relative-weakness gates."""
    return (
        m["price"] > MIN_PRICE
        and m["avg_dollar_vol"] > MIN_AVG_DOLLAR_VOL
        and m["price"] < m["s50"] < m["s150"] < m["s200"]
        and m["s200"] < m["s200_1m"]
        and m["below_hi"] >= 0.25
        and m["above_lo"] <= 0.60
        and all((m["excess"][k] or 0) < 0 for k in ("2w", "1m", "3m"))
        and rs_pct <= 40
    )


def stage3_candidate(m, rs_pct):
    """Weinstein Stage 3 topping: former Stage 2 leader flattening around a
    flattening 150DMA (30-week), RS deteriorating, not yet Stage 4."""
    return (
        m["price"] > MIN_PRICE
        and m["avg_dollar_vol"] > MIN_AVG_DOLLAR_VOL
        and m["prior_advance"] >= 0.40
        and 15 <= m["peak_age"] <= 189
        and 0.08 <= m["below_hi"] <= 0.30
        and -0.10 <= m["dist_150"] <= 0.08
        and -0.015 <= m["s150_slope_1m"] <= 0.02
        and m["s150"] > m["s150_3m"]
        and m["price"] < m["s50"]
        and m["lower_high"] < m["hi52"] * 0.97
        and (m["excess"]["1m"] or 0) < 0
        and (m["excess"]["3m"] or 0) < 0
        and rs_pct <= 60
        and m["trigger_dist"] <= 0.12
    )


def stage3_score(m, rs_pct):
    # Topping structure — 30
    topping = 8 * clamp(m["prior_advance"] / 1.0, 0, 1)
    topping += 8 * clamp(1 - abs(m["below_hi"] - 0.175) / 0.125, 0, 1)
    topping += 7 * clamp(1 - abs(m["dist_150"]) / 0.10, 0, 1)
    topping += 7 * clamp(1 - abs(m["s150_slope_1m"]) / 0.02, 0, 1)
    # RS deterioration — 25
    rs = 8 * clamp(-(m["excess"]["1m"] or 0) / 0.10, 0, 1)
    rs += 9 * clamp(-(m["excess"]["3m"] or 0) / 0.15, 0, 1)
    rs += 8 * clamp((60 - rs_pct) / 60, 0, 1)
    # Distribution — 20
    dist = 12 * clamp((m["dist_ratio"] - 0.8) / 0.8, 0, 1)
    dist += 8 * clamp((1 - m["lower_high"] / m["hi52"]) / 0.15, 0, 1)
    # Breakdown-trigger proximity / entry — 25
    entry = 12 * clamp(1 - max(m["trigger_dist"], 0) / 0.12, 0, 1)
    stop_dist = m["lower_high"] * 1.01 / m["price"] - 1
    entry += 7 * clamp((0.15 - stop_dist) / 0.10, 0, 1)
    entry += 6 * clamp(m["room_to_low"] / 0.40, 0, 1)
    total = topping + rs + dist + entry
    if m["extended"]:
        total -= 8
    tags = ["Stage 3 top", "Lower high"]
    if m["dist_ratio"] >= 1.2:
        tags.append("Distribution")
    if m["trigger_dist"] <= 0:
        tags.append("Trigger hit — Stage 4 entry")
    elif m["trigger_dist"] <= 0.05:
        tags.append("Near trigger")
    if abs(m["s150_slope_1m"]) <= 0.005:
        tags.append("150DMA flat")
    return total, {
        "topping": round(topping, 1), "rsDeterioration": round(rs, 1),
        "distribution": round(dist, 1), "entry": round(entry, 1),
    }, tags


def score(m, rs_pct):
    # Reverse Minervini template — 25 (8 checks, RS check filled here)
    checks = m["checks"][:7] + [rs_pct <= 30]
    template = 25 * sum(1 for c in checks if c) / 8
    if m["s200"] < m["s200_3m"]:
        template = min(25, template + 1.5)   # 200DMA falling 3+ months

    # Weinstein Stage 4 — 25
    weinstein = 0.0
    if m["price"] < m["s150"]:
        weinstein += 5
    if m["s150"] < m["s150_1m"]:
        weinstein += 5                       # 30-week MA sloping down
    if m["lower_structure"]:
        weinstein += 6                       # lower highs + lower lows
    if m["failed_retest"]:
        weinstein += 9                       # LPSY-style failed rally
    elif m["fresh_breakdown"]:
        weinstein += 7
    elif -0.05 <= m["dist_20"] <= 0.02:
        weinstein += 4                       # near declining 20DMA, actionable zone

    # O'Neil former leader — 20
    oneil = 0.0
    oneil += 7 * clamp(m["prior_advance"] / 1.0, 0, 1)      # was a real leader
    if m["lsfb"]:
        oneil += 8
    elif m["hs"]:
        oneil += 7
    elif m["climax"]:
        oneil += 5
    oneil += 5 * clamp((m["dist_ratio"] - 0.8) / 0.8, 0, 1)  # distribution volume

    # Relative weakness — 15 (underperformance earns, capped)
    rel = 0.0
    rel += 4 * clamp(-(m["excess"]["2w"] or 0) / 0.08, 0, 1)
    rel += 4 * clamp(-(m["excess"]["1m"] or 0) / 0.12, 0, 1)
    rel += 4 * clamp(-(m["excess"]["3m"] or 0) / 0.20, 0, 1)
    rel += 3 * clamp((40 - rs_pct) / 40, 0, 1)

    # Entry quality — 15 (the anti-extension block)
    entry = 0.0
    d = m["dist_20"]
    if -0.05 <= d <= 0.02:
        entry += 6                           # at/near declining 20DMA
    elif -0.10 <= d < -0.05:
        entry += 3
    elif d > 0.02:
        entry += 1                           # reclaiming — wait
    # extended below -10% earns nothing here
    entry += 5 * clamp((0.12 - m["stop_dist"]) / 0.08, 0, 1)   # tight stop
    rr = m["room_to_low"] / m["stop_dist"] if m["stop_dist"] > 0 else 0
    entry += 4 * clamp(rr / 2.5, 0, 1)                          # room to support

    # Rebalance to final weights: template 20, Weinstein 15, O'Neil 15,
    # relative weakness 25, entry quality 25 (blocks above sum to
    # 25/25/20/15/15 before scaling).
    template *= 20 / 25
    weinstein *= 15 / 25
    oneil *= 15 / 20
    rel *= 25 / 15
    entry *= 25 / 15
    total = template + weinstein + oneil + rel + entry
    if m["extended"]:
        total -= 8
    if m["stop_dist"] > 0.12:
        total -= min(12, (m["stop_dist"] - 0.12) * 80)
    if m["room_to_low"] < 0.05:
        total -= 6                       # shorting straight into support
    elif m["room_to_low"] < 0.10:
        total -= 3
    return total, {
        "template": round(template, 1), "weinstein": round(weinstein, 1),
        "oneil": round(oneil, 1), "relWeakness": round(rel, 1),
        "entry": round(entry, 1),
    }, checks


# --------------------------------------------------------------------------- #
def main():
    started = datetime.now(timezone.utc)
    universe, holdings_as_of, universe_source = fetch_universe()
    print(f"Universe: {len(universe)} names, holdings as of {holdings_as_of} ({universe_source})")
    deal_targets = fetch_pending_deal_targets()
    print(f"Pending-deal targets excluded: {len(deal_targets)}")

    spy_bars = fetch_bars("SPY")
    spy_ac = [b["ac"] for b in spy_bars]

    meta = {c["symbol"]: c for c in universe}
    symbols = [c["symbol"] for c in universe]
    analysed, failed = {}, 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futs = {pool.submit(fetch_bars, s): s for s in symbols}
        for i, fut in enumerate(as_completed(futs), 1):
            sym = futs[fut]
            try:
                m = analyse(sym, fut.result(), spy_ac)
                if m:
                    analysed[sym] = m
            except Exception:  # noqa: BLE001 - count and continue
                failed += 1
            if i % 500 == 0:
                print(f"  {i}/{len(symbols)} fetched, {len(analysed)} analysed, {failed} failed")

    # RS percentile across everything analysed
    ranked = sorted(analysed.values(), key=lambda m: m["rs_raw"])
    for i, m in enumerate(ranked):
        m["rs_pct"] = 100 * i / max(1, len(ranked) - 1)

    gated, setups = [], []
    for sym, m in analysed.items():
        if sym in deal_targets:
            continue
        if passes_gates(m, m["rs_pct"]):
            gated.append(m)
            if m["setups"]:
                setups.append(m)

    for m in setups:
        m["score"], m["score_parts"], m["checks_filled"] = score(m, m["rs_pct"])
    setups.sort(key=lambda m: -m["score"])
    top = setups[:TOP_N]

    # Stage 3 topping watchlist — excludes anything already through the
    # Stage 4 gates, so the two lists never duplicate a name.
    gated_syms = {m["symbol"] for m in gated}
    stage3 = []
    for sym, m in analysed.items():
        if sym in deal_targets or sym in gated_syms:
            continue
        if stage3_candidate(m, m["rs_pct"]):
            m["s3_score"], m["s3_parts"], m["s3_tags"] = stage3_score(m, m["rs_pct"])
            stage3.append(m)
    stage3.sort(key=lambda m: -m["s3_score"])
    stage3_top = stage3[:40]

    # Market regime (O'Neil: shorts belong in a bear/correction tape)
    spy_s200 = sma(spy_ac, 200)
    spy_s50 = sma(spy_ac, 50)
    above50 = sum(1 for m in analysed.values() if m["price"] > m["s50"])
    above200 = sum(1 for m in analysed.values() if m["price"] > m["s200"])
    n = max(1, len(analysed))
    if spy_ac[-1] < spy_s200 and above200 / n < 0.45:
        regime = "SHORTS FAVOURED"
    elif spy_ac[-1] < spy_s50 or above50 / n < 0.45:
        regime = "SELECTIVE — correction tape"
    else:
        regime = "AVOID — uptrend tape, shorts are countertrend"

    def chart_bars(m):
        bars = m["bars"][-90:]
        ac = [b["ac"] for b in m["bars"]]
        out = []
        for j, b in enumerate(bars):
            idx = len(ac) - 90 + j
            out.append([
                datetime.fromtimestamp(b["t"], timezone.utc).strftime("%Y-%m-%d"),
                round(b["o"], 2), round(b["h"], 2), round(b["l"], 2), round(b["c"], 2),
                round(sma(ac, 20, idx + 1) or b["c"], 2),
                round(sma(ac, 50, idx + 1) or b["c"], 2),
            ])
        return out

    results = []
    for rank, m in enumerate(top, 1):
        results.append({
            "rank": rank,
            "symbol": m["symbol"],
            "name": meta[m["symbol"]]["name"],
            "sector": meta[m["symbol"]]["sector"],
            "price": round(m["price"], 2),
            "score": round(m["score"], 1),
            "scoreParts": m["score_parts"],
            "templateChecks": sum(1 for c in m["checks_filled"] if c),
            "setups": m["setups"],
            "extended": m["extended"],
            "rangePos52w": round(100 * m["range_pos"]),
            "belowHigh52wPct": round(100 * m["below_hi"], 1),
            "ret1mPct": round(100 * (m["rets"]["1m"] or 0), 1),
            "excess2wPct": round(100 * (m["excess"]["2w"] or 0), 1),
            "excess3mPct": round(100 * (m["excess"]["3m"] or 0), 1),
            "rsPercentile": round(m["rs_pct"]),
            "dist20Pct": round(100 * m["dist_20"], 1),
            "dist50Pct": round(100 * m["dist_50"], 1),
            "avgVol3m": round(m["avg_vol_3m"]),
            "avgDollarVol": round(m["avg_dollar_vol"]),
            "stop": round(m["stop"], 2),
            "stopDistPct": round(100 * m["stop_dist"], 1),
            "target52wLow": round(m["lo52"], 2),
            "roomToLowPct": round(100 * m["room_to_low"], 1),
            "chart": chart_bars(m),
        })

    stage3_results = []
    for rank, m in enumerate(stage3_top, 1):
        stage3_results.append({
            "rank": rank,
            "symbol": m["symbol"],
            "name": meta[m["symbol"]]["name"],
            "sector": meta[m["symbol"]]["sector"],
            "price": round(m["price"], 2),
            "score": round(m["s3_score"], 1),
            "scoreParts": m["s3_parts"],
            "setups": m["s3_tags"],
            "extended": m["extended"],
            "rangePos52w": round(100 * m["range_pos"]),
            "belowHigh52wPct": round(100 * m["below_hi"], 1),
            "ret1mPct": round(100 * (m["rets"]["1m"] or 0), 1),
            "excess2wPct": round(100 * (m["excess"]["2w"] or 0), 1),
            "excess3mPct": round(100 * (m["excess"]["3m"] or 0), 1),
            "rsPercentile": round(m["rs_pct"]),
            "dist20Pct": round(100 * m["dist_20"], 1),
            "dist150Pct": round(100 * m["dist_150"], 1),
            "avgVol3m": round(m["avg_vol_3m"]),
            "avgDollarVol": round(m["avg_dollar_vol"]),
            "trigger": round(m["support_50"], 2),
            "triggerDistPct": round(100 * m["trigger_dist"], 1),
            "stop": round(m["lower_high"] * 1.01, 2),
            "stopDistPct": round(100 * (m["lower_high"] * 1.01 / m["price"] - 1), 1),
            "target52wLow": round(m["lo52"], 2),
            "roomToLowPct": round(100 * m["room_to_low"], 1),
            "chart": chart_bars(m),
        })

    payload = {
        "generatedAt": started.isoformat(),
        "holdingsAsOf": holdings_as_of,
        "universeSource": universe_source,
        "universe": len(universe),
        "analysed": len(analysed),
        "fetchFailed": failed,
        "dealTargetsExcluded": len(deal_targets),
        "gated": len(gated),
        "setups": len(setups),
        "regime": regime,
        "spyVs50dPct": round(100 * (spy_ac[-1] / spy_s50 - 1), 1),
        "spyVs200dPct": round(100 * (spy_ac[-1] / spy_s200 - 1), 1),
        "pctAbove50d": round(100 * above50 / n),
        "pctAbove200d": round(100 * above200 / n),
        "results": results,
        "stage3": {
            "gated": len(stage3),
            "setups": len(stage3),
            "results": stage3_results,
        },
    }
    os.makedirs(DATA, exist_ok=True)
    with open(os.path.join(DATA, "results.json"), "w") as f:
        json.dump(payload, f)
    print(f"Done: universe {len(universe)} -> gates {len(gated)} -> setups {len(setups)} "
          f"-> top {len(results)} | Stage 3 topping: {len(stage3)} -> top {len(stage3_results)} "
          f"| regime: {regime}")
    for r in stage3_results[:10]:
        print(f"  S3 #{r['rank']} {r['symbol']} score {r['score']} "
              f"trigger ${r['trigger']} ({r['triggerDistPct']:+.1f}%) "
              f"vs150DMA {r['dist150Pct']:+.1f}% {'/'.join(r['setups'])}")
    for r in results[:15]:
        print(f"  #{r['rank']} {r['symbol']} score {r['score']} "
              f"{'/'.join(r['setups'])} stop +{r['stopDistPct']}%"
              f"{' EXTENDED' if r['extended'] else ''}")


if __name__ == "__main__":
    main()
