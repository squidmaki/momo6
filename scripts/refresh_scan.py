#!/usr/bin/env python3
"""MOMO6 public-scanner daily refresh.

Recomputes MOMO6 scans for every trading day since the last scan in the
embedded DATA blob and appends them to index.html (and data/scan_data.json).

EXACT MOMO6 criteria (same as the backtested formula. Do not "improve"):
  * Universe: S&P 500 constituents as of 2026-12-10 (data/constituents.csv).
  * Market gate: SPY close above its 200-day SMA, else buy nothing.
  * Trend: price > 50-day SMA and > 200-day SMA, and 50-day > 200-day.
  * Momentum: 12-1 return = close 22 trading days ago / close 253 trading
    days ago - 1 (same definition as leaders_scanner.py indicators()).
  * Pick: top 1 momentum name per GICS sector among trend-passing stocks,
    then the top 6 of those by momentum. Max 1 per sector, max 6, equal weight.
  * 52-week-high % and relative volume are INFO-ONLY: recorded, never gates.
  * No profit-taking, no trailing stop, no dip buys, no fundamentals gate,
    no day trading. A scan is a scan; the 365-day hold lives in the paper log.
  * News/sentiment is NOT part of this scanner (the private paper log has a
    separate flag-only news check).

Data: Yahoo v8 chart API first (the source that worked in the backtests),
Stooq as a per-ticker fallback. yfinance is deliberately NOT used: its crumb
path times out / 429s from most environments and truncates history to ~3y.
If Yahoo+Stooq fail for >10% of tickers, or SPY fails, the script exits
non-zero WITHOUT touching index.html. The old scan stays live rather than
publishing broken data.

Usage:
  python3 scripts/refresh_scan.py --index index.html --data data/scan_data.json
  python3 scripts/refresh_scan.py --check-date 2026-12-10 --prices-dir <dir>
      Recompute one date from local CSV price cache and diff it against the
      embedded DATA (validation mode. Writes nothing).
"""
import argparse
import concurrent.futures
import io
import json
import email.utils
import os
import random
import re
import threading
import sys
import time

import numpy as np
import pandas as pd
import requests

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) MOMO6-Scanner/1.0"}
START = "2024-01-01"  # enough history for 253-day momentum + 200-day SMA
MIN_TICKERS = 450     # fail-safe: need at least this many tickers with data


# ------------------------------------------------------------------- fetching
# Rate-limit policy (2026-12-29 failure: Yahoo 429s at 8 workers, then a
# per-ticker Stooq storm hit bot challenges/timeouts and only 436/504
# tickers fetched). Yahoo requests are paced through one global gate;
# a cluster of 429s opens a shared cooldown instead of every worker
# retrying in sync. Missing tickers get a second, slower pass after a
# cooldown. Stooq is a capped, sequential last resort used only when
# the fail-safe minimum (or SPY) is still missing, with a circuit
# breaker on bot challenges/timeouts. Formula/copy are untouched.
YAHOO_HOSTS = ("query2.finance.yahoo.com", "query1.finance.yahoo.com")
YAHOO_WORKERS_PASS1 = 4
YAHOO_WORKERS_PASS2 = 2
YAHOO_MIN_INTERVAL = 0.12      # seconds between Yahoo request starts
YAHOO_TIMEOUT = 20
SECOND_PASS_COOLDOWN = 60      # pause before retrying missing tickers
STOOQ_TIMEOUT = 10
STOOQ_MIN_INTERVAL = 1.0
STOOQ_MAX_TICKERS = 80
STOOQ_MAX_CONSECUTIVE_FAILURES = 3


class RateLimited(RuntimeError):
    def __init__(self, retry_after=None):
        super().__init__("429 Too Many Requests")
        self.retry_after = retry_after


def parse_retry_after(value, now=None):
    """Retry-After header -> seconds (delta or HTTP-date), else None."""
    if not value:
        return None
    value = str(value).strip()
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
        if when is None:
            return None
        now = now or email.utils.parsedate_to_datetime(
            email.utils.formatdate(usegmt=True))
        return max(0.0, (when - now).total_seconds())
    except Exception:
        return None


def backoff_delay(attempt, retry_after=None, jitter=None):
    """Jittered exponential backoff; Retry-After is a floor, capped."""
    jitter = random.uniform(0, 1) if jitter is None else jitter
    delay = min(60.0, 4.0 * (2 ** attempt)) + jitter * 2.0
    if retry_after is not None:
        delay = max(delay, min(float(retry_after), 180.0))
    return delay


class YahooGate:
    """Global pacing + shared 429 cooldown for all Yahoo workers."""

    def __init__(self, min_interval=YAHOO_MIN_INTERVAL,
                 clock=time.monotonic, sleep=time.sleep):
        self.min_interval = min_interval
        self.clock = clock
        self.sleep = sleep
        self.lock = threading.Lock()
        self.next_start = 0.0
        self.cooldown_until = 0.0
        self.consecutive_429 = 0
        self.total_429 = 0

    def acquire(self):
        while True:
            with self.lock:
                now = self.clock()
                wait = max(self.next_start, self.cooldown_until) - now
                if wait <= 0:
                    self.next_start = now + self.min_interval
                    return
            self.sleep(min(wait, 5.0))

    def report_429(self, retry_after=None):
        with self.lock:
            self.consecutive_429 += 1
            self.total_429 += 1
            # First 429: short shared pause. A cluster escalates it,
            # so workers stop hammering a host that is refusing us.
            base = min(120.0, 15.0 * (2 ** min(self.consecutive_429 - 1, 3)))
            if retry_after is not None:
                base = max(base, min(float(retry_after), 180.0))
            until = self.clock() + base + random.uniform(0, 3)
            self.cooldown_until = max(self.cooldown_until, until)
            return self.consecutive_429

    def report_success(self):
        with self.lock:
            self.consecutive_429 = 0


def _yahoo_once(ticker, host, start=START):
    p1 = int(pd.Timestamp(start).timestamp())
    p2 = int(pd.Timestamp("2030-01-01").timestamp())
    url = (f"https://{host}/v8/finance/chart/{ticker}"
           f"?period1={p1}&period2={p2}&interval=1d&events=div,split")
    r = requests.get(url, headers=UA, timeout=YAHOO_TIMEOUT)
    if r.status_code == 429:
        raise RateLimited(parse_retry_after(r.headers.get("Retry-After")))
    r.raise_for_status()
    res = r.json()["chart"]["result"][0]
    ts = res["timestamp"]
    q = res["indicators"]["quote"][0]
    adj = res["indicators"].get("adjclose", [{}])[0].get("adjclose")
    close = adj if adj else q["close"]
    df = pd.DataFrame({"Close": close, "Volume": q["volume"]},
                      index=pd.to_datetime(ts, unit="s", utc=True).tz_convert(None))
    df.index = df.index.normalize()
    df = df.dropna(subset=["Close"])
    if len(df) >= 254:
        return df
    raise RuntimeError(f"only {len(df)} rows")


def fetch_yahoo(ticker, gate=None, attempts=2, start=START, sleep=time.sleep):
    """Yahoo with gate pacing, host alternation, jittered backoff."""
    gate = gate or YahooGate()
    last = None
    for attempt in range(attempts):
        gate.acquire()
        try:
            df = _yahoo_once(ticker, YAHOO_HOSTS[attempt % len(YAHOO_HOSTS)],
                             start=start)
            gate.report_success()
            return df
        except RateLimited as e:
            last = e
            gate.report_429(e.retry_after)
            if attempt + 1 < attempts:
                sleep(backoff_delay(attempt, e.retry_after))
        except Exception as e:  # noqa: BLE001 - retry, then give up
            last = e
            if attempt + 1 < attempts:
                sleep(backoff_delay(attempt))
    raise RuntimeError(f"yahoo failed: {last}")


def fetch_stooq(ticker):
    import urllib.request
    url = f"https://stooq.com/q/d/l/?s={ticker.lower()}.us&i=d"
    req = urllib.request.Request(url, headers={"User-Agent": UA["User-Agent"]})
    with urllib.request.urlopen(req, timeout=STOOQ_TIMEOUT) as resp:
        text = resp.read().decode()
    if "<html" in text[:200].lower():
        raise RuntimeError("stooq returned a bot-challenge page")
    df = pd.read_csv(io.StringIO(text), parse_dates=["Date"], index_col="Date")
    df = df[["Close", "Volume"]].dropna()
    df.index = pd.to_datetime(df.index).normalize()
    df = df.loc[START:]
    if len(df) < 254:
        raise RuntimeError(f"stooq only {len(df)} rows")
    return df


def _yahoo_pass(tickers, gate, workers, attempts, sleep=time.sleep):
    dfs, errors = {}, {}

    def one(ticker):
        try:
            return ticker, fetch_yahoo(ticker, gate=gate, attempts=attempts,
                                       sleep=sleep), None
        except Exception as e:  # noqa: BLE001
            return ticker, None, e

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for ticker, df, err in ex.map(one, tickers):
            if df is not None:
                dfs[ticker] = df
            else:
                errors[ticker] = err
    return dfs, errors


def _stooq_fallback(missing, dfs, sleep=time.sleep):
    """Sequential, capped Stooq rescue; circuit-breaks on challenges."""
    # SPY first, then the rest; never storm Stooq for a full universe.
    queue = sorted(missing, key=lambda t: (t != "SPY", t))[:STOOQ_MAX_TICKERS]
    failures = 0
    for i, ticker in enumerate(queue):
        if i:
            sleep(STOOQ_MIN_INTERVAL)
        try:
            dfs[ticker] = fetch_stooq(ticker)
            failures = 0
        except Exception as e:  # noqa: BLE001
            failures += 1
            print(f"  {ticker}: stooq failed ({e})", file=sys.stderr)
            if failures >= STOOQ_MAX_CONSECUTIVE_FAILURES:
                print("  stooq circuit breaker open; stopping fallback",
                      file=sys.stderr)
                break
    return dfs


def fetch_all(tickers, sleep=time.sleep):
    gate = YahooGate(sleep=sleep)
    dfs, errors = _yahoo_pass(tickers, gate, YAHOO_WORKERS_PASS1,
                              attempts=2, sleep=sleep)
    missing = [t for t in tickers if t not in dfs]
    # Permanent short-history names (recent IPOs/spinoffs) will never
    # pass 254 rows; do not burn a cooldown/second pass on them alone.
    retryable = [t for t in missing
                 if "only " not in str(errors.get(t, ""))]
    print(f"yahoo pass 1: {len(dfs)}/{len(tickers)} fetched, "
          f"{gate.total_429} rate-limit responses")
    if retryable and (gate.total_429 or len(dfs) < MIN_TICKERS + 1
                      or "SPY" in retryable):
        print(f"cooling down {SECOND_PASS_COOLDOWN}s before second pass "
              f"for {len(retryable)} tickers")
        sleep(SECOND_PASS_COOLDOWN)
        more, errors2 = _yahoo_pass(retryable, gate, YAHOO_WORKERS_PASS2,
                                    attempts=3, sleep=sleep)
        dfs.update(more)
        errors.update(errors2)
        print(f"yahoo pass 2: {len(dfs)}/{len(tickers)} fetched")
    missing = [t for t in tickers if t not in dfs]
    # Stooq only when the fail-safe is actually at risk. If Yahoo gave
    # us >= MIN_TICKERS + SPY, a handful of missing names is the normal
    # short-history tail, not a reason to trigger Stooq bot defenses.
    if missing and ("SPY" in missing or len(dfs) - 1 < MIN_TICKERS):
        print(f"stooq fallback for up to {STOOQ_MAX_TICKERS} of "
              f"{len(missing)} missing tickers")
        dfs = _stooq_fallback(missing, dfs, sleep=sleep)
    for ticker in tickers:
        if ticker not in dfs:
            print(f"  {ticker}: {errors.get(ticker, 'fetch failed')}",
                  file=sys.stderr)
    return dfs


def load_prices_dir(prices_dir, tickers):
    dfs = {}
    for t in tickers:
        path = os.path.join(prices_dir, f"{t}.csv")
        if not os.path.exists(path):
            continue
        try:
            df = pd.read_csv(path, parse_dates=["Date"], index_col="Date")
            df.index = pd.to_datetime(df.index).normalize()
            dfs[t] = df[["Close", "Volume"]].dropna(subset=["Close"])
        except Exception:
            continue
    return dfs


# ------------------------------------------------------------------ computing
# NYSE holidays (full closures) 2024-2028, for month-end detection only.
# A date is month-end if the next NYSE trading day falls in a new month.
# This cannot be inferred from price history alone: history always ends on
# the latest trading day, so "last day in the data" would wrongly mark
# e.g. Dec 10 as month-end. Keep this list current when years roll over.
NYSE_HOLIDAYS = {
    "2024-01-01", "2024-01-15", "2024-02-19", "2024-03-29", "2024-05-27",
    "2024-06-19", "2024-07-04", "2024-09-02", "2024-11-28", "2024-12-25",
    "2025-01-01", "2025-01-09", "2025-01-20", "2025-02-17", "2025-04-18",
    "2025-05-26", "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27",
    "2025-12-25",
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
    "2028-01-03", "2028-01-17", "2028-02-21", "2028-04-14", "2028-05-29",
    "2028-06-19", "2028-07-04", "2028-09-04", "2028-11-23", "2028-12-25",
}


def is_last_trading_day_of_month(date):
    d = pd.Timestamp(date) + pd.Timedelta(days=1)
    while True:
        if d.weekday() < 5 and d.strftime("%Y-%m-%d") not in NYSE_HOLIDAYS:
            return d.month != pd.Timestamp(date).month
        d += pd.Timedelta(days=1)


def indicators_for(df, date):
    """Indicators for one ticker as of `date` (last row <= date)."""
    sub = df.loc[:date]
    if len(sub) < 254:
        # 254 rows is the minimum for 12-1 momentum (needs index -253).
        # The embedded scans include tickers with 255 rows (e.g. Q on
        # 2026-10-30), so the bar is 254, not 260.
        return None
    if (pd.Timestamp(date) - sub.index[-1]).days > 5:
        return None  # stale: ticker hasn't traded in a week
    c = sub["Close"]
    price = float(c.iloc[-1])
    sma50 = float(c.rolling(50).mean().iloc[-1])
    sma200 = float(c.rolling(200).mean().iloc[-1])
    mom = float(c.iloc[-22] / c.iloc[-253] - 1) * 100
    pct52 = float(price / c.tail(252).max() * 100)
    vol = sub["Volume"]
    volr = float(vol.iloc[-1] / vol.rolling(50).mean().iloc[-1]) \
        if vol.iloc[-1] == vol.iloc[-1] else float("nan")
    trend = bool(price > sma50 and price > sma200 and sma50 > sma200)
    # Keep full-precision momentum for ranking (ranks are computed on the
    # unrounded value: ranking on the 1-decimal display value is off by 1
    # whenever two stocks round to the same tenth). Display rounds to 1dp.
    return {"price": round(price, 2), "mom": round(mom, 1), "mom_raw": mom,
            "sma50": round(sma50, 2), "sma200": round(sma200, 2),
            "pct52": round(pct52, 1), "volr": round(volr, 2), "trend": trend}


def compute_scan(dfs, meta, sectors, date):
    """One scan date. Returns (scan_dict, stocks_dict) or (None, None)."""
    spy_df = dfs.get("SPY")
    if spy_df is None or date not in set(spy_df.index):
        return None, None
    spy = indicators_for(spy_df, date)
    gate = bool(spy["price"] > spy["sma200"])
    spy_vs200 = round((spy["price"] / spy["sma200"] - 1) * 100, 2)

    rows = {}
    for t, df in dfs.items():
        if t == "SPY":
            continue
        ind = indicators_for(df, date)
        if ind is None:
            continue
        rows[t] = ind
    passing = {t: v for t, v in rows.items() if v["trend"]}
    # Momentum rank among trend-passing only (1 = highest momentum),
    # computed on FULL-PRECISION momentum, distinct ranks in sorted order.
    # (Validated: this reproduces the embedded Dec 10 / Nov 30 / Oct 30
    # scans exactly. Ranking on the 1-decimal display value is off by 1
    # whenever two stocks round to the same tenth.)
    ranked = sorted(passing, key=lambda t: passing[t]["mom_raw"], reverse=True)
    rank = {t: i + 1 for i, t in enumerate(ranked)}
    by_sector = {}
    for t in ranked:
        by_sector.setdefault(sectors.get(t, "Unknown"), []).append(t)
    sector_rank = {}
    for sec, ts in by_sector.items():
        for i, t in enumerate(ts):
            sector_rank[t] = i + 1

    leaders = []
    for sec, ts in by_sector.items():
        t = ts[0]
        v = passing[t]
        leaders.append({"t": t, "name": meta[t]["name"], "sector": sec,
                        "price": v["price"], "mom": v["mom"],
                        "sma50": v["sma50"], "sma200": v["sma200"],
                        "pct52": v["pct52"], "volr": v["volr"],
                        "rank": rank[t], "buy": False, "top6": False,
                        "_mom_raw": v["mom_raw"]})
    leaders.sort(key=lambda l: l["_mom_raw"], reverse=True)
    for l in leaders:
        del l["_mom_raw"]
    would_be = [l["t"] for l in leaders[:6]]
    top6 = would_be if gate else []
    for l in leaders:
        l["top6"] = l["t"] in would_be
        l["buy"] = l["t"] in top6

    stocks = {}
    for t, v in rows.items():
        stocks[t] = [v["price"], v["mom"], v["sma50"], v["sma200"],
                     v["pct52"], v["volr"],
                     rank.get(t), sector_rank.get(t), 1 if v["trend"] else 0]

    is_month_end = is_last_trading_day_of_month(date)
    scan = {"date": date.strftime("%Y-%m-%d"), "isMonthEnd": is_month_end,
            "spy": spy["price"], "spy50": spy["sma50"], "spy200": spy["sma200"],
            "gate": gate, "spyVs200": spy_vs200, "universe": len(rows),
            "trendPass": len(passing), "leaders": leaders, "top6": top6,
            "wouldBeTop6": would_be, "daily": True}
    return scan, stocks


# ------------------------------------------------------------------ DATA blob
def load_data(index_path, data_path):
    if data_path and os.path.exists(data_path):
        with open(data_path) as f:
            return json.load(f)
    with open(index_path, encoding="utf-8") as f:
        html = f.read()
    m = re.search(r"var DATA = (\{.*?\});\nvar scans", html, re.S)
    if not m:
        raise RuntimeError("could not find var DATA blob in index.html")
    return json.loads(m.group(1))


def write_data(index_path, data_path, data):
    blob = json.dumps(data, separators=(",", ":"))
    with open(index_path, encoding="utf-8") as f:
        html = f.read()
    # Splice by span, not re.subn: the JSON blob contains \uXXXX escapes
    # that re.subn would interpret as replacement-string escapes.
    m = re.search(r"var DATA = \{.*?\};\nvar scans", html, re.S)
    if not m:
        raise RuntimeError("could not find var DATA blob in index.html")
    new_html = html[:m.start()] + "var DATA = " + blob + ";\nvar scans" \
        + html[m.end():]
    with open(index_path, "w", encoding="utf-8") as f:
        f.write(new_html)
    if data_path:
        with open(data_path, "w", encoding="utf-8") as f:
            json.dump(data, f, separators=(",", ":"))


# ------------------------------------------------------- whipsaw paragraph
# Option 1 (data-driven), mitigated per the spec in
# ~/workspace/goals/public-momo6-scanner/files/whipsaw-option1-spec-DRAFT.md:
# fixed sentence frames only, no free prose; the text step runs AFTER
# write_data() has landed new scan data, inside its own try/except, and can
# never return non-zero or abort the workflow. The paragraph is targeted by
# its stable id="whipsaw-example" anchor, never by a text regex.
GENERIC_WHIPSOW = (
    "Because the gate whipsaws. The gate can change direction several times "
    "in a few weeks. Scanning daily to start is sensible. Scanning daily to "
    "time the perfect entry, or to react to every flip, turns a once a year "
    "decision into frequent trading. Pick your start, use closing prices "
    "(never intraday), commit, and then let the 365-day hold do its job."
)
WHIPSOW_TAIL = (
    " Scanning daily to start is sensible. Scanning daily to time the perfect "
    "entry, or to react to every flip, turns a once a year decision into "
    "frequent trading. Pick your start, use closing prices (never intraday), "
    "commit, and then let the 365-day hold do its job."
)


def _fmt_short(date):
    return pd.Timestamp(date).strftime("%b %-d")


def whipsaw_sentence(scans, as_of=None):
    """Build the whipsaw paragraph for the scan window ending at as_of.

    scans: list of scan dicts with 'date' (ISO) and 'gate' (bool).
    as_of: ISO date string (default: latest scan date). Returns the full
    paragraph text (plain text, no HTML tags except none). Only three
    shapes exist: >=2 flips lists the flips (max 3), exactly 1 flip states
    it, 0 flips / any data gap falls back to GENERIC_WHIPSOW. Never prints
    "flipped 0 times".
    """
    scans = sorted(scans, key=lambda s: s["date"])
    if not scans:
        return GENERIC_WHIPSOW
    latest = pd.Timestamp(as_of) if as_of else pd.Timestamp(scans[-1]["date"])
    window_start = latest - pd.Timedelta(days=30)
    window = [s for s in scans
              if window_start <= pd.Timestamp(s["date"]) <= latest]
    if not window:
        return GENERIC_WHIPSOW
    # Gap fallback: consecutive scans >4 calendar days apart, or the latest
    # scan more than 4 days old (normal Fri->Mon is 3 days).
    if (latest - pd.Timestamp(window[-1]["date"])).days > 4:
        return GENERIC_WHIPSOW
    for a, b in zip(window, window[1:]):
        if (pd.Timestamp(b["date"]) - pd.Timestamp(a["date"])).days > 4:
            return GENERIC_WHIPSOW
    flips = []  # (date, "shut"|"reopened")
    for prev, cur in zip(window, window[1:]):
        if cur["gate"] != prev["gate"]:
            flips.append((cur["date"], "reopened" if cur["gate"] else "shut"))
    asof = _fmt_short(latest)
    if len(flips) >= 2:
        listed = flips[-3:]
        parts = []
        for idx, (d, direction) in enumerate(listed):
            verb = "shut on" if direction == "shut" else "reopened on"
            if idx > 0 and direction == "shut":
                verb = "shut again on"
            parts.append(f"{verb} {_fmt_short(d)}")
        if len(parts) == 2:
            listed_text = f"{parts[0]} and {parts[1]}"
        else:
            listed_text = ", ".join(parts[:-1]) + f", and {parts[-1]}"
        if len(flips) > 3:
            flips_text = (f"the gate flipped {len(flips)} times in the last "
                          f"30 days, most recently {listed_text}")
        else:
            flips_text = (f"the gate flipped {len(flips)} times in the last "
                          f"30 days. It {listed_text}")
        last_direction = "shut" if window[-1]["gate"] is False else "open"
        return (f"Because the gate whipsaws. As of {asof}: {flips_text}, and "
                f"has stayed {last_direction} since." + WHIPSOW_TAIL)
    if len(flips) == 1:
        d, direction = flips[0]
        verb = "shut" if direction == "shut" else "reopened"
        state = "shut" if direction == "shut" else "open"
        return (f"Because the gate whipsaws. As of {asof}: the gate flipped "
                f"once in the last 30 days. It {verb} on {_fmt_short(d)} and "
                f"has stayed {state} since." + WHIPSOW_TAIL)
    return GENERIC_WHIPSOW


def update_whipsaw_paragraph(index_path, data, as_of=None):
    """Rewrite the whipsaw paragraph in index.html from scan data.

    Non-blocking by design: any failure leaves the existing paragraph in
    place and returns False; it never raises. After rewriting, re-parse the
    paragraph and check it contains the latest scan date and the flip count;
    on mismatch, restore the generic wording.
    """
    try:
        with open(index_path, encoding="utf-8") as f:
            html = f.read()
        m = re.search(r'(<p id="whipsaw-example">)(.*?)(</p>)', html, re.S)
        if not m:
            return False
        sentence = whipsaw_sentence(data["scans"], as_of=as_of)
        latest = pd.Timestamp(as_of) if as_of else pd.Timestamp(
            max(s["date"] for s in data["scans"]))
        new_html = html[:m.start()] + m.group(1) + sentence + m.group(3) \
            + html[m.end():]
        # Re-parse check for data-driven frames: paragraph must contain the
        # latest scan date and the flip count; otherwise restore generic.
        if sentence != GENERIC_WHIPSOW:
            check = re.search(r'<p id="whipsaw-example">(.*?)</p>',
                              new_html, re.S)
            flips = sum(1 for a, b in zip(
                sorted(data["scans"], key=lambda s: s["date"]),
                sorted(data["scans"], key=lambda s: s["date"])[1:])
                if a["gate"] != b["gate"] and
                latest - pd.Timedelta(days=30) <= pd.Timestamp(b["date"])
                <= latest)
            if not check or _fmt_short(latest) not in check.group(1) or \
                    str(flips) not in check.group(1):
                new_html = html[:m.start()] + m.group(1) + GENERIC_WHIPSOW \
                    + m.group(3) + html[m.end():]
        with open(index_path, "w", encoding="utf-8") as f:
            f.write(new_html)
        return True
    except Exception:
        return False



# ------------------------------------------------------------ date strings
# Every visible as-of / range / count string on the page is targeted by a
# stable id anchor (like whipsaw-example) and rewritten from scan data on
# every run, so the copy cannot go stale when a new scan lands. The JS
# date hint needs no entry here: it computes its range from DATA at render
# time. Provenance dates are deliberately NOT in this map: the constituent
# list "as of Dec 2026" in the footer and the paper-record date in README
# describe a fixed source, and rewriting them to the latest scan date
# would make them false.
def _fmt_full(date):
    return pd.Timestamp(date).strftime("%b %-d, %Y")


def _fmt_month(date):
    return pd.Timestamp(date).strftime("%b %Y")


def date_strings(data):
    """Map of element id -> text for every auto-updated date string."""
    scans = sorted(data["scans"], key=lambda s: s["date"])
    if not scans:
        raise ValueError("no scans")
    daily = [s for s in scans if s.get("daily")]
    month = [s for s in scans if s.get("isMonthEnd")]
    if not daily or not month:
        raise ValueError("daily or month-end scans missing")
    latest = scans[-1]["date"]
    daily_start, daily_end = daily[0]["date"], daily[-1]["date"]
    start_label = (_fmt_short(daily_start)
                   if daily_start[:4] == daily_end[:4]
                   else _fmt_full(daily_start))
    return {
        "lede-through-date": _fmt_full(latest),
        "asof-latest-date": f"{_fmt_full(latest)} close",
        "asof-daily-range": f"{start_label} to {_fmt_full(daily_end)}",
        "asof-daily-count": str(len(daily)),
        "asof-month-range": (f"{_fmt_month(month[0]['date'])} to "
                             f"{_fmt_month(month[-1]['date'])}"),
        "footer-through-date": _fmt_full(latest),
        "footer-daily-start": _fmt_full(daily_start),
        "footer-latest-date": _fmt_short(latest),
    }


def update_date_strings(index_path, data):
    """Rewrite the id-anchored date strings in index.html from scan data.

    Non-blocking and all-or-nothing: if any anchor is missing or the
    re-parse check fails, the file is left exactly as it was and False is
    returned. It never raises.
    """
    try:
        strings = date_strings(data)
        with open(index_path, encoding="utf-8") as f:
            html = f.read()
        new_html = html
        for element_id, text in strings.items():
            pattern = re.compile(
                r'(<(?P<tag>strong|b|span) id="' + re.escape(element_id)
                + r'">)(.*?)(</(?P=tag)>)', re.S)
            new_html, n = pattern.subn(
                lambda m: m.group(1) + text + m.group(4), new_html, count=1)
            if n != 1:
                return False
        # Re-parse check: every anchor must now hold exactly its text.
        for element_id, text in strings.items():
            check = re.search(
                r'<(?:strong|b|span) id="' + re.escape(element_id)
                + r'">(.*?)</(?:strong|b|span)>', new_html, re.S)
            if not check or check.group(1) != text:
                return False
        if new_html != html:
            with open(index_path, "w", encoding="utf-8") as f:
                f.write(new_html)
        return True
    except Exception:
        return False


def update_text_step(index_path, data):
    """All non-blocking copy updates. Each part is isolated: a failure in
    one never blocks the other, and this never raises."""
    results = {}
    for name, fn in (("whipsaw paragraph", update_whipsaw_paragraph),
                     ("date strings", update_date_strings)):
        try:
            results[name] = bool(fn(index_path, data))
        except Exception:
            results[name] = False
    return results

def load_universe(constituents_path, meta):
    tickers, sectors = [], {}
    with open(constituents_path, newline="", encoding="utf-8") as f:
        import csv
        for row in csv.DictReader(f):
            sym = row["Symbol"].replace(".", "-")
            tickers.append(sym)
            sectors[sym] = row["GICS Sector"]
    # meta (name/sector) is authoritative for names; fill any gaps from CSV
    for t in tickers:
        if t not in meta:
            meta[t] = {"name": t, "sector": sectors.get(t, "Unknown")}
    return tickers, sectors


# ------------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--index", default="index.html")
    ap.add_argument("--data", default="data/scan_data.json")
    ap.add_argument("--constituents", default="data/constituents.csv")
    ap.add_argument("--prices-dir", default=None,
                    help="use local CSV price cache instead of Yahoo (validation)")
    ap.add_argument("--check-date", default=None,
                    help="recompute one date and diff vs embedded DATA; writes nothing")
    ap.add_argument("--readme", default=None,
                    help="update the 'Latest scan:' line in README.md")
    ap.add_argument("--whipsaw-dry-run", default=None, metavar="DATE",
                    help="print the whipsaw paragraph as of DATE; writes nothing")
    args = ap.parse_args()

    data = load_data(args.index, args.data)
    if args.whipsaw_dry_run:
        print(whipsaw_sentence(data["scans"], as_of=args.whipsaw_dry_run))
        return 0
    meta = data["meta"]
    tickers, sectors = load_universe(args.constituents, meta)
    last_date = max(s["date"] for s in data["scans"])
    print(f"last scan in DATA: {last_date} ({len(data['scans'])} scans)")

    if args.prices_dir:
        dfs = load_prices_dir(args.prices_dir, tickers + ["SPY"])
    else:
        print(f"fetching {len(tickers) + 1} tickers from Yahoo v8 (Stooq fallback)...")
        dfs = fetch_all(tickers + ["SPY"])
    if "SPY" not in dfs:
        print("FATAL: SPY fetch failed — leaving old scan in place", file=sys.stderr)
        return 1
    if len(dfs) - 1 < MIN_TICKERS:
        print(f"FATAL: only {len(dfs) - 1} tickers fetched (< {MIN_TICKERS})"
              " — leaving old scan in place", file=sys.stderr)
        return 1
    print(f"fetched {len(dfs) - 1} tickers + SPY")

    if args.check_date:
        date = pd.Timestamp(args.check_date)
        scan, stocks = compute_scan(dfs, meta, sectors, date)
        if scan is None:
            print(f"no scan computable for {args.check_date}")
            return 1
        old = next((s for s in data["scans"] if s["date"] == args.check_date), None)
        if old is None:
            print(f"no existing scan for {args.check_date} to compare")
            return 1
        diffs = []
        for k in old:
            if old[k] != scan.get(k):
                diffs.append(f"{k}: embedded={old[k]!r} recomputed={scan.get(k)!r}")
        old_stocks = data["stocks"].get(args.check_date, {})
        if old_stocks != stocks:
            for t in sorted(set(old_stocks) | set(stocks)):
                if old_stocks.get(t) != stocks.get(t):
                    diffs.append(f"stocks[{t}]: embedded={old_stocks.get(t)!r} "
                                 f"recomputed={stocks.get(t)!r}")
        if diffs:
            print(f"MISMATCH on {args.check_date} ({len(diffs)} diffs):")
            for d in diffs[:20]:
                print("  " + d)
            return 1
        print(f"EXACT MATCH on {args.check_date}: scan + {len(stocks)} stocks rows")
        return 0

    last_ts = pd.Timestamp(last_date)
    spy_dates = sorted(d for d in dfs["SPY"].index if d > last_ts)
    if not spy_dates:
        print("no new trading days since last scan — nothing to do")
        # Text step only: refresh the whipsaw paragraph and the date
        # strings from existing data. Non-blocking; a failure here never
        # changes the exit code.
        update_text_step(args.index, data)
        return 0
    print(f"new trading days to add: {spy_dates[0].date()} .. {spy_dates[-1].date()} "
          f"({len(spy_dates)} days)")
    new_scans = []
    for date in spy_dates:
        scan, stocks = compute_scan(dfs, meta, sectors, date)
        if scan is None:
            print(f"  {date.date()}: no SPY row, skipped")
            continue
        # Leaders = sectors with at least one trend-passing stock (max 11).
        # In a weak market whole sectors can have none, so a low leader
        # count is a real market signal, not bad data (2026-12-15: 9).
        # Only abort below 6, where a MOMO6 top-6 cannot be formed.
        if scan["universe"] < MIN_TICKERS or len(scan["leaders"]) < 6:
            print(f"  {date.date()}: validation failed "
                  f"(universe={scan['universe']}, leaders={len(scan['leaders'])})"
                  " — aborting, old scan untouched", file=sys.stderr)
            return 1
        data["scans"].append(scan)
        data["stocks"][scan["date"]] = stocks
        new_scans.append(scan)
        print(f"  {scan['date']}: gate={'OPEN' if scan['gate'] else 'SHUT'} "
              f"SPY {scan['spy']} vs 200d {scan['spy200']} "
              f"top6={scan['top6'] or scan['wouldBeTop6']}")
    if not new_scans:
        print("no scans added — nothing to do")
        update_text_step(args.index, data)
        return 0
    data["scans"].sort(key=lambda s: s["date"])
    write_data(args.index, args.data, data)
    # Text step runs AFTER scan data has landed, each part in its own
    # try/except. It can never return non-zero or abort the workflow.
    for name, ok in update_text_step(args.index, data).items():
        if ok:
            print(f"{name} updated")
    latest = new_scans[-1]
    print(f"wrote {len(new_scans)} new scan(s); latest {latest['date']}, "
          f"gate {'OPEN' if latest['gate'] else 'SHUT'}")
    if args.readme and os.path.exists(args.readme):
        with open(args.readme, encoding="utf-8") as f:
            readme = f.read()
        line = (f"Latest scan: {latest['date']}: "
                f"{'BUY THESE 6: ' + ', '.join(latest['top6']) if latest['top6'] else 'DO NOTHING'} "
                f"(SPY ${latest['spy']} vs 200-day ${latest['spy200']}).")
        readme, n = re.subn(r"^Latest scan:.*$", line, readme,
                            count=1, flags=re.M)
        if n == 1:
            with open(args.readme, "w", encoding="utf-8") as f:
                f.write(readme)
            print("README latest-scan line updated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
