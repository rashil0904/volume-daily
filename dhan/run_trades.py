"""
dhan/run_trades.py — 3-stage live trading via Dhan (independent of Zerodha)
============================================================================
Entry price : Dhan's own /charts/intraday Data API (pipeline/data_loader.py;
              migrated off Upstox 2026-09-24) — close of 15:20 candle, falls
              back to 15:19 if 15:20 isn't published yet.
Exit check  : Our own recorded entry fill price vs. current LTP from Dhan's
              /marketfeed/ltp (Stage 2) — pnl = (ltp - fill_price) * qty, computed
              directly rather than trusting Dhan's positions'
              unrealizedProfit field (same lesson learned on the Zerodha side:
              broker-side P&L fields can go stale same-day).
Orders      : Dhan API v2 (dhan/trade.py)
Positions   : results/positions_dhan_long.json + results/positions_dhan_short.json
              -- separate files (not one combined file with a "direction" field) so
              a same-day mirrored short can never block a fresh same-day long entry
              on the same symbol; see the "Positions JSON" section below for why.
              Independent from positions_zerodha_long.json/positions_zerodha_short.json.
              results/pending_short_verifications.json holds short-open order_ids
              whose confirmation poll gave up without a TRADED/REJECTED verdict --
              see _reconcile_pending_shorts.

Mirrors zerodha/run_trades_mtf.py's shape exactly: live per-symbol leverage
check before every entry -> product="MTF" when leverage is actually available
(>=2x), falls back to a resized product="CNC" buy (half the capital base)
otherwise. This is an INDEPENDENT capital pool and position file from the
Zerodha scripts -- same strategy signals, same schedule, separate broker,
separate money.

Usage:
    python dhan/run_trades.py --entry          [--capital AMOUNT] [--dry-run] [--date YYYY-MM-DD]
    python dhan/run_trades.py --exit-916       [--dry-run]
    python dhan/run_trades.py --exit-1159      [--dry-run]
    python dhan/run_trades.py --entry --symbol RELIANCE --capital 5000 --dry-run   (manual single-stock)
"""

import argparse
import csv
import json
import math
import os
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait as _wait_futures
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "pipeline"))

from dhan.auth import BASE_URL as _DHAN_BASE, get_session as _dhan_session
from dhan.trade import (buy, sell, place_order, order_status as _dhan_order_status,
                        cancel_order as _dhan_cancel_order, get_orders as _dhan_get_orders,
                        security_id, tick_size, RateLimiter)
from common.calc_utils import pick_reference_price, compute_allocation, compute_shares
import data_loader as _dl
import notify

# ── Config ─────────────────────────────────────────────────────────────────────

_IST          = ZoneInfo("Asia/Kolkata")
_BROKER       = "dhan"
_RESULTS_DIR  = _ROOT / "results"
_POS_FILE_LONG    = _RESULTS_DIR / "positions_dhan_long.json"
_POS_FILE_SHORT   = _RESULTS_DIR / "positions_dhan_short.json"
_PENDING_SHORT_FILE = _RESULTS_DIR / "pending_short_verifications.json"
_LOG_DIR      = _RESULTS_DIR / "trades"
TOTAL_CAPITAL = 1_000_000  # reduced from ₹11L, effective 2026-12-01

# ── Batched-concurrent execution for check_exit_916 / force_exit_1159 /
# _open_short / square_off_239 ──────────────────────────────────────────────
# Dhan's confirmed rate ceilings (separate budgets):
#   Order APIs (place/modify/cancel/status-check) : 10 req/sec
#   Data APIs  (historical/candle data)            :  5 req/sec
#   Quote APIs (/marketfeed/ltp|quote|ohlc)        :  1 req/sec, up to 1,000
#                                                     instruments per call
# MAX_ORDER_CALLS_PER_SECOND is kept below the confirmed Order-API ceiling of
# 10, not at the full 10 -- margin against the ceiling being an aggregate
# across every order call this process makes in that second (placements,
# status checks, cancels), not just the ones this file's chunking directly
# controls (dhan/trade.py's rate_limiter separately caps
# place_order()/cancel_order() at the SAME value already; this constant
# governs how many POSITIONS worth of concurrent order-flow -- exit sell,
# fill poll, and any short it triggers -- run_trades.py itself allows in
# flight at once, see run_entry_321's model pattern above this being adapted
# here with explicit chunk+sleep pacing instead of one flat unbounded pool).
# Raised from 5 to 7 on 2026-09-18 -- narrower margin (3/10 headroom left for
# concurrent status-check/cancel traffic, down from 5/10), a deliberate
# tradeoff for faster batches.
MAX_ORDER_CALLS_PER_SECOND = 7
BATCH_SLEEP_SECONDS        = 1.0
# Wave-based redesign (2026-08-27): check_exit_916/force_exit_1159/
# square_off_239 no longer run a position's full cancel->sell->short->
# target/SL sequence in one worker thread -- every position in a batch now
# performs the SAME action before any position in that batch moves to the
# next action (cancel-all, then sell-all; short-all; target/SL-all), so a
# concurrent Order-API burst is always homogeneous by call type, never a mix
# of e.g. one position's cancel landing alongside another's cover-target buy.
# Wave 1 cancels BEFORE selling (reverted 2026-08-28 -- a "sell first" version
# was tried and broke live: the broker's RMS rejects a new sell for the same
# shares a still-resting target order already committed, "you are trying to
# sell more than the quantity you currently hold" -- confirmed live on
# BOMDYEING/GKENERGY/RAMRAT's 11:59 force-exit, all 3 rejected twice and left
# open until manually cancelled+sold). Cancel-then-sell avoids that collision
# entirely since the target is gone before the new sell is even placed.
# SHORT_SETTLE_BUFFER_SECONDS is a ONE-TIME pause between the short-open wave
# and the target/stop-loss wave (not between every batch -- BATCH_SLEEP_SECONDS
# already covers that) giving the exchange a moment to register the new short
# before orders referencing it are placed.
SHORT_SETTLE_BUFFER_SECONDS = 2.5

# Quote APIs (/marketfeed/ltp, /marketfeed/quote) are rate-limited to 1
# req/sec (see the ceiling table above) -- a SEPARATE, much tighter budget
# than the Order API's, and NOT the same rate_limiter dhan/trade.py already
# enforces for buy/sell/place_order/cancel_order. Every quote-API call in
# this file (get_ltp, get_ltp_batch, _fetch_upper_circuit,
# _fetch_upper_circuit_batch) shares this ONE process-wide limiter, exactly
# the same "single shared instance, not one per call site" reasoning as
# dhan/trade.py's own rate_limiter. Confirmed live 2026-08-31: Wave 3's
# batched UC pre-fetch itself 429'd, so every worker fell back to
# _fetch_upper_circuit() concurrently -- 3 single-symbol calls at once
# against a 1/sec budget, 2 of them (FMGOETZE, SYNCOMF) 429'd too and were
# left without a stop-loss for over an hour. Not urgent enough to be worth
# racing -- serializing every quote call to true 1/sec removes the
# collision entirely instead of just hoping a flat delay dodges it.
#
# window_seconds=1.5, not the bare 1.0 default (2026-09-07): a strict 1.0s
# gap still isn't enough margin for Dhan's real server-side window --
# reproduced live with two single-symbol quote calls, spaced exactly 1.0s
# apart by this same limiter, and the second one still 429'd (nothing else
# was hitting the API at the time). 1.5s buys real headroom instead of
# racing the exact boundary. Paired with _quote_post()'s retry-with-backoff
# below so an occasional 429 that slips through still recovers instead of
# immediately leaving a short unprotected.
_quote_rate_limiter = RateLimiter(max_per_sec=1, window_seconds=1.5)

_QUOTE_MAX_RETRIES    = 2     # extra attempts after the first, only on a 429
_QUOTE_RETRY_BACKOFF  = 2.0   # seconds; doubles after each retry


def _quote_post(session, url: str, payload: dict):
    """POST to a Quote-API endpoint (/marketfeed/ltp or /marketfeed/quote),
    serialized through _quote_rate_limiter and retried with backoff on a
    429. Confirmed live 2026-09-07 that a 429 here is transient, not a sign
    the caller is doing anything wrong (see _quote_rate_limiter's comment
    above) -- worth a couple of backed-off retries before the caller's own
    except-branch gives up and (for the circuit fetch) leaves a short
    unprotected. Raises (via raise_for_status) if every attempt fails."""
    backoff = _QUOTE_RETRY_BACKOFF
    for attempt in range(_QUOTE_MAX_RETRIES + 1):
        _quote_rate_limiter.acquire()
        resp = session.post(url, json=payload, timeout=15)
        if resp.status_code == 429 and attempt < _QUOTE_MAX_RETRIES:
            print(f"[dhan]   quote API 429 (attempt {attempt + 1}/{_QUOTE_MAX_RETRIES + 1}) "
                  f"-- backing off {backoff:.0f}s before retrying.")
            time.sleep(backoff)
            backoff *= 2
            continue
        resp.raise_for_status()
        return resp

_env = _ROOT / "pipeline" / ".env"
if _env.exists():
    for _ln in _env.read_text().splitlines():
        _ln = _ln.strip()
        if _ln and not _ln.startswith("#") and "=" in _ln:
            _k, _, _v = _ln.partition("=")
            os.environ.setdefault(_k.strip(), _v.strip())

def get_reference_price(symbol: str) -> tuple[float, int]:
    """Same reference-candle logic as the Zerodha scripts: close of 15:20 1-min
    candle, falling back to 15:19, then whichever candle at/before 15:20 is
    actually the most recent available. securityId resolution now happens
    inside data_loader.py itself (dhan.trade.security_id, thread-safe as of
    2026-09-24) -- this used to go through a separate, thread-unsafe
    Upstox-instrument-CSV cache here (_ikey()) that silently skipped symbols
    under concurrent calls from _prefetch_ref_prices(); that whole layer is
    retired, not patched."""
    matched        = [{"symbol": symbol}]
    candles_by_sym = _dl.load_candles(matched, interval="1minute", mode="intraday")
    candles        = candles_by_sym.get(symbol, [])
    try:
        return pick_reference_price(candles, 1520, 1519)
    except ValueError:
        raise ValueError(
            f"[dhan] No candle data at all for {symbol} up to 15:20 "
            f"({len(candles)} candles). Run after 15:21 IST."
        )


def _prefetch_ref_prices(symbols: list[str]) -> dict[str, object]:
    """Fetches every symbol's reference price CONCURRENTLY rather than one
    at a time -- each get_reference_price() call is an independent 1-min-
    candle fetch (own securityId, own request) with no shared state between
    symbols, so there's nothing to serialize; the shared
    data_loader._candle_rate_limiter (4 req/sec, since the 2026-09-24
    Upstox->Dhan migration) is what keeps aggregate throughput correct
    across however many of these run concurrently. Confirmed live
    2026-09-23: run_entry_limit's own sizing loop calling this sequentially
    for a --symbols subset took ~8s for just 4 symbols (each candle fetch's
    per-call throttle plus real network latency, stacked one after another)
    before the FIRST order could even be placed. Running them concurrently
    collapses that to roughly one symbol's latency instead of N of them --
    the same already-proven-safe pattern data_loader.py itself uses for
    multi-symbol intraday fetches (up to 5 concurrent workers).

    Returns sym -> (ref, ref_hhmm) on success, or sym -> the raised
    Exception on failure, so the caller can reproduce the exact same
    per-symbol SKIP message the old sequential loop gave -- this function
    only changes WHEN each fetch happens, never what a caller sees from
    it. margin-check calls are deliberately NOT parallelized here (kept
    sequential in the caller) -- unlike this candle-fetch endpoint,
    concurrent calls to Dhan's own /margincalculator have no prior
    confirmed-safe precedent in this codebase."""
    results: dict[str, object] = {}
    if not symbols:
        return results
    with ThreadPoolExecutor(max_workers=len(symbols)) as ex:
        futures = {ex.submit(get_reference_price, sym): sym for sym in symbols}
        for fut, sym in futures.items():
            try:
                results[sym] = fut.result()
            except Exception as exc:
                results[sym] = exc
    return results


# ── Trade list (same file, same parsing as zerodha/) ──────────────────────────

def _load_symbols(trade_date: date) -> list[str]:
    path = _RESULTS_DIR / "trades" / f"trade_list_{trade_date.isoformat()}.csv"
    if not path.exists():
        sys.exit(f"[dhan] No trade list: {path}")
    with open(path, newline="") as f:
        return [r["symbol"].strip().upper() for r in csv.DictReader(f)]


def _load_return_pct_map(trade_date: date) -> dict[str, float]:
    """symbol -> return_pct off trade_list_<date>.csv's return_pct column
    (added alongside symbol/shares/ref_price -- see pipeline/main.py's
    FIELDNAMES). Independent read from _load_symbols -- same file, different
    column -- kept separate so _load_symbols' existing callers (which only
    ever wanted the symbol list) are untouched. A missing/unparsable value
    is OMITTED from the map rather than defaulted to 0.0, so a lookup miss
    unambiguously means "no return_pct for this symbol" (-> caller skips
    the symbol entirely, no bucket can be assigned), never "0.0, which
    happens to round into '5-10' via the classifier's defensive floor"."""
    path = _RESULTS_DIR / "trades" / f"trade_list_{trade_date.isoformat()}.csv"
    if not path.exists():
        sys.exit(f"[dhan] No trade list: {path}")
    out: dict[str, float] = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            raw = (r.get("return_pct") or "").strip()
            if raw:
                try:
                    out[r["symbol"].strip().upper()] = float(raw)
                except ValueError:
                    pass
    return out


def _full_signal_count(trade_date: date) -> int:
    """The day's FULL signal count, straight off trade_list_<date>.csv's row
    count -- the single source of truth both run_entry_321 and
    run_entry_limit() must divide capital by, regardless of which subset of
    symbols either invocation was actually handed (a --symbols subset, or a
    partial list after already-entered dedup). trade_list_<date>.csv is
    written once, atomically, by pipeline/main.py and never modified after
    (confirmed: only pipeline/main.py writes it; notify.py and _load_symbols
    only read it) -- so its row count is stable for the whole day and needs
    no separate sidecar file to duplicate it. Loud failure, not a silent
    fallback to len(whatever local list this caller built) -- that silent
    fallback is exactly the sizing bug this replaces."""
    path = _RESULTS_DIR / "trades" / f"trade_list_{trade_date.isoformat()}.csv"
    if not path.exists():
        sys.exit(f"[dhan] No trade list: {path} — cannot determine the day's "
                  f"full signal count for allocation sizing.")
    with open(path, newline="") as f:
        return sum(1 for _ in csv.DictReader(f))


def _ts() -> str:
    return datetime.now(_IST).isoformat()


# ── Entry staging — hold until exactly 15:21:00 IST before firing, same as
# zerodha/trade.py's stage_entry_orders() ──────────────────────────────────────

_LTP_FETCH_AT = (15, 20, 57)   # wall-clock (H, M, S) IST -- fresh LTP fetched here
_FIRE_AT      = (15, 21, 0)    # wall-clock (H, M, S) IST -- orders fire exactly here

def _seconds_until(hh: int, mm: int, ss: int, now: datetime | None = None) -> float:
    now    = now or datetime.now(_IST)
    target = now.replace(hour=hh, minute=mm, second=ss, microsecond=0)
    if target < now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


# ── Exit-stage staging holds (check_exit_916 / force_exit_1159 /
# square_off_239) -- same _seconds_until mechanism as run_entry_321's own
# staging hold above, reused as-is, not reimplemented. Each stage's cron now
# fires one minute earlier than its actual decision point, giving runway for
# two pinned wall-clock instants instead of running prep + price-dependent
# work back-to-back at whatever moment cron happened to invoke the process:
#   :50 -- prep-check: load positions, GET /orders snapshot, UC-cache read --
#          none of this is price-dependent, safe to resolve up to 10s early.
#   :00 -- fire: fresh LTP fetch, then the actual decision/sell/cover logic.
# The 10s gap is deliberate slack for a slow GET /orders call on a bad-network
# day -- see _hold_until's own docstring for what happens if prep still runs
# past the fire point despite that buffer.
# 2026-09-26 user decision, legacy fallback removed 2026-09-27: bucket each
# long by its entry signal's own return_pct (the gap-up % that made it a
# signal in the first place -- see pipeline/signal_engine.py's return_pct,
# fixed at SIGNAL-SELECTION time, never recomputed at exit) and give each
# bucket its own 3-stage exit schedule. Every position (trade-list entry via
# run_entry_321/run_entry_limit, or a manual --symbol entry with --bucket
# given explicitly) is guaranteed one of these 3 real buckets -- there is no
# fallback/default bucket.
RETURN_BUCKETS: dict[str, dict[str, tuple[int, int, int]]] = {
    "5-10": {
        "exit_916_prep":  (9, 15, 50),  "exit_916_fire":  (9, 16, 0),
        "exit_1159_prep": (10, 17, 50), "exit_1159_fire": (10, 18, 0),
        "squareoff_prep": (14, 28, 50), "squareoff_fire": (14, 29, 0),
    },
    "10-15": {
        "exit_916_prep":  (9, 17, 50),  "exit_916_fire":  (9, 18, 0),
        "exit_1159_prep": (11, 58, 50), "exit_1159_fire": (11, 59, 0),
        "squareoff_prep": (14, 56, 50), "squareoff_fire": (14, 57, 0),
    },
    "15-20": {
        "exit_916_prep":  (9, 43, 50),  "exit_916_fire":  (9, 44, 0),
        "exit_1159_prep": (11, 40, 50), "exit_1159_fire": (11, 41, 0),
        "squareoff_prep": (14, 39, 50), "squareoff_fire": (14, 40, 0),
    },
}


def _return_bucket_for_pct(return_pct: float) -> str:
    """Classifies a signal's return_pct into one of RETURN_BUCKETS' three
    live-schedule buckets (never "legacy" -- that's a distinct concept, no
    return_pct recorded at all, assigned by the caller instead). Ranges are
    5.00-10.00 / 10.01-15.00 / 15.01-20.00+ -- i.e. each bucket's LOWER
    bound is exclusive of the previous bucket's top: exactly 10.0 ->
    "5-10" (not "10-15"), exactly 15.0 -> "10-15" (not "15-20"). Anything
    above 20.0 also folds into "15-20" (no separate "20+" bucket exists,
    per user decision). A value below 5.0 should be unreachable --
    pipeline/signal_engine.py's RETURN_THRESHOLD=5.0 already filters these
    out before a signal ever reaches trade_list.csv (the same floor that
    makes the "5-10" bucket's own lower bound a non-issue) -- but is
    defensively folded into "5-10" with a loud print rather than raised, so
    a threshold-config drift elsewhere can't silently vanish a position
    from every exit sweep."""
    if return_pct < 5.0:
        print(f"[dhan]   !! return_pct {return_pct:.2f}% below the expected "
              f"5% floor -- bucketing into '5-10' defensively.")
    if return_pct <= 10.0:
        return "5-10"
    if return_pct <= 15.0:
        return "10-15"
    return "15-20"


def _hold_until(hh: int, mm: int, ss: int, label: str) -> None:
    """Sleeps until exactly hh:mm:ss IST, via the same _seconds_until(...)
    math as run_entry_321's own staging hold -- reused, not reinvented.
    Same "don't wait more than a minute" guard as run_entry_321 (a call more
    than 60s ahead of its target means this was invoked well outside its
    normal window, not a normal mid-window call -- e.g. a manual/late run).

    UNLIKE run_entry_321's hold (which silently skips a wait that's already
    zero or negative), this logs an explicit warning when the target instant
    has already passed -- a slow GET /orders call eating into the :50->:00
    buffer should leave a visible trace that the fire point was hit late,
    not silently fire later than intended with no record of why."""
    hold_s = _seconds_until(hh, mm, ss)
    if hold_s > 60:
        return
    if hold_s <= 0:
        print(f"[dhan]   !! {label} target {hh:02d}:{mm:02d}:{ss:02d} IST already passed "
              f"({-hold_s:.3f}s late) — prep ran long this run, firing immediately "
              f"instead of waiting.")
        return
    print(f"[dhan]   holding {hold_s:.3f}s until {hh:02d}:{mm:02d}:{ss:02d} IST ({label})…")
    time.sleep(hold_s)


# ── run_entry_limit --symbols / run_entry_321 hand-off markers ────────────────
# run_entry_limit(), when invoked in --symbols subset mode, claims a subset of
# today's signals and writes its own fills to positions_dhan_long.json some
# time before run_entry_321's 15:21:00 fire. run_entry_321 reads that same
# file for its already-entered dedup right at cron start (~15:20:00) --
# BEFORE its own 15:20:57/15:21:00 staging holds -- so a slow --symbols sweep
# could still be writing positions when run_entry_321 reads them. These two
# markers close that race: "started" records that a --symbols invocation is
# in flight for the day at all (so a normal day with no --entry-limit run
# never waits on a marker nobody was ever going to write), "done" records
# that its fills are safely persisted. Both are only written by --symbols
# mode -- full-list --entry-limit and single---symbol manual mode are
# unaffected (full-list mode already deliberately leaves 0-fill symbols
# unrecorded for run_entry_321 to retry as its safety net -- no marker needed
# there, that overlap is by design, see run_entry_limit's own docstring).
_ENTRY_LIMIT_MARKER_DEADLINE = (15, 21, 30)   # wall-clock (H, M, S) IST -- bounded wait cutoff


def _entry_limit_started_flag_path(trade_date: date) -> Path:
    return _RESULTS_DIR / "trades" / f"entry_limit_started_{trade_date.isoformat()}.flag"


def _entry_limit_done_flag_path(trade_date: date) -> Path:
    return _RESULTS_DIR / "trades" / f"entry_limit_done_{trade_date.isoformat()}.flag"


def _wait_for_entry_limit_marker(trade_date: date, *, _now_fn=None, _sleep_fn=None) -> None:
    """No-op (single Path.exists() check, no behavior/timing change) unless
    today's entry_limit_started flag exists -- i.e. unless a run_entry_limit
    --symbols invocation was actually expected for trade_date. If it exists
    but entry_limit_done doesn't yet, polls until it appears or until
    _ENTRY_LIMIT_MARKER_DEADLINE (15:21:30 IST) passes, whichever is first --
    logs a loud alert and returns (never raises, never hangs past the
    deadline) if the deadline is hit first.

    _now_fn/_sleep_fn are injection points for tests only (default to real
    datetime.now(_IST)/time.sleep) -- lets a test exercise the real
    poll-then-timeout logic against a fake clock instead of either mocking
    this function into a no-op (which would test nothing) or sleeping for
    real wall-clock seconds."""
    now_fn   = _now_fn or (lambda: datetime.now(_IST))
    sleep_fn = _sleep_fn or time.sleep

    started_path = _entry_limit_started_flag_path(trade_date)
    if not started_path.exists():
        return  # no --symbols invocation was expected today -- normal day, no-op

    done_path = _entry_limit_done_flag_path(trade_date)
    if done_path.exists():
        return  # already finished before we even checked

    print(f"[dhan]   {started_path.name} found — a run_entry_limit --symbols "
          f"invocation is in flight for {trade_date}. Waiting for "
          f"{done_path.name} before reading positions (deadline "
          f"{_ENTRY_LIMIT_MARKER_DEADLINE[0]:02d}:{_ENTRY_LIMIT_MARKER_DEADLINE[1]:02d}:"
          f"{_ENTRY_LIMIT_MARKER_DEADLINE[2]:02d} IST)…")

    while True:
        if done_path.exists():
            print(f"[dhan]   {done_path.name} found — proceeding.")
            return

        now = now_fn()
        deadline = now.replace(hour=_ENTRY_LIMIT_MARKER_DEADLINE[0],
                               minute=_ENTRY_LIMIT_MARKER_DEADLINE[1],
                               second=_ENTRY_LIMIT_MARKER_DEADLINE[2], microsecond=0)
        remaining = (deadline - now).total_seconds()
        if remaining <= 0:
            print(f"[dhan]   !! ALERT: {done_path.name} never appeared by "
                  f"{_ENTRY_LIMIT_MARKER_DEADLINE[0]:02d}:{_ENTRY_LIMIT_MARKER_DEADLINE[1]:02d}:"
                  f"{_ENTRY_LIMIT_MARKER_DEADLINE[2]:02d} IST — run_entry_limit --symbols may "
                  f"have hung, crashed, or is still running. Proceeding with run_entry_321 "
                  f"anyway; check {started_path} for which symbols it claimed and verify no "
                  f"double-entry occurred on them.")
            return

        sleep_fn(min(1.0, remaining))


# ── Order fill polling ─────────────────────────────────────────────────────────

class OrderRejected(RuntimeError):
    """Order genuinely did not fill (REJECTED/CANCELLED)."""


def _poll_fill(order_id: str, retries: int = 12, delay: float = 1.0) -> tuple[float, int]:
    # Check immediately on the first attempt -- only sleep before retries 2+.
    # By the time an order_id comes back from the broker, the order has
    # already been sitting there for the round-trip of the placement call
    # itself, so an immediate first check isn't a wasted no-op; sleeping
    # BEFORE it (the old behavior) just threw away a full second on every
    # single order, entry or exit, for no benefit. retries stays at 12 --
    # only the pointless first sleep is removed (worst-case wait drops from
    # ~12s to ~11s of actual sleeping, same number of status checks).
    for attempt in range(retries):
        if attempt > 0:
            time.sleep(delay)
        try:
            o      = _dhan_order_status(order_id)
            status = (o.get("orderStatus") or "").upper()
            if status == "TRADED":
                return float(o.get("averageTradedPrice") or 0), int(o.get("filledQty") or 0)
            if status in ("REJECTED", "CANCELLED", "EXPIRED"):
                raise OrderRejected(f"Order {order_id} {status}: {o.get('omsErrorDescription', '')}")
        except OrderRejected:
            raise
        except Exception:
            pass
    raise RuntimeError(f"Order {order_id} did not fill within {int(retries * delay)}s")


def _poll_fill_safe(order_id: str) -> tuple[float, int]:
    """A genuine poll timeout (order still PENDING after every retry -- not
    confirmed TRADED, not confirmed REJECTED) means the order's real fate is
    UNKNOWN: it may still be resting, may fill later, or may already have
    filled without this process seeing it. Previously this fell back to a
    caller-supplied (fallback_price, fallback_qty) as if it were a real
    fill -- confirmed live 2026-09-25 that this fabricates a position from a
    guess: a FRONTSP mirrored-short entry that never actually filled got
    logged as "SHORT OPENED" at a pre-order LTP, producing a fictional entry
    price and P&L in positions_dhan_short.json (the real order sat PENDING
    for ~36 minutes before eventually being cancelled). Treated identically
    to a confirmed rejection now -- returns (0, 0) so every caller's
    existing "eq == 0 -> NOT FILLED, manual review required" path catches
    it, same as it always has for a real rejection. The message stays
    distinct from a rejection's, though: unlike REJECTED/CANCELLED, this
    order's true state is still genuinely unconfirmed and needs a human to
    check Dhan directly, not just a routine skip."""
    try:
        return _poll_fill(order_id)
    except OrderRejected as exc:
        print(f"[dhan]   ORDER REJECTED — {exc}")
        return 0.0, 0
    except Exception as exc:
        print(f"[dhan]   !! POLL TIMEOUT (order status unknown -- NOT confirmed filled or "
              f"rejected) — {exc}. Treating as not-filled rather than guessing a fill -- "
              f"CHECK DHAN MANUALLY, this order may still be live or may have filled late.")
        return 0.0, 0


# WS-first fill confirmation -- PERMANENT as of 2026-09-18. Started as a
# time-boxed trial (2026-09-09 through 2026-09-13 IST) that was left to
# auto-revert to plain _poll_fill_safe after that date; the trial's own
# [WS_VALIDATION] shadow-logging (dhan/order_update_feed.py) kept running
# independently the whole time regardless, and by 2026-09-18 showed
# Dhan's real-time Order Update feed confirmed EVERY one of 66/66 compared
# fills before REST polling did (avg ~0.9s lead, up to ~5s) -- made
# permanent on that data rather than extending the trial further. This only
# ever tries to SAVE that time, never to replace _poll_fill_safe's own
# correctness: every path below that doesn't get an explicit WS-confirmed
# TRADED within _WS_FIRST_TIMEOUT seconds falls straight through to the
# exact same _poll_fill_safe() call the validation data was timing against,
# so a disconnected/stale/empty feed can only ever cost a few wasted 0.15s
# checks -- it can never produce a wrong fill price/qty or a worse outcome
# than not having this at all.
_WS_FIRST_TIMEOUT       = 3.0
_WS_FIRST_POLL_INTERVAL = 0.15

# WAVE1_TIMING instrumentation -- added 2026-09-27, LOGGING-ONLY, to validate
# (or refute) a hypothesis raised by a real ~5.5s gap observed between Wave 1
# (exit sell) and Wave 2 (mirrored short-open) confirmations: that N
# concurrent _poll_fill_ws_first threads independently re-reading/re-parsing
# the same order_update_cache.json file every _WS_FIRST_POLL_INTERVAL ticks
# in lockstep pushes at least one thread's confirmation close to the full
# _WS_FIRST_TIMEOUT, even when the real fill was written to disk within
# milliseconds. This purely times the EXISTING call pattern (same reads,
# same sleep, same WS-first-then-REST-fallback order, same retry counts) --
# it changes no return value and no control flow. _wave1_timing_inflight is
# a simple concurrent-caller counter (not a literal "Wave 1" marker -- this
# same instrumentation fires for every _poll_fill_ws_first call site: Wave 1
# exit sells, Wave 2 short-opens, square_off_239's force-covers, and
# run_entry_limit's cutoff sweep): whichever call happens to bring it back
# to 0 is, by construction, the last of whatever concurrent batch was
# in-flight, so it flushes and prints that batch's aggregate summary. A
# fully sequential caller (e.g. run_entry_limit polling one symbol at a
# time) still gets a real n=1 "batch" summary every call -- no batch is too
# small to log.
_wave1_timing_lock     = threading.Lock()
_wave1_timing_inflight = 0
_wave1_timing_records: list[dict] = []


def _emit_wave1_timing_batch_summary() -> None:
    """Prints one WAVE1_TIMING batch summary line for whatever's accumulated
    in _wave1_timing_records, then clears it for the next batch. Must be
    called with _wave1_timing_lock already held (see _poll_fill_ws_first) --
    not thread-safe on its own. cumulative_read_s vs wall_s is the key
    parallelism-loss signal: if wall_s is much bigger than cumulative_read_s
    PLUS the expected total sleep time, something other than sleeping or
    reading is eating the difference (e.g. GIL contention delaying threads
    waking from time.sleep(), or delaying the read call itself)."""
    records = _wave1_timing_records
    if not records:
        return
    n                 = len(records)
    totals            = [r["total_elapsed_s"] for r in records]
    over_half_timeout = sum(1 for r in records if r["ws_elapsed_s"] > _WS_FIRST_TIMEOUT * 0.5)
    cumulative_read_s = sum(r["read_total_ms"] for r in records) / 1000.0
    batch_start       = min(r["poll_start"] for r in records)
    wall_s            = max(r["poll_start"] + r["total_elapsed_s"] for r in records) - batch_start

    print(f"[dhan]   WAVE1_TIMING batch n={n} "
          f"min_s={min(totals):.3f} max_s={max(totals):.3f} "
          f"mean_s={statistics.mean(totals):.3f} median_s={statistics.median(totals):.3f} "
          f"over_50pct_timeout={over_half_timeout}/{n} "
          f"cumulative_read_s={cumulative_read_s:.3f} wall_s={wall_s:.3f}")

    records.clear()


def _poll_fill_ws_first(order_id: str, fallback_price: float, fallback_qty: int) -> tuple[float, int]:
    """Drop-in replacement for _poll_fill_safe at exit/short-open/cover call
    sites. Checks dhan/order_update_feed.py's FileBackedOrderCache (the
    on-disk snapshot of the REAL WebSocket connection that lives in the
    separate, long-running live_monitor.py process -- see that module's own
    docstring on why this process can't reach live_monitor's in-memory
    cache directly) once every _WS_FIRST_POLL_INTERVAL seconds, for up to
    _WS_FIRST_TIMEOUT seconds.

    Only a WS-observed TRADED short-circuits the REST path -- a WS-observed
    REJECTED/CANCELLED/EXPIRED breaks out of the wait early (no point
    burning the rest of the timeout) but still defers to _poll_fill_safe for
    the actual return value/rejection message, so rejection-handling
    behavior is byte-for-byte unchanged from the pure-REST path. Any other
    outcome (no cache entry yet, ambiguous status, cache file missing/stale)
    falls through to _poll_fill_safe exactly as if this function didn't
    exist.

    WAVE1_TIMING: this call is instrumented (logging-only, see the module
    note above _wave1_timing_lock) to time each cache read/parse and the
    overall confirmation path -- purely observational, no effect on the
    return value or the logic above."""
    global _wave1_timing_inflight

    poll_start  = time.monotonic()
    thread_name = threading.current_thread().name
    with _wave1_timing_lock:
        _wave1_timing_inflight += 1

    attempt_num: int = 0
    attempt_read_ms: list[float] = []

    from dhan.order_update_feed import FileBackedOrderCache
    cache = FileBackedOrderCache()
    deadline = time.monotonic() + _WS_FIRST_TIMEOUT
    result: tuple[float, int] | None = None
    outcome = "ws_timeout"   # overwritten below if resolved a different way
    while time.monotonic() < deadline:
        attempt_num += 1
        _read_t0 = time.monotonic()
        entry = cache.get_cached(order_id)
        _read_ms = (time.monotonic() - _read_t0) * 1000.0
        attempt_read_ms.append(_read_ms)
        print(f"[dhan]   WAVE1_TIMING attempt order_id={order_id} thread={thread_name} "
              f"n={attempt_num} read_ms={_read_ms:.2f}")
        if entry is not None:
            status = (entry.get("status") or "").upper()
            if status == "TRADED":
                price = float(entry.get("avg_price") or fallback_price)
                qty   = int(entry.get("filled_qty") or fallback_qty)
                print(f"[dhan]   WS-FIRST: {order_id} confirmed via websocket "
                      f"(avg_price={price}, filled_qty={qty}) — skipping REST poll.")
                outcome = "ws_traded"
                result = (price, qty)
                break
            if status in ("REJECTED", "CANCELLED", "EXPIRED"):
                outcome = "ws_terminal_early_break"
                break
        time.sleep(_WS_FIRST_POLL_INTERVAL)

    ws_elapsed_s = time.monotonic() - poll_start

    rest_elapsed_s = 0.0
    path = "ws"
    if result is None:
        path = "rest"
        _rest_t0 = time.monotonic()
        result = _poll_fill_safe(order_id)
        rest_elapsed_s = time.monotonic() - _rest_t0

    total_elapsed_s = ws_elapsed_s + rest_elapsed_s
    read_total_ms   = sum(attempt_read_ms)
    read_avg_ms     = (read_total_ms / len(attempt_read_ms)) if attempt_read_ms else 0.0
    # Every attempt sleeps _WS_FIRST_POLL_INTERVAL afterward EXCEPT the one
    # that breaks the loop (ws_traded/ws_terminal_early_break) -- a plain
    # ws_timeout exhausts every attempt's sleep, never breaking early.
    n_sleeps         = attempt_num - (0 if outcome == "ws_timeout" else 1)
    expected_sleep_s = n_sleeps * _WS_FIRST_POLL_INTERVAL
    unaccounted_s    = max(0.0, ws_elapsed_s - (read_total_ms / 1000.0) - expected_sleep_s)
    pct_of_timeout   = (ws_elapsed_s / _WS_FIRST_TIMEOUT) * 100.0

    print(f"[dhan]   WAVE1_TIMING order order_id={order_id} thread={thread_name} "
          f"path={path} outcome={outcome} n_attempts={attempt_num} "
          f"read_total_ms={read_total_ms:.2f} read_avg_ms={read_avg_ms:.2f} "
          f"ws_elapsed_s={ws_elapsed_s:.3f} ({pct_of_timeout:.0f}% of {_WS_FIRST_TIMEOUT:.1f}s budget) "
          f"unaccounted_s={unaccounted_s:.3f} rest_elapsed_s={rest_elapsed_s:.3f} "
          f"total_s={total_elapsed_s:.3f}")

    record = {
        "order_id": order_id, "thread": thread_name, "path": path,
        "outcome": outcome, "n_attempts": attempt_num,
        "read_total_ms": read_total_ms, "ws_elapsed_s": ws_elapsed_s,
        "rest_elapsed_s": rest_elapsed_s, "total_elapsed_s": total_elapsed_s,
        "poll_start": poll_start,
    }
    with _wave1_timing_lock:
        _wave1_timing_records.append(record)
        _wave1_timing_inflight -= 1
        if _wave1_timing_inflight == 0:
            _emit_wave1_timing_batch_summary()

    return result


def _sell_margin_safe(sym: str, exch: str, qty: int, price: float, product: str,
                      dry_run: bool, order_type: str = "LIMIT") -> str:
    """Places a SELL order; retries once if the broker rejects it for a
    specific, confirmed-live settlement/pledge-ledger lag -- NOT on any
    rejection (a genuine circuit-limit or other rejection would fail
    identically on retry too, so retrying there just burns another order for
    nothing). Two confirmed patterns share the same root cause -- a
    reporting API (/positions, /holdings) already shows the full quantity,
    but the broker's real-time RMS eligibility check for that SPECIFIC
    product hasn't caught up yet -- but they need DIFFERENT remedies:

      - product == "MARGIN" (T+5): "Sell orders under T+5 are permitted only
        against existing T+5 buy positions. No eligible T+5 quantity found"
        -- confirmed live 2026-08-24 (KLBRENG-B/WELSPLSOL). Retries almost
        immediately as CNC -- CNC sells against plain settled DEMAT holdings
        and sidesteps the T+5-specific eligibility check entirely.

      - product == "MTF": "...You are trying to sell more than the quantity
        you currently hold" -- confirmed live 2026-08-25 (OPTIEMUS, bought
        the previous session, sold at 9:16am the next morning). UNLIKE the
        T+5 case, a CNC retry does NOT fix this -- the shares are pledged as
        collateral for the MTF loan itself, so the block sits at the
        depository/pledge level, not a product-routing quirk; CNC would hit
        the exact same pledge block and fail identically (confirmed by
        reasoning through the mechanism, not just guessed). The only thing
        that actually resolved it live was waiting for the pledge-linkage
        reconciliation with CDSL/NSDL to finish, then retrying at the SAME
        product -- a manual retry as plain MTF, a few minutes later,
        succeeded on its own. So this retries as MTF again, not CNC, after a
        30s wait -- long enough to give the reconciliation a real chance,
        short enough not to badly stall every OTHER symbol still waiting in
        the same exit-check loop (this call blocks synchronously). NOT
        guaranteed to succeed -- the real case took ~4 minutes wall-clock to
        clear -- if this retry is ALSO rejected, its order_id is returned
        as-is; the caller's normal fill-confirmation polling correctly
        reports it as not filled, and the position is picked up again,
        unconditionally, by the 11:59am force exit -- the real safety net
        for whatever this 30s retry doesn't catch.

      - product == "CNC": the SAME "...You are trying to sell more than the
        quantity you currently hold" text, confirmed live 2026-09-08 (RML's
        9:15am target sell -- entered CNC the prior afternoon at 15:27,
        rejected the next morning). No pledge is involved for a plain CNC
        holding, so this is the T+1 settlement/reporting-lag version of the
        same root cause rather than the pledge-linkage one: the position was
        bought too recently for Dhan's real-time RMS holdings check to have
        caught up yet. Retries as CNC again after the same 30s wait, for the
        same reason the MTF branch doesn't switch products -- there's no
        other product this could route through anyway (a genuine CNC
        holding, not MTF-collateralized), so waiting for the same account
        to self-reconcile is the only lever available.

    Gated on the SPECIFIC rejection text for MTF/CNC (unlike MARGIN, which
    retries on any REJECTED/CANCELLED) -- a sell can also legitimately fail
    for unrelated reasons (e.g. a circuit-limit breach), and blindly
    retrying THOSE would be pointless and could mask a real issue.

    Returns the order_id actually used (original, or the retry's). Not used
    for INTRADAY sells -- no known ledger-lag quirk there (same-day
    positions were never subject to a settlement/pledge lag in the first
    place), and a blind retry could mask a real problem."""
    order_id = sell(sym, exch, qty, order_type=order_type, price=price,
                    product=product, dry_run=dry_run)
    if dry_run or product not in ("MARGIN", "MTF", "CNC"):
        return order_id
    time.sleep(2)
    try:
        o      = _dhan_order_status(order_id)
        status = (o.get("orderStatus") or "").upper()
    except Exception:
        return order_id

    if product == "MARGIN" and status in ("REJECTED", "CANCELLED"):
        print(f"[dhan]   MARGIN SELL REJECTED — retrying as CNC.")
        return sell(sym, exch, qty, order_type=order_type, price=price,
                   product="CNC", dry_run=dry_run)

    if product in ("MTF", "CNC") and status in ("REJECTED", "CANCELLED"):
        reason = (o.get("omsErrorDescription") or "").lower()
        if "trying to sell more than" in reason:
            lag_kind = "pledge-ledger lag" if product == "MTF" else "settlement lag"
            print(f"[dhan]   {product} SELL REJECTED ({lag_kind}) — waiting 30s "
                  f"then retrying as {product} again.")
            time.sleep(30)
            retry_id = sell(sym, exch, qty, order_type=order_type, price=price,
                            product=product, dry_run=dry_run)
            if product != "CNC":
                return retry_id

            # CNC-only third attempt: confirmed live 2026-09-25 (RAYMONDREL)
            # that the settlement-lag theory above doesn't always hold. Two
            # separate CNC retries (the 9:16am exit, then the 11:59am
            # force-exit, ~2h45m apart) both failed with the identical
            # "trying to sell more than you hold" rejection, while a plain
            # MTF sell for the SAME shares filled immediately the moment it
            # was tried manually. Most likely explanation: an MTF-active
            # account's overnight pledge/margin netting can silently
            # reclassify a same-day CNC buy's shares into the MTF pledge
            # pool by the next session, even though the original BUY order
            # was placed and filled as CNC -- by then the position genuinely
            # isn't CNC-sellable anymore, and no amount of waiting fixes
            # that. Only tried after the CNC-retry-after-wait ALSO fails
            # (not on the first rejection), so the original settlement-lag
            # case this function was built for still gets its documented,
            # previously-proven-live remedy first.
            time.sleep(2)
            try:
                ro      = _dhan_order_status(retry_id)
                rstatus = (ro.get("orderStatus") or "").upper()
            except Exception:
                return retry_id
            if rstatus in ("REJECTED", "CANCELLED"):
                rreason = (ro.get("omsErrorDescription") or "").lower()
                if "trying to sell more than" in rreason:
                    print(f"[dhan]   CNC retry ALSO REJECTED (same reason) — "
                          f"trying MTF once before giving up.")
                    return sell(sym, exch, qty, order_type=order_type, price=price,
                               product="MTF", dry_run=dry_run)
            return retry_id

    return order_id


def _poll_fill_strict(order_id: str) -> tuple[float, int, bool, str]:
    """Like _poll_fill_safe, but never guesses on an unconfirmed timeout --
    only a genuine broker-confirmed TRADED status counts as filled. Used for
    ENTRIES only: a MARKET order stuck PENDING with no matching liquidity
    (e.g. a circuit-locked stock) must never get written to
    positions_dhan_long.json as a phantom fill just because the poll gave up
    waiting (see STYLEBAAZA,
    2026-08-14 -- an order that sat PENDING for the full 12s poll window on a
    circuit-locked stock got recorded as filled at the reference price/qty,
    when nothing had actually traded). Returns (0.0, 0, rejected, reason) for
    BOTH a genuine rejection and an unconfirmed timeout -- either way,
    nothing gets recorded -- but callers that need to tell the two apart
    (e.g. an MTF-ineligibility retry, which must NOT fire on a plain
    no-liquidity timeout, NOR on a genuine rejection for an unrelated reason
    like a circuit-limit breach -- see the reason string) can check the
    third element: True only for a genuine broker-confirmed
    REJECTED/CANCELLED/EXPIRED, False for an unconfirmed timeout.

    An unconfirmed timeout is NOT left ambiguous at the broker anymore --
    see the except Exception branch below. Confirmed live 2026-09-28
    (RSYSTEMS): run_entry_limit's cutoff-sweep MARKET order sat unconfirmed
    for the full poll window on a stock queued at its upper circuit (slow to
    match, not rejected), so this function correctly declined to record a
    fill -- but the order itself was left live at the broker with nobody
    tracking it. One minute later run_entry_321's safety net saw no recorded
    position and placed an independent full-size duplicate; ~4 minutes after
    THAT, both orders traded for real, leaving a doubled 2122-share position
    neither process knew existed. A human caught and unwound the excess
    manually. The fix: on an unconfirmed timeout, actively resolve the
    order's fate via cancel instead of walking away from it."""
    try:
        price, qty = _poll_fill(order_id)
        return price, qty, False, ""
    except OrderRejected as exc:
        print(f"[dhan]   ORDER REJECTED — {exc}")
        return 0.0, 0, True, str(exc)
    except Exception as exc:
        print(f"[dhan]   fill poll failed: {exc} — attempting to cancel {order_id} "
              f"to resolve its fate before giving up.")
        try:
            _dhan_cancel_order(order_id)
            print(f"[dhan]   {order_id} cancelled — confirmed it had NOT filled.")
            return 0.0, 0, False, ""
        except Exception as cancel_exc:
            # A cancel can only fail like this if the order is no longer
            # cancellable -- i.e. it already TRADED (or was already
            # REJECTED/CANCELLED, in which case the recheck below just
            # confirms 0/0 same as before). Either way, one more real status
            # check recovers the truth instead of guessing.
            print(f"[dhan]   cancel failed ({cancel_exc}) — likely already traded; "
                  f"re-checking status.")
            try:
                o      = _dhan_order_status(order_id)
                status = (o.get("orderStatus") or "").upper()
                if status == "TRADED":
                    price = float(o.get("averageTradedPrice") or 0)
                    qty   = int(o.get("filledQty") or 0)
                    print(f"[dhan]   {order_id} had actually TRADED ({qty}× ₹{price:,.2f}) "
                          f"— recording the real fill instead of losing it.")
                    return price, qty, False, ""
            except Exception:
                pass
            print(f"[dhan]   {order_id} fate still unresolved after cancel+recheck "
                  f"— NOT recording as filled (check manually).")
            return 0.0, 0, False, ""


# ── Margin / funds checks ──────────────────────────────────────────────────────

def _parse_leverage(raw) -> float:
    """Dhan's /margincalculator returns leverage as a string like "2.41X" (a
    trailing X multiplier suffix), not a plain number. float("2.41X") raises
    ValueError, which _margin_check/_intraday_margin_check's broad except
    Exception silently swallowed -- meaning BOTH margin checks always
    returned None in practice, so entries never actually used MTF leverage
    (silently falling back to CNC every time) and shorts could never verify
    margin even once the LTP endpoint is fixed. Confirmed live 2026-08-17
    against a real /margincalculator response: {"leverage": "2.41X", ...}."""
    s = str(raw or "0").strip()
    if s and s[-1] in ("X", "x"):
        s = s[:-1]
    try:
        return float(s)
    except ValueError:
        return 0.0


def _margin_check(symbol: str, quantity: int, ref_price: float) -> dict | None:
    """POST /margincalculator with productType=MTF for this symbol+quantity.
    Returns {"leverage": float, "margin_required": float} on success, None on
    any lookup failure (caller must treat None as 'could not verify, skip')."""
    session, client_id = _dhan_session()
    try:
        sid = security_id(symbol)
    except ValueError:
        return None
    payload = {
        "dhanClientId":    client_id,
        "exchangeSegment": "NSE_EQ",
        "transactionType": "BUY",
        "quantity":        quantity,
        "productType":     "MTF",
        "securityId":      sid,
        "price":           ref_price,
    }
    try:
        resp = session.post(f"{_DHAN_BASE}/margincalculator", json=payload, timeout=15)
        if not resp.ok:
            return None
        data = resp.json()
        return {
            "leverage":        _parse_leverage(data.get("leverage")),
            "margin_required": float(data.get("totalMargin") or 0),
        }
    except Exception:
        return None


def _intraday_margin_check(symbol: str, quantity: int, price: float) -> dict | None:
    """POST /margincalculator with productType=INTRADAY, transactionType=SELL --
    margin required to open the mirrored intraday short for this symbol+quantity
    (see run_entry_321's shorting add-on in check_exit_916/force_exit_1159). Unlike
    Kite's margin endpoint, Dhan's docs show `price` as a required field (not
    tolerant of 0) -- caller passes the current LTP. Returns
    {"leverage": float, "margin_required": float} on success, None on any lookup
    failure (caller must treat None as 'could not verify, skip the short')."""
    session, client_id = _dhan_session()
    try:
        sid = security_id(symbol)
    except ValueError:
        return None
    payload = {
        "dhanClientId":    client_id,
        "exchangeSegment": "NSE_EQ",
        "transactionType": "SELL",
        "quantity":        quantity,
        "productType":     "INTRADAY",
        "securityId":      sid,
        "price":           price,
    }
    try:
        resp = session.post(f"{_DHAN_BASE}/margincalculator", json=payload, timeout=15)
        if not resp.ok:
            return None
        data = resp.json()
        return {
            "leverage":        _parse_leverage(data.get("leverage")),
            "margin_required": float(data.get("totalMargin") or 0),
        }
    except Exception:
        return None


def _precompute_short_margins(open_ps: list[dict]) -> dict[str, dict]:
    """Pre-computes the INTRADAY margin check (see _intraday_margin_check)
    for every open position's mirrored-short candidate, called from
    check_exit_916/force_exit_1159's PREP step (~10s ahead of the fire
    instant) -- moves this real POST /margincalculator round-trip OUT of
    Wave 2's critical path. Previously this only ever ran per-position,
    AFTER that specific position's own exit fill had already confirmed,
    directly adding to the sell -> short-open gap (confirmed live
    2026-09-18: margin-check + short-placement + short-fill-confirm easily
    account for several real seconds of that gap).

    Computed for the FULL remaining quantity (shares_remaining if already
    partially exited from an earlier no-data fallback, else
    actual_fill_quantity) -- the common case (target hit / P&L-positive
    full sell / unconditional force-sell) shorts exactly this quantity, so
    Wave 2 can reuse this value directly. The no-data-fallback path can
    still sell only HALF of this at fire time -- _open_short_place detects
    that mismatch (the actual quantity being shorted doesn't match what
    this was computed for) and falls back to a fresh, live margin check
    with the real quantity, exactly as before this precompute existed.
    Keyed by symbol; each entry also carries the qty it was computed for,
    so a mismatch is always checked, never assumed away.

    Deliberately uses its OWN prep-time LTP snapshot (a batched
    get_ltp_batch call separate from the fire step's own) -- unlike every
    other price-dependent value in this file, this one is allowed to be
    ~10s stale by the time Wave 2 uses it: margin/leverage brackets aren't
    tick-sensitive the way an actual sell/short decision is, and the real
    sell/short DECISION still only ever reads the fire step's fresh LTP,
    never this one. This is the one deliberate exception to "nothing
    price-dependent before the fire hold" in this file -- see the prep-step
    comments in check_exit_916/force_exit_1159 for where this is called.

    Returns {} on an outright LTP-fetch failure (Wave 2 falls back to live
    margin checks for every short, same as if this function didn't exist);
    a per-symbol margin-check failure just omits that symbol from the
    result (same fallback, scoped to one symbol) -- never raises."""
    try:
        ltp_cache = get_ltp_batch([p["symbol"] for p in open_ps])
    except Exception as exc:
        print(f"[dhan]   !! prep-time LTP fetch for margin precompute failed: {exc} "
              f"— Wave 2 will fall back to live margin checks for every short.")
        return {}

    tasks = []
    for pos in open_ps:
        sym = pos["symbol"]
        ltp = ltp_cache.get(sym)
        if not ltp:
            continue
        is_partial = pos["status"] == "partial_exit_916_nodata"
        qty = (int(pos["shares_remaining"]) if is_partial
               else int(pos["actual_fill_quantity"]))
        tasks.append({"sym": sym, "qty": qty, "ltp": ltp})

    def _margin_fn(task: dict) -> dict:
        return {**task, "margin_info": _intraday_margin_check(task["sym"], task["qty"], task["ltp"])}

    index: dict[str, dict] = {}
    for batch_results in _run_in_chunks(tasks, _margin_fn):
        for res in batch_results:
            if res["margin_info"] is not None:
                index[res["sym"]] = {"qty": res["qty"], "margin_info": res["margin_info"]}

    print(f"[dhan]   Pre-computed short-open margin for {len(index)}/{len(tasks)} candidate(s).")
    return index


def _available_balance() -> float | None:
    """GET /fundlimit -- live available balance. None on lookup failure."""
    session, _ = _dhan_session()
    try:
        resp = session.get(f"{_DHAN_BASE}/fundlimit", timeout=15)
        data = resp.json()
        return float(data.get("availabelBalance") or 0)
    except Exception:
        return None


def get_ltp(symbol: str) -> float:
    """Current LTP via Dhan's /marketfeed/ltp, used to compute Stage 2 exit P&L
    directly rather than trusting Dhan's own positions P&L field. Raises
    ValueError if no LTP is returned.

    Single-symbol ad-hoc use only (e.g. a lone manual check). Any call site
    that needs LTP for more than one symbol in the same run MUST use
    get_ltp_batch() instead -- Dhan's Quote APIs (which /marketfeed/ltp falls
    under) are rate-limited to 1 request/second, so N sequential single-symbol
    calls in the same run reliably 429 on the 2nd+ call (confirmed live
    2026-08-20 with 5 open positions: 4 of 5 calls back-to-back failed).
    get_ltp_batch() avoids this by fetching every symbol in ONE call."""
    session, _ = _dhan_session()
    sid = security_id(symbol)
    resp = _quote_post(session, f"{_DHAN_BASE}/marketfeed/ltp", {"NSE_EQ": [int(sid)]})
    entry = resp.json().get("data", {}).get("NSE_EQ", {}).get(str(sid))
    if not entry or entry.get("last_price") is None:
        raise ValueError(f"[dhan] No LTP found for {symbol}.")
    return float(entry["last_price"])


_LTP_CHUNK = 900  # Dhan docs: up to 1000 securityIds per /marketfeed/ltp call


def get_ltp_batch(symbols: list[str]) -> dict[str, float]:
    """Batch-fetch current LTP for every symbol in ONE call (chunked at 900
    securityIds per call, Dhan's documented cap is 1000) via POST
    /marketfeed/ltp -- same chunking pattern as live_monitor.py's
    _fetch_circuit_limits(). Use this instead of calling get_ltp() once per
    symbol in a loop (see get_ltp's docstring for why). Missing/failed
    symbols are simply absent from the returned dict rather than raising --
    callers should treat a missing key the same as get_ltp() raising (i.e.
    fall into their existing no-LTP-available branch)."""
    result: dict[str, float] = {}
    if not symbols:
        return result

    session, _ = _dhan_session()
    sym_to_sid: dict[str, int] = {}
    for sym in symbols:
        try:
            sym_to_sid[sym] = int(security_id(sym))
        except Exception as exc:
            print(f"[dhan]   LTP batch: could not resolve securityId for {sym}: {exc}")
    sid_to_sym = {sid: sym for sym, sid in sym_to_sid.items()}
    sids = list(sym_to_sid.values())

    for i in range(0, len(sids), _LTP_CHUNK):
        chunk = sids[i : i + _LTP_CHUNK]
        try:
            resp = _quote_post(session, f"{_DHAN_BASE}/marketfeed/ltp", {"NSE_EQ": chunk})
            data = resp.json().get("data", {}).get("NSE_EQ", {})
        except Exception as exc:
            print(f"[dhan]   LTP batch chunk {i}-{i+len(chunk)-1} failed: {exc}")
            continue
        for sid_str, row in data.items():
            sym = sid_to_sym.get(int(sid_str))
            if sym is None or row.get("last_price") is None:
                continue
            result[sym] = float(row["last_price"])

    return result


def _tick_round(symbol: str, price: float) -> float:
    """Rounds to the nearest valid tick for THIS symbol, per Dhan's own scrip
    master (dhan/trade.py's tick_size()) -- tick size is NOT a flat ₹0.05
    across NSE equities as originally assumed (that assumption is what caused
    two real order rejections, EXCH:16283, on 2026-08-18): TVSSRICHAK/DREDGECORP/
    RELIANCE are ₹0.10, CAMLINFINE/MOTISONS/SHANTIGOLD are ₹0.01, UFLEX/TARSONS
    are ₹0.05 -- confirmed live, all different. A LIMIT price that isn't a
    multiple of the SYMBOL's real tick gets rejected outright by the exchange.
    Every LIMIT price this file computes should be passed through this instead
    of a plain round(). Raises if the symbol's tick can't be looked up -- never
    guesses a tick for a real order."""
    tick = tick_size(symbol)
    return round(round(price / tick) * tick, 2)


# ── Positions JSON ─────────────────────────────────────────────────────────────
# Long and short positions live in SEPARATE files (positions_dhan_long.json /
# positions_dhan_short.json), not one combined file keyed by a "direction"
# field. This is deliberate, not just a naming split: with one shared file,
# a fresh long entry's "already entered today" check (see run_entry_321) has
# to scan for any same-day row regardless of direction -- which means a
# mirrored short opened THIS MORNING from a 9:16/11:59 exit silently blocks
# a legitimate fresh long re-entry on that same symbol later the same day.
# Confirmed live 2026-08-20: BAJAJHIND and ZAGGLE both had fresh long signals
# today, and both got skipped ("already entered today") purely because their
# mirrored shorts from this morning's exits carried today's entry_date --
# nothing to do with today's actual long signal. Separate files make that
# structurally impossible: run_entry_321 only ever looks at the long file.

def _load_json_positions(path: Path) -> list:
    if not path.exists():
        return []
    try:
        return json.loads(path.read_text())
    except Exception:
        return []


def _save_json_positions(path: Path, positions: list) -> None:
    _RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(positions, indent=2, ensure_ascii=False))


def _load_long_pos() -> list:
    return _load_json_positions(_POS_FILE_LONG)


def _save_long_pos(positions: list) -> None:
    _save_json_positions(_POS_FILE_LONG, positions)


def _load_short_pos() -> list:
    return _load_json_positions(_POS_FILE_SHORT)


def _save_short_pos(positions: list) -> None:
    _save_json_positions(_POS_FILE_SHORT, positions)


def _load_pending_shorts() -> list:
    return _load_json_positions(_PENDING_SHORT_FILE)


def _save_pending_shorts(entries: list) -> None:
    _save_json_positions(_PENDING_SHORT_FILE, entries)


def _record_pending_short_verification(sym: str, oid: str, source_stage: str,
                                        return_bucket: str | None) -> None:
    """Called whenever _open_short_place's poll gives up on a short-open SELL
    without a confirmed TRADED/REJECTED -- see that timeout's own comment
    (_poll_fill_safe) on why the order's real fate is genuinely unknown at
    that point, not a confirmed rejection. Previously the order_id was
    simply discarded here, which is exactly what let FISCHER's 2026-10-26
    short-open (order 23126102637609, filled 6007@25.74 eighteen seconds
    after placement -- eight seconds past our ~15s poll budget) sit as a
    completely untracked naked short for the rest of the day: no position
    record, no cover-target, no stop-loss, no square-off, no notification.
    It was eventually auto-covered by Dhan's own RMS at 15:11 (NSE doesn't
    allow carrying a naked equity short overnight) at ₹26.50, a ₹4,584 loss
    we had no say in. Persisting the order_id here means
    _reconcile_pending_shorts can still recover it later the same day --
    see that function for the other half of this fix."""
    pending = _load_pending_shorts()
    pending.append({
        "symbol":            sym,
        "order_id":          oid,
        "source_exit_stage": source_stage,
        "return_bucket":     return_bucket,
        "entry_date":        date.today().isoformat(),
        "recorded_at":       _ts(),
    })
    _save_pending_shorts(pending)


def _open_pos(positions: list) -> list:
    """positions must already be from _load_long_pos() -- the long file never
    contains a short-direction row, so no direction filter is needed here."""
    return [p for p in positions
            if p.get("broker") == _BROKER
            and p.get("status") in ("open", "partial_exit_916_nodata")]


def _open_short_pos(positions: list) -> list:
    """Short positions opened by _open_short() (mirroring a 916/1159 long exit) that
    still need squaring off at 2:39pm. positions must already be from
    _load_short_pos() -- the short file only ever contains direction="short" rows."""
    return [p for p in positions
            if p.get("broker") == _BROKER
            and p.get("status") == "short_open"]


def _bucket_of(p: dict) -> str | None:
    """Single source of truth for which of RETURN_BUCKETS' 3 live buckets
    claims a position/short -- centralizing this is what makes the 3-way
    partition provable/testable. Every position created by run_entry_321/
    run_entry_limit (trade-list entry, or manual --symbol with --bucket
    given explicitly) is guaranteed a real value here. Returns None only for
    a short opened via the standalone/manual _open_short()/_open_short_core()
    path (not reachable from any real cron/CLI trigger), which then
    correctly matches no bucket rather than crashing or getting mis-tagged."""
    return p.get("return_bucket")


# ── Broker quantity cross-check (product-aware) ───────────────────────────────

def _broker_qty(symbol: str, product: str) -> tuple[int, str]:
    """Confirm broker-held quantity AND the exchange segment it's actually held
    under, for this exact product, via Dhan's positions and holdings endpoints.
    Returns (quantity, exchange_segment), defaulting to (0, "NSE_EQ") if nothing
    is found.

    NOTE: totalQty is already the full holding -- dpQty and t1Qty are a
    settlement-status BREAKDOWN of totalQty (dpQty + t1Qty == totalQty), not
    additional to it. Confirmed live 2026-08-17: /holdings showed
    {"totalQty": 5, "dpQty": 0, "t1Qty": 5} for a T1-only position, and the old
    "totalQty + t1Qty" formula below double-counted it as 10 -- which then
    false-mismatched against our local qty=5 and blocked check_exit_916 from
    selling MOTISONS/SHANTIGOLD/TARSONS entirely that morning. Fixed to use
    totalQty alone.

    HISTORICAL NOTE (why the exchange segment below isn't just hardcoded):
    the Zerodha side of this pipeline was once bitten by a holding settling
    onto a different exchange than it was bought on overnight, which is why
    Kite's holdings API exposes a nested per-exchange breakdown at all. A
    position can genuinely shift exchange between entry and exit, so the
    /holdings fallback below honors Dhan's reported exchange when it's
    exchange-specific, rather than always assuming NSE_EQ.

    /positions and /holdings answer different questions and are COMBINED, not
    used as alternates. /holdings.totalQty is frozen as of the last
    settlement -- it does NOT decrement intraday after a sell. /positions
    .netQty is only today's net buy/sell delta -- it does NOT reflect
    anything carried over from before today, and for a same-day SELL with no
    matching same-day BUY, Dhan reports that delta as NEGATIVE (day-ledger
    accounting treats a sell-only day the same as opening a fresh short,
    tagging it positionType "SHORT" even though nothing was actually
    shorted). Confirmed live 2026-08-19: JINDRILL had 384 in /holdings
    (unchanged all day) and -192 in /positions (the 192 sold at the 9:16
    no-data fallback) -- the old code required /positions' netQty > 0 to
    trust it, so it discarded the -192 and fell back to /holdings' stale 384,
    false-mismatching against a local shares_remaining of 192 and blocking
    force_exit_1159 from selling the rest. Fixed to add the two together
    (384 + -192 = 192, matching reality) whenever a /holdings row exists,
    only falling back to /positions alone (requiring a positive netQty) when
    /holdings has no row yet -- e.g. a same-day buy that hasn't settled to
    /holdings."""
    session, _ = _dhan_session()
    product = product.upper()

    pos_delta = None
    pos_exch = None
    try:
        resp = session.get(f"{_DHAN_BASE}/positions", timeout=15)
        if resp.ok:
            for p in (resp.json() or []):
                if ((p.get("tradingSymbol") or "").upper() == symbol.upper()
                        and (p.get("productType") or "").upper() == product):
                    pos_delta = int(p.get("netQty") or 0)
                    pos_exch = (p.get("exchangeSegment") or "").upper() or None
                    break
    except Exception:
        pass

    hold_qty = None
    hold_exch = None
    try:
        resp = session.get(f"{_DHAN_BASE}/holdings", timeout=15)
        if resp.ok:
            for h in (resp.json() or []):
                if (h.get("tradingSymbol") or "").upper() != symbol.upper():
                    continue
                hold_qty = int(h.get("totalQty") or 0)
                # /holdings' own "exchange" field is usually the literal
                # string "ALL" (dual-listed/fungible, confirmed live
                # 2026-08-17 for every current holding) -- not itself a
                # placeable exchangeSegment, so it can't be passed straight
                # through as-is. But honor it when it IS exchange-specific
                # (see HISTORICAL NOTE above) -- only "ALL"/unrecognized falls
                # back to NSE_EQ (where this pipeline always places its
                # buys); a real "NSE" or "BSE" from Dhan is mapped to its
                # _EQ segment instead of being overridden.
                exch_raw = (h.get("exchange") or "").strip().upper()
                hold_exch = f"{exch_raw}_EQ" if exch_raw in ("NSE", "BSE") else "NSE_EQ"
                break
    except Exception:
        pass

    if hold_qty is not None:
        total = hold_qty + (pos_delta or 0)
        if total > 0:
            return total, (pos_exch or hold_exch or "NSE_EQ")
    elif pos_delta is not None and pos_delta > 0:
        return pos_delta, (pos_exch or "NSE_EQ")

    return 0, "NSE_EQ"


def _broker_short_qty(symbol: str) -> int:
    """Confirms broker-held short quantity for INTRADAY positions. Dhan's
    /positions reports netQty for a net short as NEGATIVE (mirrors Kite's sign
    convention) -- a separate helper rather than overloading _broker_qty() above,
    which only treats qty>0 as a match. Intraday shorts never settle into holdings
    (closed same day), so no holdings fallback needed. Returns 0 if not found."""
    session, _ = _dhan_session()
    try:
        resp = session.get(f"{_DHAN_BASE}/positions", timeout=15)
        if resp.ok:
            for p in (resp.json() or []):
                if ((p.get("tradingSymbol") or "").upper() == symbol.upper()
                        and (p.get("productType") or "").upper() == "INTRADAY"):
                    qty = int(p.get("netQty") or 0)
                    if qty < 0:
                        return abs(qty)
    except Exception:
        pass
    return 0


_SKIP_SHORTING_FILE = _RESULTS_DIR / ".skip_shorting.txt"

# 2026-09-26 user decision: only mirror-short a long that actually worked --
# below this return, skip the short entirely (previously every sold long
# got mirrored regardless of how small or negative its return was).
LONG_RETURN_GATE_PCT = 3.0


def _long_return_pct(res: dict) -> float:
    """Return% of the long being mirrored into a short, for the
    LONG_RETURN_GATE_PCT gate below. Prefers pos["realized_return_pct"] --
    already the correct blended figure for the 11:59 partial-exit case --
    and falls back to a plain (ep-fill_price)/fill_price calc only for the
    9:16 no-data-fallback branch, where the position isn't actually closed
    yet so realized_return_pct is never set."""
    pos = res.get("pos") or {}
    if pos.get("realized_return_pct") is not None:
        return pos["realized_return_pct"]
    fill_price, ep = res.get("fill_price"), res.get("ep")
    return (ep - fill_price) / fill_price * 100 if fill_price else 0.0


def _shorting_skipped_today() -> bool:
    """Self-expiring kill switch for the mirrored-short add-on -- the file
    holds a single date, and only skips shorting on THAT date, so there's
    nothing to remember to clean up before tomorrow. See _open_short."""
    if not _SKIP_SHORTING_FILE.exists():
        return False
    try:
        return _SKIP_SHORTING_FILE.read_text().strip() == date.today().isoformat()
    except Exception:
        return False


def _fetch_upper_circuit(symbol: str) -> float:
    """On-demand fetch of a single symbol's upper circuit limit via POST
    /marketfeed/quote, for the UC-based short stop-loss (see _open_short
    below). Same endpoint/response shape as dhan/live_monitor.py's own
    _fetch_circuit_limits() -- re-derived here as a single-symbol call since
    only one symbol's circuit is needed per short, rather than importing
    live_monitor's batch-chunking machinery. Circuit limits are an
    exchange-set daily price band, not a live tick value, so a mid-session
    ad-hoc call returns the same current value a batch call would. Raises if
    the fetch fails or no circuit data comes back for this symbol."""
    session, _ = _dhan_session()
    sid = security_id(symbol)
    resp = _quote_post(session, f"{_DHAN_BASE}/marketfeed/quote", {"NSE_EQ": [int(sid)]})
    row = resp.json().get("data", {}).get("NSE_EQ", {}).get(str(sid))
    if not row or row.get("upper_circuit_limit") is None:
        raise ValueError(f"[dhan] No circuit data found for {symbol}.")
    return float(row["upper_circuit_limit"])


def _fetch_upper_circuit_batch(symbols: list[str]) -> dict[str, float]:
    """Batch-fetch upper circuit limits for every symbol in ONE call (chunked
    at 900 securityIds, Dhan's documented cap is 1000) via POST
    /marketfeed/quote -- same reasoning as get_ltp_batch(): Quote APIs are
    1 req/sec, so a caller looping over multiple symbols with one
    _fetch_upper_circuit() call each would 429 from the 2nd symbol on (see
    get_ltp's docstring for the confirmed-live version of this same bug).
    Missing/failed symbols are simply absent from the returned dict."""
    result: dict[str, float] = {}
    if not symbols:
        return result

    session, _ = _dhan_session()
    sym_to_sid: dict[str, int] = {}
    for sym in symbols:
        try:
            sym_to_sid[sym] = int(security_id(sym))
        except Exception as exc:
            print(f"[dhan]   UC batch: could not resolve securityId for {sym}: {exc}")
    sid_to_sym = {sid: sym for sym, sid in sym_to_sid.items()}
    sids = list(sym_to_sid.values())

    for i in range(0, len(sids), _LTP_CHUNK):
        chunk = sids[i : i + _LTP_CHUNK]
        try:
            resp = _quote_post(session, f"{_DHAN_BASE}/marketfeed/quote", {"NSE_EQ": chunk})
            data = resp.json().get("data", {}).get("NSE_EQ", {})
        except Exception as exc:
            print(f"[dhan]   UC batch chunk {i}-{i+len(chunk)-1} failed: {exc}")
            continue
        for sid_str, row in data.items():
            sym = sid_to_sym.get(int(sid_str))
            if sym is None or row.get("upper_circuit_limit") is None:
                continue
            result[sym] = float(row["upper_circuit_limit"])

    return result


_UC_CACHE_FILE = _RESULTS_DIR / "dhan_uc_cache.json"


def _save_uc_cache(circuits: dict[str, float]) -> None:
    """Persists today's upper-circuit values (see place_targets_915, which
    already batch-fetches UC for every open position at 9:15am) to a small
    side file so check_exit_916/force_exit_1159 -- separate cron-launched
    processes, no shared memory with 9:15's -- can read the SAME values back
    later instead of fetching them again on demand. UC is an exchange-set
    DAILY price band, not a live tick value (see _fetch_upper_circuit's
    docstring), so 9:15's fetch is still valid at 9:16/11:59; there is no
    correctness reason to ever re-fetch it intraday, only the accident of
    each stage being its own process. Overwrites the whole file each call
    (place_targets_915 always covers every open position in one shot, so
    there's nothing from a prior call worth merging in)."""
    try:
        _UC_CACHE_FILE.write_text(json.dumps(
            {"date": date.today().isoformat(), "circuits": circuits}, indent=2))
    except Exception as exc:
        print(f"[dhan]   !! failed to persist UC cache: {exc} (non-fatal -- "
              f"later stages just fall back to a live fetch).")


def _load_uc_cache() -> dict[str, float]:
    """Reads back today's UC values saved by _save_uc_cache(), or {} if the
    file is missing, unreadable, or from a stale (prior) date -- callers
    treat a miss here exactly like a miss in a live-fetched circuit_cache,
    falling back to _fetch_upper_circuit_batch()/_fetch_upper_circuit() for
    whatever's missing."""
    try:
        data = json.loads(_UC_CACHE_FILE.read_text())
        if data.get("date") != date.today().isoformat():
            return {}
        return {sym: float(uc) for sym, uc in data.get("circuits", {}).items()}
    except Exception:
        return {}


def _circuit_cache_for(symbols: list[str], prefetched: dict[str, float] | None = None) -> dict[str, float]:
    """UC lookup for check_exit_916/force_exit_1159's mirrored-short protect
    step: reads today's persisted cache first (see _load_uc_cache -- normally
    covers every symbol, since place_targets_915 fetches UC for every open
    position at 9:15am and a short only ever opens on a symbol that was
    already an open long). Only live-fetches whatever's actually missing
    (e.g. the cache file wasn't written this run for some reason) instead of
    unconditionally re-fetching everything on demand.

    prefetched: an already-loaded UC dict, read at check_exit_916/
    force_exit_1159's 09:15:50/11:58:50 prep-check instant (see _hold_until)
    instead of doing that file read here, at the fire instant. None (the
    default) preserves the original behavior of reading the file itself,
    for any other/manual caller."""
    cached  = prefetched if prefetched is not None else _load_uc_cache()
    result  = {sym: cached[sym] for sym in symbols if sym in cached}
    missing = [sym for sym in symbols if sym not in cached]
    if missing:
        result.update(_fetch_upper_circuit_batch(missing))
    return result


class _BalanceTracker:
    """Thread-safe shared balance pool for concurrent _open_short_core() calls
    within the same chunk -- lock around the check-and-decrement so two
    threads can never both observe "room for this short" and both proceed
    (the concurrent equivalent of run_entry_321's plain-float
    available_balance threaded sequentially through its Phase 1 loop; that
    approach only works single-threaded, hence the lock here). `value` is
    None when the balance couldn't be verified at all -- every reservation
    then fails closed (never guesses a balance is fine)."""

    def __init__(self, initial: float | None):
        self._lock  = threading.Lock()
        self._value = initial

    def try_reserve(self, amount: float) -> bool:
        """Atomically checks then decrements. Returns False (no mutation) if
        the balance is unknown or insufficient."""
        with self._lock:
            if self._value is None or self._value < amount:
                return False
            self._value -= amount
            return True

    @property
    def value(self) -> float | None:
        with self._lock:
            return self._value


def _run_batch(items: list, worker_fn) -> list:
    """Runs worker_fn(item) concurrently for EVERY item in `items` as one
    single burst -- a bounded ThreadPoolExecutor (max_workers == len(items))
    -- and blocks until all of them complete, returning the results as a
    list. This is the single-burst primitive both _run_in_chunks (one
    worker per batch) and _run_exit_wave1 (two workers per batch -- cancel,
    then sell) are built from, so a multi-sub-step batch can compose more
    than one burst within the same batch boundary without going through
    separate _run_in_chunks calls.

    worker_fn must never let an exception escape (wrap its own body in
    try/except and return an error dict/marker instead) -- one item's
    failure must not affect its batch-mates; this helper adds no additional
    per-item exception handling. Returns [] immediately for an empty list
    (no ThreadPoolExecutor spun up for nothing)."""
    if not items:
        return []
    with ThreadPoolExecutor(max_workers=len(items)) as executor:
        futures = {executor.submit(worker_fn, item): item for item in items}
        _wait_futures(futures.keys())
        return [fut.result() for fut in futures]


def _run_in_chunks(items: list, worker_fn, chunk_size: int | None = None,
                   sleep_between: float | None = None):
    """Generator: yields one list of results per chunk of `items`
    (chunk_size at a time, default MAX_ORDER_CALLS_PER_SECOND), running
    worker_fn(item) concurrently within each chunk via _run_batch (waiting
    for the WHOLE chunk to finish before yielding -- same "fire the batch,
    wait for all of it, only then move on" shape as run_entry_321's Phase 2,
    `_wait_futures` -- never proceed on partial completion), and paced with
    `sleep_between` seconds (default BATCH_SLEEP_SECONDS) between chunks
    (skipped after the last one) to keep combined Order-API call volume
    under Dhan's confirmed ceiling.

    A generator rather than a single list-returning function specifically so
    callers can apply each chunk's results -- including any position-file
    write -- BEFORE the next chunk's threads start, per the "no position-file
    write from inside a worker thread" rule (see check_exit_916 /
    force_exit_1159 / square_off_239, all of which write their results this
    way).

    worker_fn must never let an exception escape -- see _run_batch."""
    chunk_size    = chunk_size or MAX_ORDER_CALLS_PER_SECOND
    sleep_between = BATCH_SLEEP_SECONDS if sleep_between is None else sleep_between
    for i in range(0, len(items), chunk_size):
        chunk = items[i : i + chunk_size]
        yield _run_batch(chunk, worker_fn)
        if i + chunk_size < len(items):
            time.sleep(sleep_between)


def _run_exit_wave1(tasks: list, cancel_fn, sell_fn, chunk_size: int | None = None,
                    sleep_between: float | None = None):
    """Generator shared by check_exit_916/force_exit_1159's Wave 1: for each
    batch of `tasks`, first cancels every task's stale target order (one
    concurrent burst via _run_batch), THEN -- only once every cancel in the
    batch has completed -- sells every task in the batch (a second, separate
    concurrent burst; includes fill polling and, for a no-data fallback
    task, its fresh-target-remainder placement). The two sub-steps within a
    batch never overlap with each other, so every concurrent Order-API burst
    stays homogeneous by call type (all cancels together, then all sells
    together) -- the core invariant the wave design trades the old
    per-position cascade-in-one-thread design for. Cancel MUST precede sell,
    not the other way around: a still-resting target order and a fresh sell
    for the same shares can't both be live at once -- the broker's RMS
    rejects the new sell as "trying to sell more than the quantity you
    currently hold" (confirmed live 2026-08-28). `sleep_between` (default
    BATCH_SLEEP_SECONDS) is paced between BATCHES, not between a batch's own
    cancel and sell sub-steps.

    Yields one batch's SELL-step results at a time -- cancel-step results
    are never surfaced (a cancel failure is non-fatal, same as today, and
    only printed inline by cancel_fn itself)."""
    chunk_size    = chunk_size or MAX_ORDER_CALLS_PER_SECOND
    sleep_between = BATCH_SLEEP_SECONDS if sleep_between is None else sleep_between
    for i in range(0, len(tasks), chunk_size):
        batch = tasks[i : i + chunk_size]
        _run_batch(batch, cancel_fn)
        yield _run_batch(batch, sell_fn)
        if i + chunk_size < len(tasks):
            time.sleep(sleep_between)


def _open_short_place(sym: str, qty: int, source_stage: str, dry_run: bool,
                      ltp: float | None, balance: "_BalanceTracker",
                      precomputed_margins: dict[str, dict] | None = None,
                      return_bucket: str | None = None) -> dict | None:
    """Wave 2 of the mirrored-short open (check_exit_916/force_exit_1159):
    shorting kill-switch check, INTRADAY margin check, thread-safe balance
    reservation (_BalanceTracker -- safe to call concurrently from multiple
    Wave-2 workers at once), places the short SELL, polls the fill, fires
    send_short_open. Returns a row dict with cover_target_order_id/
    cover_target_price/stop_order_id/stop_trigger_price/stop_limit_price all
    None -- _open_short_protect() (Wave 3) fills those in as a SEPARATE
    concurrent burst, after SHORT_SETTLE_BUFFER_SECONDS, so a cover-target/
    stop-loss placement never lands in the same Order-API burst as a
    different position's short-open sell (see the module note on the
    wave-based redesign above MAX_ORDER_CALLS_PER_SECOND's definition).

    precomputed_margins (see _precompute_short_margins, built at the
    caller's prep step) lets this skip a live margin-check call entirely
    when its cached qty matches this call's qty exactly -- the common case
    (full exit). A mismatch (the no-data-fallback path shorted only half a
    position, so qty here is smaller than what was precomputed) falls back
    to a fresh live _intraday_margin_check call with the REAL qty, exactly
    as if precomputed_margins had never been passed -- never trusts a
    precomputed figure for a quantity it wasn't actually computed for.

    Never raises: the long exit that triggered this has already happened
    and is never reversed by a failed short. Wrapped in its own top-level
    try/except so an unexpected error here can never propagate out of a
    batch worker and affect sibling positions in the same batch."""
    try:
        if _shorting_skipped_today():
            print(f"[dhan]   SHORT SKIP — {sym}: shorting disabled for today "
                  f"(see {_SKIP_SHORTING_FILE.name}).")
            return None

        if ltp is None:
            try:
                ltp = get_ltp(sym)
            except Exception:
                ltp = 0.0

        cached = precomputed_margins.get(sym) if precomputed_margins else None
        if cached is not None and cached["qty"] == qty:
            margin_info = cached["margin_info"]
        else:
            margin_info = _intraday_margin_check(sym, qty, ltp) if ltp else None
        if margin_info is None:
            print(f"[dhan]   SHORT SKIP — {sym}: could not verify INTRADAY margin.")
            return None
        if not balance.try_reserve(margin_info["margin_required"]):
            bal = balance.value
            print(f"[dhan]   SHORT SKIP — {sym}: insufficient balance "
                  f"(available {'unknown' if bal is None else f'₹{bal:,.2f}'} "
                  f"< required ₹{margin_info['margin_required']:,.2f}).")
            return None

        short_limit = _tick_round(sym, ltp * 0.995)
        try:
            oid = sell(sym, "NSE_EQ", qty, order_type="LIMIT", price=short_limit,
                      product="INTRADAY", dry_run=dry_run)
        except Exception as exc:
            print(f"[dhan]   SHORT FAILED — {sym}: {exc}")
            return None

        ep, eq = (ltp, qty) if dry_run else _poll_fill_ws_first(oid, ltp, qty)
        if eq == 0:
            print(f"[dhan]   SHORT NOT FILLED — {sym} short order rejected "
                  f"(order {oid} preserved for later verification by "
                  f"_reconcile_pending_shorts, in case this was a late fill our poll "
                  f"just didn't catch in time).")
            if not dry_run:
                _record_pending_short_verification(sym, oid, source_stage, return_bucket)
            return None

        print(f"[dhan]   SHORT OPENED — {sym}  ₹{ep:,.2f} × {eq}  (from {source_stage} exit)")
        try:
            notify.send_short_open(broker=_BROKER, symbol=f"{sym} [SHORT INTRADAY]", entry_price=ep,
                                   shares=eq, source_exit_stage=source_stage,
                                   dry_run=dry_run)
        except Exception as exc:
            print(f"  [notify] short_open failed: {exc}", file=sys.stderr)

        return {
            "broker":                _BROKER,
            "symbol":                sym,
            "direction":             "short",
            "product":               "INTRADAY",
            "source_exit_stage":     source_stage,
            "return_bucket":         return_bucket,
            "entry_date":            date.today().isoformat(),
            "entry_price":           round(ep, 4),
            "quantity":              eq,
            "entry_order_id":        oid,
            "cover_target_order_id": None,
            "cover_target_price":    None,
            "stop_order_id":         None,
            "stop_trigger_price":    None,
            "stop_limit_price":      None,
            "status":                "short_open",
            "entry_timestamp":       _ts(),
        }
    except Exception as exc:
        print(f"[dhan]   !! SHORT open sequence crashed unexpectedly for {sym}: {exc} "
              f"— manual review required.")
        return None


def _open_short_protect(row: dict, dry_run: bool, circuit: float | None = None) -> dict:
    """Wave 3 of the mirrored-short open: places the 5%-below cover target
    and the UC-based stop-loss for a short _open_short_place() already
    opened, mutating and returning the SAME row dict with those fields
    filled in (safe -- each Wave-3 worker only ever touches its own
    position's row, never a shared one). The short itself is already live
    by this point; a failure here never unwinds it -- same
    never-unwind-a-completed-action rule as before the wave split, just
    spread across two functions now instead of one.

    circuit: pre-fetched via _fetch_upper_circuit_batch() by the caller, one
    call covering every symbol that might trigger a short THIS stage-run
    (Part 1 batching -- see module notes). None falls back to a live
    single-symbol fetch (matches the pre-wave-split behavior, used when
    this is called standalone -- see _open_short_core below).

    Never raises: wrapped in its own top-level try/except so an unexpected
    error here can never propagate out of a batch worker and affect
    sibling positions in the same batch."""
    sym, eq, ep = row["symbol"], row["quantity"], row["entry_price"]
    try:
        cover_price = _tick_round(sym, ep * 0.95)
        try:
            cover_target_order_id = buy(sym, "NSE_EQ", eq, order_type="LIMIT",
                                        price=cover_price, product="INTRADAY", dry_run=dry_run)
            row["cover_target_order_id"] = cover_target_order_id
            row["cover_target_price"]    = cover_price
            print(f"[dhan]   cover target placed @ ₹{cover_price:,.2f} — order {cover_target_order_id}")
        except Exception as exc:
            print(f"[dhan]   !! SHORT OPENED but cover target placement failed for {sym}: {exc} "
                  f"— manual review required (short is live, unprotected until square-off).")

        # UC-based stop-loss: buy-to-cover if price rises to within 0.5% of the
        # day's upper circuit. Limit price pinned AT the UC itself (the highest
        # price legally tradeable that day) rather than a market/SL-M order, so
        # it sits at the front of the book instead of risking a worse fill once
        # the stock is already ripping toward the circuit. Same
        # never-unwind-a-completed-action rule as the cover target above -- a
        # failed circuit fetch or failed order placement here never touches the
        # already-live short or cover target.
        upper_circuit = circuit
        if upper_circuit is None:
            try:
                upper_circuit = _fetch_upper_circuit(sym)
            except Exception as exc:
                print(f"[dhan]   !! circuit fetch failed for {sym}: {exc} — skipping stop-loss "
                      f"(short + cover target remain live, unprotected by a stop-loss "
                      f"until manual review).")
                try:
                    notify.send_circuit_fetch_failed(broker=_BROKER, symbol=sym, error_msg=str(exc),
                                                     dry_run=dry_run)
                except Exception as exc2:
                    print(f"  [notify] circuit_fetch_failed failed: {exc2}", file=sys.stderr)

        if upper_circuit is not None:
            try:
                stop_limit_price   = _tick_round(sym, upper_circuit)
                stop_trigger_price = _tick_round(sym, upper_circuit * 0.995)
                stop_order_id = buy(sym, "NSE_EQ", eq, order_type="STOP_LOSS",
                                   price=stop_limit_price, trigger_price=stop_trigger_price,
                                   product="INTRADAY", dry_run=dry_run)
                row["stop_order_id"]      = stop_order_id
                row["stop_trigger_price"] = stop_trigger_price
                row["stop_limit_price"]   = stop_limit_price
                print(f"[dhan]   stop-loss placed @ trigger ₹{stop_trigger_price:,.2f} "
                      f"limit ₹{stop_limit_price:,.2f} (0.5% below UC ₹{upper_circuit:,.2f}) "
                      f"— order {stop_order_id}")
            except Exception as exc:
                print(f"[dhan]   !! SHORT OPENED (cover target live) but stop-loss placement "
                      f"failed for {sym}: {exc} — manual review required.")
    except Exception as exc:
        print(f"[dhan]   !! target/stop-loss placement crashed unexpectedly for {sym}: {exc} "
              f"— manual review required (short is live).")
    return row


def _open_short_core(sym: str, qty: int, source_stage: str, dry_run: bool,
                     ltp: float | None, balance: "_BalanceTracker",
                     circuit: float | None = None) -> dict | None:
    """Combines _open_short_place() (Wave 2) + _open_short_protect() (Wave 3)
    into the single call standalone/manual callers expect -- see
    _open_short() below, kept as the thin backward-compatible wrapper it
    already was. check_exit_916/force_exit_1159 call the two pieces
    separately instead, as two independently-batched waves (see the module
    note on the wave-based redesign above MAX_ORDER_CALLS_PER_SECOND's
    definition) -- this function's own external behavior/signature is
    unchanged by that split."""
    row = _open_short_place(sym, qty, source_stage, dry_run, ltp, balance)
    if row is None:
        return None
    return _open_short_protect(row, dry_run, circuit)


def _open_short(sym: str, qty: int, source_stage: str, dry_run: bool = False,
                ltp: float | None = None,
                available_balance: float | None = None) -> float | None:
    """Opens a same-quantity intraday short (productType=INTRADAY) mirroring a long
    exit that just filled at either the 9:16am or 11:59am stage -- see run_trades.py's
    module docstring for the shorting add-on. Skips (never raises) on any
    margin-check/balance/fill failure: the long exit that triggered this has already
    happened and is never reversed by a failed short.

    Thin backward-compatible wrapper around _open_short_core() -- same
    external signature/behavior as before this file's stages were made
    batched-concurrent (still does its own position-file load+append+save,
    still takes/returns a plain float), for standalone/manual calls and
    existing single-call-site tests. check_exit_916/force_exit_1159's
    concurrent chunk workers call _open_short_core() directly instead, with
    a shared _BalanceTracker across the whole chunk -- see that function's
    docstring.

    ltp: pre-fetched via get_ltp_batch() by the caller when opening multiple
    shorts in the same pass -- avoids a separate single-symbol get_ltp()
    call per short, which would re-introduce the same Quote-API rate-limit
    risk get_ltp_batch() exists to avoid. Falls back to a live single-symbol
    fetch only when called standalone (ltp not supplied).

    available_balance: same idea, for /fundlimit -- None means "fetch it
    fresh" (fine for a standalone call). Returns the balance remaining after
    this short's margin commitment (decremented at ORDER PLACEMENT, not fill
    confirmation -- matches how a broker actually blocks funds), or whatever
    value was passed in, unchanged, on any branch that skips before an order
    is actually placed."""
    if available_balance is None:
        available_balance = _available_balance()
    balance = _BalanceTracker(available_balance)
    row = _open_short_core(sym, qty, source_stage, dry_run, ltp, balance)
    if row is not None:
        positions = _load_short_pos()
        positions.append(row)
        if not dry_run:
            _save_short_pos(positions)
    return balance.value


# ── Entries log (separate from positions_dhan_long.json, mirrors mtf_entries_*.csv) ─

def _log_path(trade_date: date) -> Path:
    return _LOG_DIR / f"dhan_entries_{trade_date.isoformat()}.csv"


def _append_log(trade_date: date, row: dict) -> None:
    path       = _log_path(trade_date)
    fieldnames = ["timestamp", "symbol", "quantity", "ref_price", "fill_price",
                  "leverage", "margin_required", "order_id", "status", "product",
                  "capital_base"]
    write_header = not path.exists()
    _LOG_DIR.mkdir(parents=True, exist_ok=True)
    with open(path, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def _sync_pnl_workbook() -> None:
    """Regenerates the P&L workbook from the latest positions_dhan_long.json
    + positions_dhan_short.json. Takes ~60s (real Dhan charges-API resync),
    so it runs ONCE a day via its own --sync-pnl cron invocation after
    market close, not inline in any entry/exit stage. Loaded by file path
    (not a package import, neither results/ nor the repo root is one).

    ONE workbook (volume-daily-btst-pnl.xlsx), not three -- consolidated
    2026-11-02 at user request. Used to be three separate frozen-per-era
    files (capital was reduced ₹15L -> ₹12L effective 2026-10-01, then
    ₹12L -> ₹11L effective 2026-11-01, then ₹11L -> ₹10L effective 2026-12-01, and mixing eras under one Base
    Capital figure would've made Net P&L %/Gross P&L % misleading), but
    every sheet except Total PnL's %-of-capital cards never actually
    depended on Base Capital -- see build_pnl_simple.py's CAPITAL_ERAS and
    build_total_pnl_dashboard for how that one sheet now breaks %-of-capital
    out per era instead of needing separate files."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "_build_pnl_simple", _RESULTS_DIR / "build_pnl_simple.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    try:
        module.main()
    except Exception as exc:
        print(f"[dhan]   !! P&L workbook sync failed: {exc}", file=sys.stderr)
        return

    # Google Drive push lives HERE (not a separate cron line) so it can never
    # drift from the workbook it's supposed to reflect -- any --sync-pnl run,
    # cron or manual, pushes the file it just wrote. rclone's Drive backend
    # does a true in-place overwrite (same file ID/link) when the destination
    # name already matches -- confirmed live 2026-10-01. Only runs if the
    # build above actually succeeded (an upload of a stale/missing file on a
    # build failure would be worse than no upload).
    try:
        subprocess.run(
            ["/usr/bin/rclone", "copy", str(module.OUT_PATH), "gdrive:Strategy PnL/"],
            check=True, capture_output=True, text=True, timeout=60,
        )
    except Exception as exc:
        print(f"[dhan]   !! Google Drive push failed: {exc}", file=sys.stderr)


# ══════════════════════════════════════════════════════════════════════════════
# ENTRY — mirrors zerodha/run_trades_mtf.py's run_entry_321_mtf()
# ══════════════════════════════════════════════════════════════════════════════

def run_entry_321(trade_date: date | None = None, dry_run: bool = False,
                  capital: float | None = None, symbol: str | None = None,
                  shares_override: int | None = None, cnc_only: bool = False,
                  bucket: str | None = None) -> None:
    if trade_date is None:
        trade_date = date.today()

    manual_mode = symbol is not None

    if manual_mode and bucket is None:
        sys.exit("[dhan] Manual --symbol entries require --bucket (5-10/10-15/15-20) "
                  "-- no legacy fallback.")

    if not manual_mode:
        # Must run before positions are loaded just below -- see
        # _wait_for_entry_limit_marker's own module comment for why this
        # can't wait until the 15:21:00 staging hold further down.
        _wait_for_entry_limit_marker(trade_date)

    if manual_mode:
        symbols    = [symbol.strip().upper()]
        n          = 1
        capital    = capital if capital is not None else TOTAL_CAPITAL / 4
        allocation = capital
        # No trade_list row to look up a return_pct from -- a manual
        # --symbol entry uses the --bucket given explicitly at entry time.
        return_pct_map: dict[str, float] = {}
    else:
        symbols = _load_symbols(trade_date)
        if not symbols:
            print(f"[dhan] Trade list empty for {trade_date} — nothing to enter.")
            return
        # Full day's signal count, not len(symbols) post-dedup -- see
        # _full_signal_count's own docstring. For run_entry_321 today this is
        # a no-op value-wise (symbols IS the full trade_list, dedup happens
        # further below, after n/allocation are already fixed) -- this just
        # removes the asymmetry against run_entry_limit's equivalent fix.
        n          = _full_signal_count(trade_date)
        capital    = capital if capital is not None else TOTAL_CAPITAL
        allocation = compute_allocation(capital, n)
        return_pct_map = _load_return_pct_map(trade_date)

    print(f"\n{'='*60}")
    print(f"[dhan] Entry {trade_date}{'  DRY RUN' if dry_run else ''}"
          + ("  [MANUAL SINGLE-STOCK]" if manual_mode else ""))
    if manual_mode:
        print(f"[dhan] {symbols[0]}  ·  ₹{allocation:,.0f} allocated"
              + (f"  ·  shares override: {shares_override}" if shares_override else ""))
    else:
        print(f"[dhan] {n} signal(s)  ·  ₹{capital:,.0f} total  ·  ₹{allocation:,.0f} per position")
    print(f"{'='*60}")

    n_entered = 0
    n_skipped = 0

    positions     = _load_long_pos()
    positions_today = {
        p["symbol"]: p for p in positions
        if p.get("broker") == _BROKER and p.get("entry_date") == trade_date.isoformat()
    }

    for sym in positions_today:
        print(f"[dhan] {sym} — already entered today, skipping.")
        n_skipped += 1

    ordered_symbols = [sym for sym in symbols if sym not in positions_today]

    # One-time balance fetch for this whole run -- see the matching note on
    # _open_short()'s available_balance param. Decremented locally in Phase 1
    # below as each order is DECIDED (not on fill confirmation, and now not
    # even on order placement -- placement itself moves to Phase 2's thread
    # pool, so the pool can never oversubscribe the same balance two threads
    # both still see as available), instead of a fresh /fundlimit REST call
    # per symbol.
    available_balance = _available_balance()

    # ── Phase 1 (sequential): resolve reference price, shares, product/
    # leverage/margin, and the balance-availability decision for every
    # symbol, decrementing the shared available_balance pool as we go. Must
    # stay sequential -- these are the /margincalculator leverage checks and
    # the capital-pool bookkeeping that is NOT safe to run concurrently
    # against the same pool. Nothing here places an order yet.
    ready: list[dict] = []
    for sym in ordered_symbols:
        print(f"\n[dhan] {sym}")

        try:
            ref, ref_hhmm = get_reference_price(sym)
            print(f"[dhan]   ref price ({ref_hhmm//100:02d}:{ref_hhmm%100:02d} close): ₹{ref:,.2f}")
        except Exception as exc:
            print(f"[dhan]   SKIP — no reference price: {exc}")
            n_skipped += 1
            continue

        if manual_mode and shares_override is not None:
            shares = shares_override
        else:
            shares = compute_shares(allocation, ref)
        if shares == 0:
            print(f"[dhan]   SKIP — 0 shares at ₹{ref:,.2f} (allocation ₹{allocation:,.0f})")
            n_skipped += 1
            continue
        print(f"[dhan]   shares to buy: {shares}")

        try:
            security_id(sym)
        except ValueError as exc:
            print(f"[dhan]   SKIP — {exc}")
            n_skipped += 1
            continue

        if cnc_only:
            product         = "CNC"
            leverage        = 0.0
            margin_required = shares * ref
            capital_base    = capital
            print(f"[dhan]   --cnc-only — buying {shares} shares CNC (no leverage check)  "
                  f"·  margin required: ₹{margin_required:,.2f}")
        else:
            margin_info  = _margin_check(sym, shares, ref)
            has_leverage = margin_info is not None and margin_info["leverage"] >= 2

        if cnc_only:
            pass
        elif has_leverage:
            product         = "MTF"
            leverage        = margin_info["leverage"]
            margin_required = margin_info["margin_required"]
            capital_base    = capital
            print(f"[dhan]   leverage: {leverage:.2f}x  ·  margin required: ₹{margin_required:,.2f}")
        else:
            reason = ("margin check failed" if margin_info is None
                      else f"leverage below 2x ({margin_info['leverage']:.2f}x)")
            if manual_mode:
                resized_shares = shares
                capital_base   = capital
            else:
                fallback_capital    = capital / 2
                fallback_allocation = compute_allocation(fallback_capital, n)
                resized_shares      = compute_shares(fallback_allocation, ref)
                capital_base        = fallback_capital
            if resized_shares == 0:
                print(f"[dhan]   SKIP — {reason}; 0 shares at ₹{ref:,.2f} on "
                      f"₹{capital_base:,.0f}-based CNC fallback.")
                n_skipped += 1
                continue
            shares          = resized_shares
            product         = "CNC"
            leverage        = margin_info["leverage"] if margin_info else 0.0
            margin_required = shares * ref
            print(f"[dhan]   {reason} — falling back to CNC at {shares} shares "
                  f"(₹{capital_base:,.0f}-based)  ·  margin required: ₹{margin_required:,.2f}")

        if available_balance is None:
            print(f"[dhan]   SKIP — could not verify available balance for {sym}.")
            n_skipped += 1
            continue
        if available_balance < margin_required:
            print(f"[dhan]   SKIP — insufficient balance (available ₹{available_balance:,.2f} "
                  f"< required ₹{margin_required:,.2f}).")
            n_skipped += 1
            continue
        available_balance -= margin_required
        print(f"[dhan]   balance confirmed: ₹{available_balance:,.2f} remaining after this order")

        # LIMIT price itself isn't resolved yet -- see the staging hold right
        # below Phase 1 for why (computing it here, before the 15:21:00 hold,
        # would anchor it to an LTP up to ~a minute stale by the time the
        # order actually fires).
        if manual_mode:
            return_pct    = None
            return_bucket = bucket
        else:
            return_pct = return_pct_map.get(sym)
            if return_pct is None:
                print(f"[dhan]   SKIP — no return_pct recorded for {sym} in today's "
                      f"trade list (can't assign an exit bucket).")
                n_skipped += 1
                continue
            return_bucket = _return_bucket_for_pct(return_pct)
        ready.append({
            "symbol": sym, "ref": ref, "shares": shares, "product": product,
            "leverage": leverage, "margin_required": margin_required, "capital_base": capital_base,
            "return_pct": return_pct, "return_bucket": return_bucket,
        })

    # ── Upper circuit fetched HERE, right after Phase 1, well before the
    # 15:20:57 hold -- unlike LTP, UC is a daily exchange-set band, not a
    # continuously-moving price, so fetching it a few seconds earlier costs
    # nothing in accuracy. Fetching it here instead of alongside LTP at
    # 15:20:57 keeps that tight 3s pre-fire window down to a single Quote API
    # call again (see the staging hold's own comment below) rather than two
    # sequential ones sharing the same 1 req/1.5s _quote_rate_limiter.
    uc_cache = _fetch_upper_circuit_batch([item["symbol"] for item in ready]) if ready else {}

    # ── Staging hold, part 1: block until 15:20:57 IST -- 3s ahead of fire
    # time, leaving just enough room for the LTP fetch + limit-price calc
    # below to finish before part 2's hold takes over for the final stretch.
    if ready:
        hold1_s = _seconds_until(*_LTP_FETCH_AT)
        if 0 < hold1_s <= 60:
            print(f"\n[dhan] Staged {len(ready)}/{len(ordered_symbols)} symbol(s) — "
                  f"holding {hold1_s:.1f}s until 15:20:57 to fetch LTP…")
            time.sleep(hold1_s)

    # LIMIT, not MARKET: Dhan/NSE apply their own price-protection band to a
    # MARKET order (confirmed 2026-08-17 -- every "MARKET" order this pipeline
    # places actually comes back from Dhan as orderType=LIMIT near the
    # submission price), and that band is tight enough that CAMLINFINE/UFLEX
    # got 0-filled on ordinary same-second price movement, no circuit lock
    # involved. Placing our own LIMIT 0.5% above live LTP gives explicit,
    # wider headroom to fill instead of relying on Dhan's undocumented band.
    #
    # Fetched fresh HERE, at 15:20:57, not earlier -- one batched call for
    # every ready symbol's LTP, not one call per symbol (see get_ltp_batch's
    # docstring: Quote APIs are 1 req/sec, N sequential single-symbol calls
    # would 429 from the 2nd symbol on). uc_cache was already fetched above,
    # earlier, so this stays a single Quote API call here, same as before UC
    # existed. A stock already circuit-locked at UC can never trade above
    # that price, so LTP * 1.005 would place a LIMIT above the exchange's own
    # ceiling and get rejected outright (this is exactly the SHANTIGEAR
    # "Rate Not Within Ckt Limit 309.55 To 464.25" rejection, confirmed live
    # 2026-08-21). For a stock at UC, bid AT the UC price instead -- that's
    # the only price it can actually fill at.
    ltp_cache = get_ltp_batch([item["symbol"] for item in ready])
    for item in ready:
        sym, ref = item["symbol"], item["ref"]
        if sym in ltp_cache:
            entry_ltp = ltp_cache[sym]
        else:
            entry_ltp = ref
            print(f"[dhan]   {sym}: live LTP unavailable — using ref price ₹{ref:,.2f} "
                  f"as the limit-price anchor instead.")
        uc = uc_cache.get(sym)
        if uc is not None and entry_ltp >= uc:
            item["limit_price"] = _tick_round(sym, uc)
            print(f"[dhan]   {sym}: at upper circuit (₹{uc:,.2f}) — LIMIT buy @ UC price "
                  f"₹{item['limit_price']:,.2f} (not 0.5% above LTP)")
        else:
            item["limit_price"] = _tick_round(sym, entry_ltp * 1.005)
            print(f"[dhan]   {sym}: LIMIT buy @ ₹{item['limit_price']:,.2f}  "
                  f"(0.5% above LTP ₹{entry_ltp:,.2f})")

    # ── Staging hold, part 2: block until exactly 15:21:00 IST, same as
    # zerodha/trade.py's stage_entry_orders() -- so this cron's dry-run test
    # (scheduled at 15:20 to leave prep time) fires at the SAME wall-clock
    # moment as the real production entry, rather than ~a minute early. The
    # LTP fetch + limit-price calc above should only eat ~1s of the 2s left
    # after part 1's hold, so this is normally a short ~1s wait, not another
    # full 2s one (UC was already fetched earlier, before part 1's hold, so
    # it doesn't add to this window). Only sleeps if the wait is short
    # (called mid-window as intended); a late or manual run skips the wait
    # and fires immediately.
    if ready:
        hold2_s = _seconds_until(*_FIRE_AT)
        if 0 < hold2_s <= 60:
            print(f"[dhan] Priced {len(ready)} order(s) — holding {hold2_s:.1f}s "
                  f"until 15:21:00…")
            time.sleep(hold2_s)

    # ── Phase 2 (parallel): fire every resolved order at once. Each worker
    # places the order, polls its own fill, and (on a confirmed MTF-
    # ineligibility rejection) retries once as CNC -- exactly the same retry
    # this file has always done, just now running inside the worker instead
    # of inline in a sequential loop. No position-file access, no shared-
    # state mutation beyond the rate limiter (already thread-safe on its own)
    # -- available_balance is already fully consumed by Phase 1 above, so
    # there's nothing left for two workers to race over. A single symbol's
    # exception/rejection cannot block or delay any other symbol's task or
    # the eventual position-file write below.
    def _place_and_poll(item: dict) -> dict:
        sym, shares, product = item["symbol"], item["shares"], item["product"]
        ref, limit_price     = item["ref"], item["limit_price"]
        print(f"[dhan]   {_ts()} — placing {product} LIMIT BUY {shares}× {sym} @ ₹{limit_price:,.2f}"
              + ("  (DRY RUN)" if dry_run else ""))
        try:
            order_id = buy(sym, "NSE_EQ", shares,
                          order_type="LIMIT", price=limit_price, product=product, dry_run=dry_run)
        except Exception as exc:
            return {**item, "error": f"ORDER FAILED: {exc}", "log_status": "order_failed",
                    "order_id": ""}

        if dry_run:
            # Report the ACTUAL LIMIT price that would be submitted, not the
            # reference candle close (ref is only used for share sizing) --
            # this is the exact price a dry run should show as "what would
            # be placed."
            return {**item, "order_id": order_id, "fill_price": limit_price, "fill_qty": shares}

        fill_price, fill_qty, rejected, reject_reason = _poll_fill_strict(order_id)

        # The /margincalculator pre-check above can't detect MTF-ineligible
        # scrips -- confirmed live 2026-08-21: KLBRENG-B/WELSPLSOL both
        # reported 4-5x leverage there, yet the real order came back
        # REJECTED "Mtf Product Is Not Allowed For This Scrip". A second,
        # distinct MTF-only rejection reaches the same conclusion: "Buy back
        # is not allowed for delivery positions..." -- confirmed live
        # 2026-09-07 (RML) -- MTF refuses to treat this as a fresh buy
        # because the scrip already has a delivery (CNC) position on record,
        # but CNC itself has no such restriction. Retry once as CNC for
        # EITHER reason -- but ONLY these two specific, confirmed
        # MTF-ineligibility rejections, not any genuine rejection: a
        # circuit-limit breach (e.g. SHANTIGEAR, 2026-08-21, "Rate Not
        # Within Ckt Limit 309.55 To 464.25") would reject a CNC retry at
        # the same price identically, so retrying there just burns another
        # order for nothing. Also not on a plain unfilled/timeout (no seller
        # matched yet -- CNC wouldn't fix that either).
        _mtf_ineligible_reasons = ("mtf product is not allow", "buy back is not allowed")
        if (fill_qty == 0 and product == "MTF" and rejected
                and any(r in reject_reason.lower() for r in _mtf_ineligible_reasons)):
            print(f"[dhan]   MTF REJECTED ({reject_reason.strip()}) — retrying as CNC.")
            if manual_mode:
                cnc_capital_base = capital
                cnc_shares       = shares
            else:
                cnc_capital_base = capital / 2
                cnc_allocation   = compute_allocation(cnc_capital_base, n)
                cnc_shares       = compute_shares(cnc_allocation, ref)
            if cnc_shares == 0:
                print(f"[dhan]   SKIP — 0 shares at ₹{ref:,.2f} on "
                      f"₹{cnc_capital_base:,.0f}-based CNC retry.")
            else:
                try:
                    cnc_order_id = buy(sym, "NSE_EQ", cnc_shares, order_type="LIMIT",
                                        price=limit_price, product="CNC", dry_run=dry_run)
                    cnc_fill_price, cnc_fill_qty, _, _ = _poll_fill_strict(cnc_order_id)
                except Exception as exc:
                    print(f"[dhan]   CNC retry ORDER FAILED: {exc}")
                    cnc_fill_qty = 0
                if cnc_fill_qty > 0:
                    print(f"[dhan]   CNC retry filled ₹{cnc_fill_price:,.2f} × {cnc_fill_qty}")
                    return {**item, "order_id": cnc_order_id, "product": "CNC", "leverage": 0.0,
                            "shares": cnc_shares, "capital_base": cnc_capital_base,
                            "margin_required": cnc_shares * ref,
                            "fill_price": cnc_fill_price, "fill_qty": cnc_fill_qty}

        if fill_qty == 0:
            return {**item, "order_id": order_id,
                    "error": "NOT FILLED — order rejected or unconfirmed "
                             "(check broker manually, e.g. a circuit-locked stock).",
                    "log_status": "not_filled"}
        return {**item, "order_id": order_id, "fill_price": fill_price, "fill_qty": fill_qty}

    results: list[dict] = []
    if ready:
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = {executor.submit(_place_and_poll, item): item for item in ready}
            _wait_futures(futures.keys())   # do not proceed on partial completion
            for fut in futures:
                results.append(fut.result())

    # ── Phase 3 (sequential): one pass over every result, one save at the end.
    for res in results:
        sym, product = res["symbol"], res["product"]
        print(f"\n[dhan] {sym}  [{product}]")

        if "error" in res:
            print(f"[dhan]   {res['error']}")
            _append_log(trade_date, {
                "timestamp": _ts(), "symbol": sym, "quantity": res["shares"],
                "ref_price": round(res["ref"], 4), "fill_price": "",
                "leverage": res["leverage"], "margin_required": res["margin_required"],
                "order_id": res.get("order_id", ""), "status": res["log_status"],
                "product": product, "capital_base": res["capital_base"],
            })
            # An order was actually placed and rejected/never filled here --
            # distinct from the earlier Phase 1 SKIPs (no ref price, 0
            # shares, insufficient balance) which never reach this branch at
            # all. Confirmed live 2026-09-07: RML's fresh 3:21pm entry was
            # rejected ("Buy back is not allowed for delivery positions...")
            # and silently dropped -- 5 of 6 signals got an entry
            # notification, RML got none, with no way to tell from Telegram
            # alone that a signal was skipped rather than just slow to fill.
            # That specific rejection is now retried once as CNC above (see
            # _mtf_ineligible_reasons in _place_and_poll) -- this branch is
            # only reached now if the CNC retry itself also failed/0-filled.
            try:
                notify.send_entry_failed(broker=_BROKER, symbol=f"{sym} [{product}]",
                                         error_msg=res["error"], dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] entry_failed failed: {exc}", file=sys.stderr)
            n_skipped += 1
            continue

        order_id, fill_price, fill_qty = res["order_id"], res["fill_price"], res["fill_qty"]
        status = "dry_run" if dry_run else "filled"
        print(f"[dhan]   filled ₹{fill_price:,.2f} × {fill_qty}"
              + ("  (DRY RUN)" if dry_run else ""))

        _append_log(trade_date, {
            "timestamp": _ts(), "symbol": sym, "quantity": fill_qty,
            "ref_price": round(res["ref"], 4), "fill_price": round(fill_price, 4),
            "leverage": res["leverage"], "margin_required": res["margin_required"],
            "order_id": order_id, "status": status, "product": product,
            "capital_base": res["capital_base"],
        })

        positions.append({
            "broker":               _BROKER,
            "symbol":               sym,
            "entry_date":           trade_date.isoformat(),
            "reference_price":      round(res["ref"], 4),
            "shares_intended":      res["shares"],
            "actual_fill_price":    round(fill_price, 4),
            "actual_fill_quantity": fill_qty,
            "entry_order_id":       order_id,
            "status":               "open",
            "entry_timestamp":      _ts(),
            "product":              product,
            "return_pct":           res.get("return_pct"),
            "return_bucket":        res.get("return_bucket"),
        })
        try:
            notify.send_entry(broker=_BROKER, symbol=f"{sym} [{product}]", fill_price=fill_price,
                              shares=fill_qty,
                              bucket=res.get("return_bucket"), dry_run=dry_run)
        except Exception as exc:
            print(f"  [notify] entry failed: {exc}", file=sys.stderr)

        n_entered += 1

    if not dry_run and results:
        _save_long_pos(positions)   # single write for the whole batch

    print(f"\n[dhan] Entry complete. Entered: {n_entered}  Skipped: {n_skipped}")
    print(f"[dhan] Log written to {_log_path(trade_date)}")


# ══════════════════════════════════════════════════════════════════════════════
# PROFIT TARGETS 9:15am — resting 17% LIMIT sell for every open long that doesn't
# already have one. Fires at market open itself -- NSE rejects any regular
# order before 9:15:00 sharp (DH-906 "Market is Closed", confirmed live
# 2026-09-18 when this briefly ran at 9:13am), so there's no way to get real
# runway ahead of --exit-916 (fires 9:16am) via an earlier cron time; this and
# --exit-916 now fire from the same cron minute (15 9 * * 1-5), with
# check_exit_916's own internal 9:15:50/9:16:00 holds providing whatever
# buffer exists. Parallelized (below) specifically to make that buffer as
# real as possible by finishing fast rather than by starting early. Shorts
# get their own 5% cover target placed inline at open time (see _open_short
# below) -- this step only concerns long entry-side targets.
# ══════════════════════════════════════════════════════════════════════════════

def place_targets_915(dry_run: bool = False) -> None:
    positions = _load_long_pos()
    open_ps   = _open_pos(positions)

    print(f"\n{'='*60}")
    print(f"[dhan] Place targets 9:15am{'  DRY RUN' if dry_run else ''}")
    print(f"[dhan] {len(open_ps)} open position(s)")
    print(f"{'='*60}")

    if not open_ps:
        print("[dhan] No open positions — nothing to place targets for.")
        return

    # One batched call for every open position's upper circuit -- needed to
    # cap the 17% target below the day's UC (see below); batched for the same
    # reason get_ltp_batch() exists (Quote APIs are 1 req/sec). Persisted to
    # _UC_CACHE_FILE so check_exit_916/force_exit_1159 can read these SAME
    # values back later today instead of fetching UC again on demand right
    # when a short opens -- exactly the moment a live fetch is most likely to
    # collide with another one and 429 (confirmed live 2026-09-07).
    uc_cache = _fetch_upper_circuit_batch([p["symbol"] for p in open_ps])
    _save_uc_cache(uc_cache)

    # ── Phase 1 (sequential): resolve target price for every position that
    # needs one -- pure computation, no API calls -- building the task list
    # the wave below fires concurrently. Was previously the one stage in this
    # pipeline still doing its Order-API calls one-by-one in a loop; ported
    # to the same resolve-then-fire shape check_exit_916/force_exit_1159/
    # square_off_239 already use, chunked at MAX_ORDER_CALLS_PER_SECOND.
    tasks: list[dict] = []
    n_skipped = 0
    for pos in open_ps:
        sym = pos["symbol"]
        if pos.get("target_order_id"):
            print(f"[dhan] {sym} — target already placed ({pos['target_order_id']}), skipping.")
            continue

        product      = pos.get("product", "MTF")
        is_partial   = pos["status"] == "partial_exit_916_nodata"
        qty          = (int(pos["shares_remaining"]) if is_partial
                        else int(pos["actual_fill_quantity"]))
        fill_price   = float(pos["actual_fill_price"] or 0)

        # Target is 17% above fill, OR 0.5% below the day's upper circuit,
        # WHICHEVER IS LOWER -- a plain 17% target can sit above the UC on
        # a stock that's already run hard (confirmed live 2026-08-20:
        # GOPAL's UC was Rs 317.25 but its 17% target computed to
        # Rs 338.60, and Dhan rejected the order outright since a LIMIT
        # sell can never legally trade above the circuit). Same 0.995
        # safety margin already used for the mirrored-short stop-loss
        # elsewhere in this file, not a new convention.
        seventeen_pct_target = _tick_round(sym, fill_price * 1.17)
        uc = uc_cache.get(sym)
        if uc is not None:
            uc_capped_target = _tick_round(sym, uc * 0.995)
            target_price = min(seventeen_pct_target, uc_capped_target)
            if target_price < seventeen_pct_target:
                print(f"[dhan]   17% target ₹{seventeen_pct_target:,.2f} exceeds UC ₹{uc:,.2f} "
                      f"— capped to ₹{target_price:,.2f} (0.5% below UC) instead.")
        else:
            target_price = seventeen_pct_target
            print(f"[dhan]   !! UC unavailable for {sym} — using uncapped 17% target "
                  f"₹{target_price:,.2f}; may be rejected if it's above the real UC.")

        tasks.append({"pos": pos, "sym": sym, "product": product, "qty": qty,
                      "target_price": target_price})

    # ── Wave (batched-concurrent): place every resting target sell. Worker
    # never lets an exception escape (see _run_batch's contract) -- returns
    # an "error" marker instead, applied sequentially below.
    def _place_fn(task: dict) -> dict:
        try:
            order_id = _sell_margin_safe(task["sym"], "NSE_EQ", task["qty"],
                                         task["target_price"], task["product"], dry_run)
            return {**task, "order_id": order_id}
        except Exception as exc:
            return {**task, "error": str(exc)}

    results: list[dict] = []
    for batch_results in _run_in_chunks(tasks, _place_fn):
        results.extend(batch_results)

    # ── Sequential apply (once for the whole run, not per position): every
    # field update + notify call, then exactly ONE _save_long_pos() -- same
    # "no position-file write from inside a worker thread" rule the rest of
    # this file follows (check_exit_916/force_exit_1159/square_off_239).
    n_placed = 0
    dirty = False
    for res in results:
        sym, product = res["sym"], res["product"]
        print(f"\n[dhan] {sym}  [{product}]  qty={res['qty']}  target=₹{res['target_price']:,.2f}")

        if "error" in res:
            print(f"[dhan]   !! target placement failed for {sym}: {res['error']}. Skipping.")
            n_skipped += 1
            continue

        pos = res["pos"]
        pos["target_order_id"] = res["order_id"]
        pos["target_price"]    = res["target_price"]
        dirty = True
        print(f"[dhan]   target placed — order {res['order_id']}")
        n_placed += 1

    if not dry_run and dirty:
        _save_long_pos(positions)

    print(f"\n[dhan] Place targets complete. Placed: {n_placed}  Skipped: {n_skipped}.")


# ── Stale-exit reconciliation ───────────────────────────────────────────────────
# Added 2026-10-19 after the SAME underlying bug closed out YUKEN, KOTIC, MMWL
# (twice), SUNCLAY, INDOKEM, and SIMPLEXINF without this process ever noticing:
# a sell order places fine and partially fills within the ~15s WS+REST
# confirmation window (_poll_fill_ws_first/_poll_fill_safe), times out, then
# fully fills on its own anywhere from seconds to ~5 minutes later. The
# position sits at status="open" forever after that -- nothing was ever
# re-checking it. This cannot be fixed by waiting longer synchronously (orders
# have taken up to 5 minutes to fill; blocking a whole exit-stage batch that
# long defeats the point of polling at all).
#
# Deliberately its OWN CLI entry point (--reconcile) and its own cron line
# (9:12am, 3 min before place_targets_915) rather than being called inline
# from place_targets_915/check_exit_916/force_exit_1159:
#   1. Hooking it into place_targets_915 directly broke that function's own
#      test suite -- test_targets.py deliberately constructs many
#      local-qty != broker-qty fixtures to test the PRE-EXISTING mismatch
#      detection in check_exit_916/force_exit_1159, none of which mock
#      security_id()/dhan.charges.get_trades() (this function's own real
#      broker-trade lookups), so every one of those fixtures fired a real,
#      unmocked network call -- confirmed live: test_targets.py jumped from
#      ~9s to ~190s.
#   2. check_exit_916/force_exit_1159 each run once PER BUCKET (up to 3x/day
#      each) -- inlining it there would redundantly re-sweep the exact same
#      full open-position list up to 9x/day for no benefit.
#   3. place_targets_915 is timing-sensitive (profit targets must land at
#      9:15 sharp -- NSE rejects regular orders before then, see this
#      file's own notes elsewhere); an unbounded number of real broker/
#      trade-lookup calls ahead of it risks delaying that.
# A same-day timeout is therefore caught by TOMORROW morning's 9:12
# reconciliation run, not same-day -- acceptable, since the broker side is
# already correctly resolved either way; only our own bookkeeping lags by at
# most one trading day, same as every instance found so far.
def _reconcile_stale_exits(positions: list, dry_run: bool = False) -> list:
    """For every open long position, compares local qty against the broker's
    REAL current holding (_broker_qty). Equal -> genuinely still open, left
    untouched. Broker lower -> already sold at some point; the real fill is
    pulled from Dhan's own historical /trades API (never guessed/estimated),
    matched by securityId + SELL across [entry_date, today]. Closed out as
    status="exited_reconciled" -- deliberately distinct from exited_916/1159/
    manual, since which cron stage actually placed the original sell was lost
    the moment its order id got discarded on timeout; honest that this is an
    auto-recovered fill, not a label guess. A sold quantity that doesn't
    exactly match the broker-vs-local delta, or a broker qty HIGHER than
    local, is left alone and flagged for manual review instead of guessed --
    same "don't guess" rule as every other defensive check in this file.
    Long-side only -- squaring off a mirrored short (square_off_239) uses a
    different schema (positions_dhan_short.json) and hasn't shown this bug;
    not touched here."""
    dirty = False
    for p in _open_pos(positions):
        sym       = p["symbol"]
        product   = p.get("product", "CNC")
        local_qty = p.get("actual_fill_quantity", 0)
        try:
            bqty, _ = _broker_qty(sym, product)
        except Exception as exc:
            print(f"[dhan]   !! reconcile: broker qty check failed for {sym}: {exc}")
            continue

        if bqty == local_qty:
            continue
        if bqty > local_qty:
            print(f"[dhan]   !! reconcile: {sym} broker={bqty} > local={local_qty} -- "
                  f"unexpected, leaving as-is, manual review required.")
            continue

        try:
            import dhan.charges as _dhan_charges
            sid       = str(security_id(sym))
            today_str = datetime.now(_IST).strftime("%Y-%m-%d")
            trades    = _dhan_charges.get_trades(p["entry_date"], today_str)
            sells     = [t for t in trades if str(t.get("securityId")) == sid
                        and t.get("transactionType") == "SELL"]
        except Exception as exc:
            print(f"[dhan]   !! reconcile: trade lookup failed for {sym}: {exc} -- "
                  f"manual review required.")
            continue

        sold_qty = sum(int(t["tradedQuantity"]) for t in sells)
        if sold_qty != local_qty - bqty:
            print(f"[dhan]   !! reconcile: {sym} broker delta={local_qty - bqty} but "
                  f"/trades shows {sold_qty} sold -- mismatch, manual review required.")
            continue

        total_value = sum(t["tradedQuantity"] * t["tradedPrice"] for t in sells)
        exit_price  = total_value / sold_qty
        last_trade  = max(sells, key=lambda t: t["exchangeTime"])
        fill_price  = p["actual_fill_price"]
        pnl         = (exit_price - fill_price) * sold_qty
        ret_pct     = (exit_price - fill_price) / fill_price * 100 if fill_price else 0

        print(f"[dhan]   RECONCILED — {sym} was already sold at the broker "
              f"({sold_qty}@₹{exit_price:,.2f}, last fill {last_trade['exchangeTime']}) "
              f"but was never confirmed here. Closing out as exited_reconciled.")

        if not dry_run:
            p.update({
                "status":                    "exited_reconciled",
                "exit_price_reconciled":     round(exit_price, 4),
                "exit_order_ids_reconciled": [t["orderId"] for t in sells],
                "exit_timestamp_reconciled": f"{last_trade['exchangeTime']}+05:30",
                "exit_note": ("Auto-reconciled: broker showed fewer shares than our "
                               "records; real fill recovered from Dhan's /trades API, "
                               "not guessed. The original exit stage is unknown -- a "
                               "sell this bot placed filled after our confirmation poll "
                               "gave up, same as YUKEN/KOTIC/MMWL/SUNCLAY/INDOKEM/"
                               "SIMPLEXINF before it -- but which cron stage placed it "
                               "was lost when the timeout discarded the order id."),
                "realized_return_pct":       round(ret_pct, 4),
                "realized_pnl":              round(pnl, 2),
            })
            dirty = True

    if dirty and not dry_run:
        _save_long_pos(positions)
    return positions


# ══════════════════════════════════════════════════════════════════════════════
# EXIT — mirrors zerodha/run_trades_mtf.py's check_exit_916_mtf / force_exit_1159_mtf
# ══════════════════════════════════════════════════════════════════════════════

def check_exit_916(dry_run: bool = False, bucket: str = None) -> None:
    if bucket is None:
        sys.exit("[dhan] check_exit_916 requires --bucket (5-10/10-15/15-20) -- no legacy fallback.")
    bucket_label = bucket
    sched        = RETURN_BUCKETS[bucket_label]
    print(f"\n{'='*60}")
    print(f"[dhan] Exit check [{bucket_label}]{'  DRY RUN' if dry_run else ''}")
    print(f"{'='*60}")

    _hold_until(*sched["exit_916_prep"], f"check_exit_916[{bucket_label}] prep")

    # ── Prep step, pinned to this bucket's own prep instant: position load +
    # Order Book snapshot + UC-cache read. None of this is price-dependent --
    # safe to resolve up to 10s before the fire instant below (see
    # _hold_until's module note).
    print(f"[dhan]   TIMING check_exit_916[{bucket_label}] prep-step start: {_ts()}")   # TEMP verification timing
    positions = _load_long_pos()
    open_ps   = [p for p in _open_pos(positions) if _bucket_of(p) == bucket_label]
    print(f"[dhan] {len(open_ps)} open position(s) in bucket {bucket_label}")

    if not open_ps:
        print("[dhan] No open positions — nothing to check.")
        return

    # ── Target-status pre-check (single call): every open position's target
    # order status now comes from ONE GET /orders (Order Book) call, not one
    # GET /orders/{id} per position -- same pattern square_off_239 already
    # uses for its cover/stop OCO check. If this one call itself fails,
    # nothing about ANY position's target status can be trusted, so every
    # position with a target_order_id is skipped for manual review in the
    # loop below rather than guessed (matches square_off_239's exact
    # fail-closed handling).
    try:
        order_by_id = {o.get("orderId"): o for o in _dhan_get_orders()}
        orders_ok   = True
    except Exception as exc:
        print(f"[dhan]   !! Order Book fetch failed: {exc} -- cannot verify any target "
              f"status this run. Positions with a resting target will be skipped — "
              f"manual review required.")
        order_by_id = {}
        orders_ok   = False

    # UC cache read here too (see _circuit_cache_for's prefetched param) --
    # same file place_targets_915 wrote at 9:15am, read once now instead of
    # again at the fire instant below.
    uc_cache_prefetched = _load_uc_cache()

    # Pre-compute every open position's mirrored-short margin check here too
    # -- see _precompute_short_margins' own docstring for why this is the
    # one deliberate exception to "nothing price-dependent before the fire
    # hold" in this file.
    margin_index = _precompute_short_margins(open_ps)

    _hold_until(*sched["exit_916_fire"], f"check_exit_916[{bucket_label}] fire")

    # ── Fire step, pinned to this bucket's own fire instant: fresh LTP,
    # then the actual decision/sell/short logic -- unchanged from here down
    # except for what now reads from the prep step's already-fetched values
    # instead of fetching them itself.
    print(f"[dhan]   TIMING check_exit_916[{bucket_label}] fire-step start: {_ts()}")   # TEMP verification timing

    # One batched call for every open position's LTP, not one call per symbol
    # in the loop below -- Dhan's Quote APIs are 1 req/sec, so N sequential
    # single-symbol calls reliably 429 on the 2nd+ symbol (see get_ltp's
    # docstring). A symbol missing from this dict is treated identically to
    # get_ltp() raising -- falls into the existing no-data fallback branch.
    ltp_cache = get_ltp_batch([p["symbol"] for p in open_ps])

    dirty = False   # any in-memory mutation this run -- decides whether to save at the end

    # ── Phase 1 (sequential): target-hit checks resolve immediately in place
    # (no new order -- just recording an already-completed fill), and the
    # no-data/pnl-gate decision for everything else. Builds a list of
    # per-symbol exit tasks to run in parallel below; positions that hit
    # their target or are held for 11:59 never enter that list.
    _phase1_start = time.monotonic()   # TEMP verification timing -- see module note near the top of this function's caller
    tasks: list[dict] = []
    for pos in open_ps:
        sym        = pos["symbol"]
        product    = pos.get("product", "MTF")
        fill_price = float(pos["actual_fill_price"] or 0)
        is_partial = pos["status"] == "partial_exit_916_nodata"
        qty        = (int(pos["shares_remaining"]) if is_partial
                      else int(pos["actual_fill_quantity"]))

        print(f"\n[dhan] {sym}  [{product}]  fill=₹{fill_price:,.2f}  qty={qty}")

        # Target-order status check, BEFORE the existing no_data/pnl_live branches.
        # If the resting 17% target already TRADED (placed by place_targets_915 at
        # 9:15am), close the position from the target's own fill and skip the rest
        # of this position's processing entirely -- no LTP check, no market sell.
        target_oid = pos.get("target_order_id")
        if target_oid:
            if not orders_ok:
                print(f"[dhan]   !! target status check failed for {sym}: Order Book fetch "
                      f"failed this run. Skipping {sym} — manual review required.")
                continue
            t_status = order_by_id.get(target_oid)
            if t_status is None:
                print(f"[dhan]   !! target_order_id {target_oid} not found in today's Order "
                      f"Book. Skipping {sym} — manual review required.")
                continue
            if (t_status.get("orderStatus") or "").upper() == "TRADED":
                ep  = float(t_status.get("averageTradedPrice") or 0)
                eq  = int(t_status.get("filledQty") or 0) or qty
                pnl = (ep - fill_price) * eq
                ret = (ep - fill_price) / fill_price * 100 if fill_price else 0
                pos.update({
                    "status":              "exited_916",
                    "exit_price_916":      round(ep, 4),
                    "exit_order_id_916":   target_oid,
                    "exit_timestamp_916":  _ts(),
                    "realized_return_pct": round(ret, 4),
                    "realized_pnl":        round(pnl, 2),
                })
                dirty = True
                print(f"[dhan]   TARGET HIT — exited ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
                try:
                    notify.send_target_hit(broker=_BROKER, symbol=f"{sym} [{product}]", stage="916",
                                           exit_price=ep, return_pct=ret, pnl=pnl,
                                           bucket=bucket, dry_run=dry_run)
                except Exception as exc:
                    print(f"  [notify] target_hit failed: {exc}", file=sys.stderr)
                # No mirrored short here -- a stock that just ran +17% to hit its
                # resting target is exactly the one most likely to keep running
                # into an upper circuit, where a short can't be covered (no
                # sellers at UC). Only the no-data-fallback and forced/live-P&L
                # sell branches below still open a mirrored short.
                continue
            # Not traded -- falls through into the branches below, each of which
            # cancels this resting target before it does anything of its own.

        no_data  = False
        pnl_live = 0.0
        try:
            if sym not in ltp_cache:
                raise ValueError(f"[dhan] No LTP found for {sym}.")
            ltp      = ltp_cache[sym]
            pnl_live = (ltp - fill_price) * qty
            print(f"[dhan]   LTP: ₹{ltp:,.2f}  live P&L: ₹{pnl_live:+,.2f}")
        except Exception as exc:
            print(f"[dhan]   no LTP available: {exc}")
            no_data = True

        if no_data:
            half   = math.floor(qty / 2)
            remain = qty - half
            if half == 0:
                print(f"[dhan]   qty too small to halve — holding until 11:59am.")
                continue
            # LTP is unavailable in this branch by definition (that's why we're
            # here) -- anchor the LIMIT price on the recorded fill price instead,
            # same fallback pattern as the entry order's own LTP-unavailable case.
            fallback_limit = _tick_round(sym, fill_price * 0.995)
            tasks.append({"kind": "fallback", "pos": pos, "sym": sym, "product": product,
                         "fill_price": fill_price, "check_qty": qty, "qty": half, "remain": remain,
                         "sell_limit": fallback_limit,
                         "target_oid": target_oid, "target_price": pos.get("target_price")})
            continue

        if pnl_live > 0:
            print(f"[dhan]   P&L positive — queuing sell of {qty}")
            sell_limit = _tick_round(sym, ltp * 0.995)
            tasks.append({"kind": "full", "pos": pos, "sym": sym, "product": product,
                         "fill_price": fill_price, "check_qty": qty, "qty": qty,
                         "sell_limit": sell_limit, "target_oid": target_oid})
        else:
            print(f"[dhan]   P&L ≤ 0 (₹{pnl_live:+,.2f}) — holding for 11:59am forced exit.")

    # TEMP verification timing -- see this session's request to confirm
    # actual before/after latency from the batched target-status lookup
    # above. Remove once the before/after numbers are captured.
    print(f"[dhan]   TIMING check_exit_916 Phase 1: {time.monotonic() - _phase1_start:.3f}s "
          f"for {len(open_ps)} position(s)")

    # Phase 1's target-hit updates (if any) are complete now -- persist them
    # before any chunk work begins below, independent of whether `tasks` ends
    # up empty (e.g. every open position hit its target -- there would be no
    # chunk to piggyback a save on otherwise).
    if not dry_run and dirty:
        _save_long_pos(positions)

    # Circuit-limit lookup (Part 1) for every task candidate -- not every task
    # will actually reach the mirrored-short step below, but we don't know
    # which will until each chunk's exit fires, so every candidate is covered
    # now rather than guessing. Resolves from the prep step's already-loaded
    # uc_cache_prefetched (see _hold_until/_circuit_cache_for's prefetched
    # param) instead of re-reading the file here -- place_targets_915 already
    # fetched every open position's UC at 9:15am, so this is normally a pure
    # in-memory lookup with zero live Quote-API calls, not a fresh fetch
    # racing the same 1/sec budget every other quote call in this run needs.
    circuit_cache: dict[str, float] = {}
    short_balance = _BalanceTracker(None)
    if tasks:
        circuit_cache = _circuit_cache_for([t["sym"] for t in tasks], prefetched=uc_cache_prefetched)
        # One-time INTRADAY-short balance fetch for this whole stage-run,
        # tracked thread-safely across every chunk below (Part 3) -- the
        # concurrent equivalent of the old sequential available_balance
        # threading, now safe for multiple _open_short_core() calls to share
        # at once (see _BalanceTracker).
        short_balance = _BalanceTracker(_available_balance())

    # ── Wave 1 (batched-concurrent): cancel every task's stale target (one
    # concurrent burst per batch), THEN -- only once that batch's cancels are
    # all confirmed -- sell every task in that same batch (a second,
    # separate concurrent burst; includes fill polling and, for a no-data
    # fallback task, its fresh-target-remainder placement). See
    # _run_exit_wave1's docstring and the module note on the wave-based
    # redesign above MAX_ORDER_CALLS_PER_SECOND's definition -- every
    # position in a batch performs the SAME action before any position moves
    # to the next, so a concurrent Order-API burst never mixes call types
    # from different positions. No position-file access inside either
    # worker; the sequential apply step below does every field update and
    # this wave's one write.
    def _cancel_fn(task: dict) -> None:
        sym, target_oid = task["sym"], task["target_oid"]
        if target_oid:
            try:
                _dhan_cancel_order(target_oid)
            except Exception as exc:
                print(f"[dhan]   target cancel failed for {sym} (may already be filled/cancelled): {exc}")
        return None

    def _sell_fn(task: dict) -> dict:
        try:
            sym, product, fill_price, qty = task["sym"], task["product"], task["fill_price"], task["qty"]
            target_oid = task["target_oid"]

            exch = "NSE_EQ"
            if not dry_run:
                bqty, exch = _broker_qty(sym, product)
                if bqty != task["check_qty"]:
                    return {**task, "error": f"!! MISMATCH — local={task['check_qty']} broker={bqty}. "
                                              f"Skipping {sym} — manual review required."}

            try:
                oid = _sell_margin_safe(sym, exch, qty, task["sell_limit"], product, dry_run)
            except Exception as exc:
                kind_label = "fallback sell" if task["kind"] == "fallback" else "sell"
                return {**task, "error": f"{kind_label} failed: {exc}"}

            ep, eq = (fill_price, qty) if dry_run else _poll_fill_ws_first(oid, fill_price, qty)
            if eq == 0:
                err = ("NOT FILLED — fallback sell rejected, position left open." if task["kind"] == "fallback"
                       else "NOT FILLED — sell rejected, position left open.")
                return {**task, "error": err}

            result = {**task, "oid": oid, "ep": ep, "eq": eq, "exch": exch}

            # No-data-fallback remainder: fresh target at the SAME price,
            # placed here (still the sell sub-step -- a fresh SELL-side
            # target order is the same call TYPE as the exit sell itself,
            # not a different one this wave split needs to separate out).
            if task["kind"] == "fallback" and task["remain"] > 0 and target_oid and task.get("target_price"):
                try:
                    result["new_target_oid"] = _sell_margin_safe(sym, exch, task["remain"],
                                                                  task["target_price"], product, dry_run)
                except Exception as exc:
                    result["fresh_target_error"] = str(exc)

            return result
        except Exception as exc:
            return {**task, "error": f"!! task crashed unexpectedly: {exc}"}

    print(f"[dhan]   TIMING check_exit_916 first order-affecting API call (Wave 1 start): "
          f"{_ts()}")   # TEMP verification timing
    wave1_results: list[dict] = []
    for batch_results in _run_exit_wave1(tasks, _cancel_fn, _sell_fn):
        wave1_results.extend(batch_results)

    # ── Sequential apply for Wave 1 (once per whole run, not per batch): every
    # field update + notify call, then exactly ONE _save_long_pos() -- the
    # first of check_exit_916's 3 total write-points this run (Wave 1 sold
    # status, Wave 2 short-open rows, Wave 3 target/SL order IDs).
    wave1_dirty = False
    sold_tasks: list[dict] = []   # feeds Wave 2 -- everything actually sold in Wave 1
    for res in wave1_results:
        sym, product, pos, fill_price = res["sym"], res["product"], res["pos"], res["fill_price"]
        print(f"\n[dhan] {sym}  [{product}]")

        if "error" in res:
            print(f"[dhan]   {res['error']}")
            continue

        ep, eq = res["ep"], res["eq"]
        wave1_dirty = True

        if res["kind"] == "fallback":
            remain = res["remain"]
            pos.update({
                "status":             "partial_exit_916_nodata",
                "shares_exited_916":  eq,
                "shares_remaining":   remain,
                "exit_price_916":     round(ep, 4),
                "exit_order_id_916":  res["oid"],
                "exit_timestamp_916": _ts(),
            })
            print(f"[dhan]   NO-DATA FALLBACK — sold {eq}  ₹{ep:,.2f}")
            if "new_target_oid" in res:
                pos["target_order_id"] = res["new_target_oid"]
                print(f"[dhan]   fresh target placed for remaining {remain} "
                      f"@ ₹{res['target_price']:,.2f} — order {res['new_target_oid']}")
            elif "fresh_target_error" in res:
                print(f"[dhan]   !! fresh target placement failed for {sym}: {res['fresh_target_error']}")
            try:
                notify.send_exit_916_nodata(broker=_BROKER, symbol=f"{sym} [{product}]",
                                            shares_exited=eq, shares_remaining=remain,
                                            exit_price=ep, bucket=bucket, dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] exit_916_nodata failed: {exc}", file=sys.stderr)
        else:
            pnl     = (ep - fill_price) * eq
            ret_act = (ep - fill_price) / fill_price * 100 if fill_price else 0
            pos.update({
                "status":              "exited_916",
                "exit_price_916":      round(ep, 4),
                "exit_order_id_916":   res["oid"],
                "exit_timestamp_916":  _ts(),
                "realized_return_pct": round(ret_act, 4),
                "realized_pnl":        round(pnl, 2),
            })
            print(f"[dhan]   exited ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
            try:
                notify.send_exit_916(broker=_BROKER, symbol=f"{sym} [{product}]", exit_price=ep,
                                     return_pct=ret_act, pnl=pnl, bucket=bucket, dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] exit_916 failed: {exc}", file=sys.stderr)

        sold_tasks.append(res)

    if not dry_run and wave1_dirty:
        _save_long_pos(positions)

    # ── Wave 2 (batched-concurrent): open the mirrored short for everything
    # sold in Wave 1 -- one Order-API call TYPE (short-open sell) per burst,
    # nothing else. Shares the same _BalanceTracker across every batch this
    # wave, same as before the wave split (Part 3).
    def _short_place_fn(res: dict) -> dict | None:
        ret_pct = _long_return_pct(res)
        if ret_pct < LONG_RETURN_GATE_PCT:
            print(f"[dhan]   SHORT SKIP — {res['sym']}: long return {ret_pct:+.2f}% "
                  f"below {LONG_RETURN_GATE_PCT:.0f}% gate, no mirrored short opened.")
            return None
        return _open_short_place(res["sym"], res["eq"], "916", dry_run,
                                 ltp=ltp_cache.get(res["sym"]), balance=short_balance,
                                 precomputed_margins=margin_index,
                                 return_bucket=_bucket_of(res["pos"]))

    wave2_rows: list[dict] = []
    for batch_results in _run_in_chunks(sold_tasks, _short_place_fn):
        wave2_rows.extend([r for r in batch_results if r is not None])

    short_positions = None
    if wave2_rows:
        short_positions = _load_short_pos()
        short_positions.extend(wave2_rows)
        if not dry_run:
            _save_short_pos(short_positions)
        print(f"\n[dhan] Opened {len(wave2_rows)} mirrored short(s).")

    # ── Settle buffer: one pause between the short-open wave and the
    # target/stop-loss wave, giving the exchange a moment to register the
    # new short before orders referencing it are placed. Only paid once per
    # run (not per batch -- BATCH_SLEEP_SECONDS already covers that), and
    # only if anything actually opened.
    if wave2_rows:
        time.sleep(SHORT_SETTLE_BUFFER_SECONDS)

    # ── Wave 3 (batched-concurrent): place the cover-target + stop-loss for
    # every short Wave 2 opened -- one Order-API call TYPE (target/SL buys)
    # per burst. Each worker mutates and returns the SAME row object Wave 2
    # already appended to short_positions, so the single save below already
    # reflects every batch's updates without needing to re-load the file.
    def _protect_fn(row: dict) -> dict:
        return _open_short_protect(row, dry_run, circuit=circuit_cache.get(row["symbol"]))

    for _ in _run_in_chunks(wave2_rows, _protect_fn):
        pass   # each worker mutates its row in place; nothing further to apply here

    if wave2_rows and not dry_run:
        _save_short_pos(short_positions)

    print(f"\n[dhan] Exit check 9:16am complete.")


def force_exit_1159(dry_run: bool = False, bucket: str = None) -> None:
    if bucket is None:
        sys.exit("[dhan] force_exit_1159 requires --bucket (5-10/10-15/15-20) -- no legacy fallback.")
    bucket_label = bucket
    sched        = RETURN_BUCKETS[bucket_label]
    print(f"\n{'='*60}")
    print(f"[dhan] Force exit [{bucket_label}]{'  DRY RUN' if dry_run else ''}")
    print(f"{'='*60}")

    _hold_until(*sched["exit_1159_prep"], f"force_exit_1159[{bucket_label}] prep")

    # ── Prep step, pinned to this bucket's own prep instant -- see
    # check_exit_916's matching note.
    print(f"[dhan]   TIMING force_exit_1159[{bucket_label}] prep-step start: {_ts()}")   # TEMP verification timing
    positions = _load_long_pos()
    open_ps   = [p for p in _open_pos(positions) if _bucket_of(p) == bucket_label]
    print(f"[dhan] {len(open_ps)} position(s) still open in bucket {bucket_label}")

    if not open_ps:
        print("[dhan] All positions already exited — nothing to force-close.")
        try:
            notify.send_nothing_open_at_1159(broker=_BROKER)
        except Exception as exc:
            print(f"  [notify] nothing_open_at_1159 failed: {exc}", file=sys.stderr)
        _daily_summary(positions, 0, dry_run)
        return

    # ── Target-status pre-check (single call) -- see the matching comment in
    # check_exit_916. Same fail-closed handling: if the one Order Book call
    # fails, every position with a target_order_id is skipped for manual
    # review below rather than guessed.
    try:
        order_by_id = {o.get("orderId"): o for o in _dhan_get_orders()}
        orders_ok   = True
    except Exception as exc:
        print(f"[dhan]   !! Order Book fetch failed: {exc} -- cannot verify any target "
              f"status this run. Positions with a resting target will be skipped — "
              f"manual review required.")
        order_by_id = {}
        orders_ok   = False

    # UC cache read here too -- see check_exit_916's matching note.
    uc_cache_prefetched = _load_uc_cache()

    # Pre-compute every still-open position's mirrored-short margin check
    # here too -- see check_exit_916's matching note / _precompute_short_margins.
    margin_index = _precompute_short_margins(open_ps)

    _hold_until(*sched["exit_1159_fire"], f"force_exit_1159[{bucket_label}] fire")

    # ── Fire step, pinned to this bucket's own fire instant -- see
    # check_exit_916's matching note.
    print(f"[dhan]   TIMING force_exit_1159[{bucket_label}] fire-step start: {_ts()}")   # TEMP verification timing

    n_force = 0
    dirty   = False

    # One batched call for every still-open position's LTP -- see the matching
    # comment in check_exit_916.
    ltp_cache = get_ltp_batch([p["symbol"] for p in open_ps])

    # ── Phase 1 (sequential): target-hit checks resolve immediately in place;
    # everything else queues an unconditional force-sell task (no P&L gate at
    # this stage -- unlike 9:16, every remaining open position sells here).
    _phase1_start = time.monotonic()   # TEMP verification timing -- see check_exit_916's matching note
    tasks: list[dict] = []
    for pos in open_ps:
        sym        = pos["symbol"]
        product    = pos.get("product", "MTF")
        fill_price = float(pos["actual_fill_price"] or 0)
        is_partial = pos["status"] == "partial_exit_916_nodata"
        qty        = (int(pos["shares_remaining"]) if is_partial
                      else int(pos["actual_fill_quantity"]))

        print(f"\n[dhan] {sym}  [{product}]  qty={qty}")

        # Target-order status check, same pattern as check_exit_916: TRADED ->
        # close from the target's own fill and skip; not traded -> cancel it,
        # then proceed into the existing unconditional force-sell below (no
        # branching needed here since 11:59 has no P&L gate to begin with).
        target_oid = pos.get("target_order_id")
        if target_oid:
            if not orders_ok:
                print(f"[dhan]   !! target status check failed for {sym}: Order Book fetch "
                      f"failed this run. Skipping {sym} — manual review required.")
                continue
            t_status = order_by_id.get(target_oid)
            if t_status is None:
                print(f"[dhan]   !! target_order_id {target_oid} not found in today's Order "
                      f"Book. Skipping {sym} — manual review required.")
                continue
            if (t_status.get("orderStatus") or "").upper() == "TRADED":
                ep = float(t_status.get("averageTradedPrice") or 0)
                eq = int(t_status.get("filledQty") or 0) or qty
                if is_partial:
                    s916 = int(pos.get("shares_exited_916") or 0)
                    p916 = float(pos.get("exit_price_916") or fill_price)
                    pnl  = (p916 - fill_price) * s916 + (ep - fill_price) * eq
                    tot  = int(pos["actual_fill_quantity"])
                    ret  = pnl / (fill_price * tot) * 100 if fill_price and tot else 0
                else:
                    pnl = (ep - fill_price) * eq
                    ret = (ep - fill_price) / fill_price * 100 if fill_price else 0
                pos.update({
                    "status":               "exited_1159",
                    "exit_price_1159":      round(ep, 4),
                    "exit_order_id_1159":   target_oid,
                    "exit_timestamp_1159":  _ts(),
                    "realized_return_pct":  round(ret, 4),
                    "realized_pnl":         round(pnl, 2),
                })
                dirty = True
                print(f"[dhan]   TARGET HIT — closed ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
                try:
                    notify.send_target_hit(broker=_BROKER, symbol=f"{sym} [{product}]", stage="1159",
                                           exit_price=ep, return_pct=ret, pnl=pnl,
                                           bucket=bucket, dry_run=dry_run)
                except Exception as exc:
                    print(f"  [notify] target_hit failed: {exc}", file=sys.stderr)
                # No mirrored short here -- see the matching comment in check_exit_916.
                n_force += 1
                continue
            # Not traded -- the actual cancel moves into Wave 1's concurrent
            # cancel sub-step below (batched with every other task's cancel
            # in the same burst), not fired here sequentially -- see the
            # module note on the wave-based redesign above
            # MAX_ORDER_CALLS_PER_SECOND's definition.

        if sym in ltp_cache:
            exit_ltp = ltp_cache[sym]
        else:
            exit_ltp = fill_price
            print(f"[dhan]   live LTP unavailable — using fill price ₹{fill_price:,.2f} "
                  f"as the limit-price anchor instead.")
        sell_limit = _tick_round(sym, exit_ltp * 0.995)

        tasks.append({"pos": pos, "sym": sym, "product": product, "fill_price": fill_price,
                      "qty": qty, "is_partial": is_partial, "sell_limit": sell_limit,
                      "target_oid": target_oid})

    # TEMP verification timing -- see check_exit_916's matching note.
    print(f"[dhan]   TIMING force_exit_1159 Phase 1: {time.monotonic() - _phase1_start:.3f}s "
          f"for {len(open_ps)} position(s)")

    # Phase 1's target-hit updates (if any) are complete now -- persist them
    # before any chunk work begins, independent of whether `tasks` ends up
    # empty (see the matching note in check_exit_916).
    if not dry_run and dirty:
        _save_long_pos(positions)

    # Circuit-limit lookup (Part 1) + one-time INTRADAY-short balance fetch
    # (Part 3), same reasoning as check_exit_916 -- resolves from the prep
    # step's already-loaded uc_cache_prefetched, only live-fetching a gap.
    circuit_cache: dict[str, float] = {}
    short_balance = _BalanceTracker(None)
    if tasks:
        circuit_cache = _circuit_cache_for([t["sym"] for t in tasks], prefetched=uc_cache_prefetched)
        short_balance = _BalanceTracker(_available_balance())

    # ── Wave 1 (batched-concurrent): cancel every task's stale target (one
    # concurrent burst per batch), THEN -- only once that batch's cancels are
    # all confirmed -- force-sell every task in that same batch (a second,
    # separate concurrent burst; includes fill polling). No P&L gate here
    # (unlike 9:16, no "kind"/fallback distinction -- every task is a plain
    # unconditional sell). See check_exit_916's matching Wave 1 for the full
    # reasoning; identical shape, reused via _run_exit_wave1.
    def _cancel_fn(task: dict) -> None:
        sym, target_oid = task["sym"], task["target_oid"]
        if target_oid:
            try:
                _dhan_cancel_order(target_oid)
            except Exception as exc:
                print(f"[dhan]   target cancel failed for {sym} (may already be filled/cancelled): {exc}")
        return None

    def _sell_fn(task: dict) -> dict:
        try:
            sym, product, fill_price, qty = task["sym"], task["product"], task["fill_price"], task["qty"]

            exch = "NSE_EQ"
            if not dry_run:
                bqty, exch = _broker_qty(sym, product)
                if bqty != qty:
                    return {**task, "error": f"!! MISMATCH — local={qty} broker={bqty}. "
                                              f"Skipping {sym} — manual review required."}

            try:
                oid = _sell_margin_safe(sym, exch, qty, task["sell_limit"], product, dry_run)
            except Exception as exc:
                return {**task, "error": f"sell failed: {exc}"}

            ep, eq = (fill_price, qty) if dry_run else _poll_fill_ws_first(oid, fill_price, qty)
            if eq == 0:
                return {**task, "error": f"!! NOT FILLED — force-exit sell rejected for {sym}. "
                                          f"Position left as-is — manual review required."}

            return {**task, "oid": oid, "ep": ep, "eq": eq}
        except Exception as exc:
            return {**task, "error": f"!! task crashed unexpectedly: {exc}"}

    print(f"[dhan]   TIMING force_exit_1159 first order-affecting API call (Wave 1 start): "
          f"{_ts()}")   # TEMP verification timing
    wave1_results: list[dict] = []
    for batch_results in _run_exit_wave1(tasks, _cancel_fn, _sell_fn):
        wave1_results.extend(batch_results)

    # ── Sequential apply for Wave 1 (once per whole run): every field
    # update + notify call, then exactly ONE _save_long_pos().
    wave1_dirty = False
    sold_tasks: list[dict] = []   # feeds Wave 2 -- everything actually force-sold in Wave 1
    for res in wave1_results:
        sym, product, pos = res["sym"], res["product"], res["pos"]
        fill_price, is_partial = res["fill_price"], res["is_partial"]
        print(f"\n[dhan] {sym}  [{product}]")

        if "error" in res:
            print(f"[dhan]   {res['error']}")
            continue

        ep, eq = res["ep"], res["eq"]
        wave1_dirty = True

        if is_partial:
            s916 = int(pos.get("shares_exited_916") or 0)
            p916 = float(pos.get("exit_price_916") or fill_price)
            pnl  = (p916 - fill_price) * s916 + (ep - fill_price) * eq
            tot  = int(pos["actual_fill_quantity"])
            ret  = pnl / (fill_price * tot) * 100 if fill_price and tot else 0
        else:
            pnl = (ep - fill_price) * eq
            ret = (ep - fill_price) / fill_price * 100 if fill_price else 0

        pos.update({
            "status":               "exited_1159",
            "exit_price_1159":      round(ep, 4),
            "exit_order_id_1159":   res["oid"],
            "exit_timestamp_1159":  _ts(),
            "realized_return_pct":  round(ret, 4),
            "realized_pnl":         round(pnl, 2),
        })
        print(f"[dhan]   force-exited ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
        try:
            notify.send_force_exit_1159(broker=_BROKER, symbol=f"{sym} [{product}]", exit_price=ep,
                                        return_pct=ret, pnl=pnl, bucket=bucket, dry_run=dry_run)
        except Exception as exc:
            print(f"  [notify] force_exit_1159 failed: {exc}", file=sys.stderr)
        n_force += 1

        sold_tasks.append(res)

    if not dry_run and wave1_dirty:
        _save_long_pos(positions)

    # ── Wave 2 (batched-concurrent): open the mirrored short for everything
    # force-sold in Wave 1 -- see check_exit_916's matching Wave 2.
    def _short_place_fn(res: dict) -> dict | None:
        ret_pct = _long_return_pct(res)
        if ret_pct < LONG_RETURN_GATE_PCT:
            print(f"[dhan]   SHORT SKIP — {res['sym']}: long return {ret_pct:+.2f}% "
                  f"below {LONG_RETURN_GATE_PCT:.0f}% gate, no mirrored short opened.")
            return None
        return _open_short_place(res["sym"], res["eq"], "1159", dry_run,
                                 ltp=ltp_cache.get(res["sym"]), balance=short_balance,
                                 precomputed_margins=margin_index,
                                 return_bucket=_bucket_of(res["pos"]))

    wave2_rows: list[dict] = []
    for batch_results in _run_in_chunks(sold_tasks, _short_place_fn):
        wave2_rows.extend([r for r in batch_results if r is not None])

    short_positions = None
    if wave2_rows:
        short_positions = _load_short_pos()
        short_positions.extend(wave2_rows)
        if not dry_run:
            _save_short_pos(short_positions)
        print(f"\n[dhan] Opened {len(wave2_rows)} mirrored short(s).")

    # ── Settle buffer -- see check_exit_916's matching comment.
    if wave2_rows:
        time.sleep(SHORT_SETTLE_BUFFER_SECONDS)

    # ── Wave 3 (batched-concurrent): place cover-target + stop-loss for
    # every short Wave 2 opened -- see check_exit_916's matching Wave 3.
    def _protect_fn(row: dict) -> dict:
        return _open_short_protect(row, dry_run, circuit=circuit_cache.get(row["symbol"]))

    for _ in _run_in_chunks(wave2_rows, _protect_fn):
        pass

    if wave2_rows and not dry_run:
        _save_short_pos(short_positions)

    _daily_summary(positions, n_force, dry_run)
    print(f"\n[dhan] Force exit 11:59am complete. Force-exited: {n_force}.")


def _daily_summary(positions: list, n_force: int, dry_run: bool) -> None:
    """positions must already be from _load_long_pos() -- see _open_pos()."""
    today    = date.today().isoformat()
    today_ps = [p for p in positions
                if p.get("broker") == _BROKER and p.get("entry_date") == today]
    n_opened  = len(today_ps)
    n_916     = sum(1 for p in today_ps if p.get("status") == "exited_916")
    n_partial = sum(1 for p in today_ps
                    if p.get("status") == "exited_1159" and "exit_order_id_916" in p)
    total_pnl = sum(p.get("realized_pnl") or 0 for p in today_ps
                    if p.get("status") in ("exited_916", "exited_1159"))
    print(f"\n[dhan] Summary — opened={n_opened}  exited@916={n_916}  "
          f"partial_nodata={n_partial}  force@1159={n_force}  P&L=₹{total_pnl:+,.2f}")
    try:
        notify.send_daily_summary(broker=_BROKER, n_opened=n_opened, n_exited_916=n_916,
                                  n_partial_nodata=n_partial, n_force_1159=n_force,
                                  total_pnl=total_pnl, dry_run=dry_run)
    except Exception as exc:
        print(f"  [notify] daily_summary failed: {exc}", file=sys.stderr)


def _reconcile_pending_shorts(dry_run: bool = False) -> None:
    """Resolves every order_id _record_pending_short_verification() stashed
    away when a short-open SELL's poll gave up without a confirmed
    TRADED/REJECTED (see that function's own comment for the full FISCHER
    2026-10-26 history this exists to stop recurring). Checks each pending
    order's REAL status via GET /orders/{id} -- the same authoritative
    source _reconcile_stale_exits uses for long positions -- and:

      * REJECTED/CANCELLED/EXPIRED -> genuinely never filled. Discarded,
        nothing more to do.
      * still PENDING/TRANSIT/PART_TRADED -> order's fate is still
        unresolved. Left in the pending file for the next call (this
        function is called from every square_off_239 bucket run, 3x/day,
        plus the 9:12am --reconcile slot -- so nothing waits more than a
        few hours).
      * TRADED -> the late-fill bug: this order DID fill after our poll
        gave up, with nobody ever creating a position for it. Builds the
        missing short row from the order's own real avg_price/filled_qty
        (never guessed), immediately places its cover-target + stop-loss
        via _open_short_protect (same protection a normal short-open gets,
        just late), sends the entry notification that never went out the
        first time, and saves it into positions_dhan_short.json with
        status "short_open" -- so the NEXT step in whichever function
        called this (square_off_239 re-loading _load_short_pos() right
        after) picks it up and squares it off through the existing,
        unmodified square-off machinery like any other short.

    Call this BEFORE _load_short_pos() wherever a short position list is
    about to be read, not after -- a recovered row needs to already be on
    disk for that read to see it.

    Safe to call when the pending file is empty or missing (the overwhelmingly
    common case -- most short-open polls confirm fine): returns immediately,
    zero API calls."""
    pending = _load_pending_shorts()
    if not pending:
        return

    still_pending: list = []
    recovered: list = []
    for entry in pending:
        sym, oid = entry["symbol"], entry["order_id"]
        try:
            status = _dhan_order_status(oid)
        except Exception as exc:
            print(f"[dhan]   !! reconcile-short: order status check failed for {sym} "
                  f"({oid}): {exc} -- leaving pending.")
            still_pending.append(entry)
            continue

        ostatus = (status.get("orderStatus") or "").upper()
        if ostatus in ("REJECTED", "CANCELLED", "EXPIRED"):
            print(f"[dhan]   reconcile-short: {sym} order {oid} confirmed {ostatus} -- "
                  f"genuinely never filled, discarding.")
            continue
        if ostatus != "TRADED":
            print(f"[dhan]   reconcile-short: {sym} order {oid} still "
                  f"{ostatus or 'unknown'} -- leaving pending for next check.")
            still_pending.append(entry)
            continue

        ep = float(status.get("averageTradedPrice") or 0)
        eq = int(status.get("filledQty") or 0)
        print(f"[dhan]   RECONCILE-SHORT — {sym} order {oid} actually filled "
              f"({eq}@₹{ep:,.2f}) after our poll gave up -- same poll-timeout-then-"
              f"late-fill bug as the long-exit history, now recovered on the "
              f"short-open side. Placing protective cover-target + stop-loss now.")
        row = {
            "broker":                _BROKER,
            "symbol":                sym,
            "direction":             "short",
            "product":               "INTRADAY",
            "source_exit_stage":     entry.get("source_exit_stage"),
            "return_bucket":         entry.get("return_bucket"),
            "entry_date":            entry.get("entry_date"),
            "entry_price":           round(ep, 4),
            "quantity":              eq,
            "entry_order_id":        oid,
            "cover_target_order_id": None,
            "cover_target_price":    None,
            "stop_order_id":         None,
            "stop_trigger_price":    None,
            "stop_limit_price":      None,
            "status":                "short_open",
            "entry_timestamp":       _ts(),
            "entry_note": ("Recovered by _reconcile_pending_shorts: this short's own "
                            "poll timed out and was originally logged as rejected, but "
                            "Dhan's order book confirms it filled -- same bug class as "
                            "FISCHER on 2026-10-26."),
        }
        if dry_run:
            print(f"[dhan]   DRY RUN — would recover {sym} as a live short, not writing.")
            continue
        row = _open_short_protect(row, dry_run=False)
        recovered.append(row)
        try:
            notify.send_short_open(broker=_BROKER, symbol=f"{sym} [SHORT INTRADAY]",
                                   entry_price=ep, shares=eq,
                                   source_exit_stage=entry.get("source_exit_stage"),
                                   dry_run=False)
        except Exception as exc:
            print(f"  [notify] short_open failed: {exc}", file=sys.stderr)

    if recovered:
        short_positions = _load_short_pos()
        short_positions.extend(recovered)
        _save_short_pos(short_positions)
    if not dry_run:
        _save_pending_shorts(still_pending)


# ══════════════════════════════════════════════════════════════════════════════
# SHORT SQUARE-OFF 2:39pm — unconditional buy-to-cover for every short opened by
# _open_short() from either the 916 or 1159 long-exit stages (see module docstring).
# Mirrors force_exit_1159's unconditional-close shape, not check_exit_916's
# conditional one -- this always closes, regardless of P&L.
# ══════════════════════════════════════════════════════════════════════════════

def square_off_239(dry_run: bool = False, bucket: str = None) -> None:
    if bucket is None:
        sys.exit("[dhan] square_off_239 requires --bucket (5-10/10-15/15-20) -- no legacy fallback.")
    bucket_label = bucket
    sched        = RETURN_BUCKETS[bucket_label]
    print(f"\n{'='*60}")
    print(f"[dhan] Short square-off [{bucket_label}]{'  DRY RUN' if dry_run else ''}")
    print(f"{'='*60}")

    _hold_until(*sched["squareoff_prep"], f"square_off_239[{bucket_label}] prep")

    # Recover any short-open order that filled after its own poll gave up
    # (see _reconcile_pending_shorts) BEFORE loading positions below, so a
    # just-recovered row is already on disk for _load_short_pos() to see.
    # Runs for every bucket (not just this one) since the pending list isn't
    # bucket-filtered -- cheap no-op when empty, which is the common case.
    _reconcile_pending_shorts(dry_run=dry_run)

    # ── Prep step, pinned to this bucket's own prep instant: position load
    # + Order Book snapshot + classification
    # (cover_filled/stop_filled/neither_filled) from that snapshot -- pure
    # in-memory, no live price needed for classification itself (only the
    # neither_filled force-cover path below needs LTP, which is fetched at
    # the fire instant). See check_exit_916/force_exit_1159's matching
    # prep-step note.
    print(f"[dhan]   TIMING square_off_239[{bucket_label}] prep-step start: {_ts()}")   # TEMP verification timing
    positions   = _load_short_pos()
    open_shorts = [p for p in _open_short_pos(positions) if _bucket_of(p) == bucket_label]
    print(f"[dhan] {len(open_shorts)} open short position(s) in bucket {bucket_label}")

    if not open_shorts:
        print("[dhan] No open shorts — nothing to square off.")
        return

    n_closed = 0

    # ── Pre-check (single call): the whole run's cover-target/stop-loss OCO
    # status now comes from ONE GET /orders (Order Book) call, not one
    # GET /orders/{id} per order per position -- every order this account
    # placed today, looked up locally by orderId from here on. If this one
    # call itself fails, nothing about ANY position's status can be trusted,
    # so every open short is skipped for manual review rather than guessed
    # (same fail-closed reasoning as _BalanceTracker's None-balance case).
    try:
        order_by_id = {o.get("orderId"): o for o in _dhan_get_orders()}
        orders_ok   = True
    except Exception as exc:
        print(f"[dhan]   !! Order Book fetch failed: {exc} -- cannot verify any cover/stop "
              f"status this run. Skipping all {len(open_shorts)} short(s) — manual review required.")
        order_by_id = {}
        orders_ok   = False

    # Classify every position from that ONE pre-fetched snapshot -- no
    # per-order API calls anywhere in this loop.
    classified: list[dict] = []
    for pos in open_shorts:
        sym         = pos["symbol"]
        entry_price = float(pos["entry_price"] or 0)
        qty         = int(pos["quantity"])
        cover_oid   = pos.get("cover_target_order_id")
        stop_oid    = pos.get("stop_order_id")

        if not orders_ok:
            try:
                notify.send_square_off_manual_review(broker=_BROKER, symbol=sym,
                    error_msg="Order Book fetch failed this run -- status unverifiable.",
                    dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] square_off_manual_review failed: {exc}", file=sys.stderr)
            continue

        cover_status = order_by_id.get(cover_oid) if cover_oid else None
        stop_status  = order_by_id.get(stop_oid) if stop_oid else None

        # An order_id the position record says it has, but that's genuinely
        # missing from today's Order Book, is NOT the same thing as "not
        # filled yet" -- treating it as neither_filled could force-cover a
        # short whose cover/stop already closed it, buying back twice. Skip
        # for manual review instead of guessing.
        if cover_oid and cover_status is None:
            msg = f"cover_target_order_id {cover_oid} not found in today's Order Book."
            print(f"[dhan]   !! {sym}: {msg} Skipping — manual review required.")
            try:
                notify.send_square_off_manual_review(broker=_BROKER, symbol=sym, error_msg=msg, dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] square_off_manual_review failed: {exc}", file=sys.stderr)
            continue
        if stop_oid and stop_status is None:
            msg = f"stop_order_id {stop_oid} not found in today's Order Book."
            print(f"[dhan]   !! {sym}: {msg} Skipping — manual review required.")
            try:
                notify.send_square_off_manual_review(broker=_BROKER, symbol=sym, error_msg=msg, dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] square_off_manual_review failed: {exc}", file=sys.stderr)
            continue

        cover_traded = bool(cover_status) and (cover_status.get("orderStatus") or "").upper() == "TRADED"
        stop_traded  = bool(stop_status)  and (stop_status.get("orderStatus")  or "").upper() == "TRADED"

        if cover_traded and stop_traded:
            msg = ("BOTH cover target AND stop-loss show TRADED -- OCO race, "
                   "cannot determine which actually executed first.")
            print(f"[dhan]   !! {sym}: {msg} Skipping — manual review required.")
            try:
                notify.send_square_off_manual_review(broker=_BROKER, symbol=sym, error_msg=msg, dry_run=dry_run)
            except Exception as exc:
                print(f"  [notify] square_off_manual_review failed: {exc}", file=sys.stderr)
            continue

        kind = "cover_filled" if cover_traded else "stop_filled" if stop_traded else "neither_filled"
        classified.append({"pos": pos, "sym": sym, "kind": kind, "entry_price": entry_price,
                           "qty": qty, "cover_oid": cover_oid, "stop_oid": stop_oid,
                           "cover_status": cover_status, "stop_status": stop_status})

    _hold_until(*sched["squareoff_fire"], f"square_off_239[{bucket_label}] fire")

    # ── Fire step, pinned to this bucket's own fire instant: fresh LTP
    # (only the neither_filled
    # force-cover path below actually needs it, but fetching once up front
    # for every open short is still a single call either way -- unchanged
    # from before this restructuring, just moved to fire time instead of
    # running immediately after cron-start), then the cancel/force-cover
    # sequence.
    print(f"[dhan]   TIMING square_off_239[{bucket_label}] fire-step start: {_ts()}")   # TEMP verification timing
    ltp_cache = get_ltp_batch([p["symbol"] for p in open_shorts])

    # ── Batches of MAX_ORDER_CALLS_PER_SECOND: cancel sub-step, then a
    # force-cover sub-step (only for whichever of THIS batch's positions were
    # neither_filled -- cover_filled/stop_filled resolve from the pre-fetched
    # status alone, no further order call needed), save this batch's results
    # before the next batch's cancels begin. Per-batch saves (not one save
    # for the whole run, unlike check_exit_916/force_exit_1159's waves) --
    # if this run is interrupted, some batches end up fully resolved
    # (cancelled + closed) and others fully untouched, never a half-cancelled
    # position in between.
    def _cancel_fn(item: dict) -> None:
        sym, kind = item["sym"], item["kind"]
        if kind == "cover_filled" and item["stop_oid"]:
            try:
                _dhan_cancel_order(item["stop_oid"])
            except Exception as exc:
                print(f"[dhan]   stop-loss cancel failed for {sym} (may already be filled/cancelled): {exc}")
        elif kind == "stop_filled" and item["cover_oid"]:
            try:
                _dhan_cancel_order(item["cover_oid"])
            except Exception as exc:
                print(f"[dhan]   cover target cancel failed for {sym} (may already be filled/cancelled): {exc}")
        elif kind == "neither_filled":
            if item["cover_oid"]:
                try:
                    _dhan_cancel_order(item["cover_oid"])
                except Exception as exc:
                    print(f"[dhan]   cover target cancel failed for {sym} (may already be filled/cancelled): {exc}")
            if item["stop_oid"]:
                try:
                    _dhan_cancel_order(item["stop_oid"])
                except Exception as exc:
                    print(f"[dhan]   stop-loss cancel failed for {sym} (may already be filled/cancelled): {exc}")
        return None

    def _force_cover_fn(item: dict) -> dict:
        sym, entry_price, qty = item["sym"], item["entry_price"], item["qty"]
        try:
            print(f"\n[dhan] {sym}  [SHORT INTRADAY]  entry=₹{entry_price:,.2f}  qty={qty}  "
                  f"(from {item['pos'].get('source_exit_stage', '?')} exit)")
            if not dry_run:
                bqty = _broker_short_qty(sym)
                if bqty != qty:
                    return {"pos": item["pos"], "sym": sym,
                            "error": f"!! MISMATCH — local={qty} broker_short={bqty}. "
                                     f"Skipping {sym} — manual review required."}
                print(f"[dhan]   broker confirmed: {bqty} shares short")

            if sym in ltp_cache:
                cover_ltp = ltp_cache[sym]
            else:
                cover_ltp = entry_price
                print(f"[dhan]   live LTP unavailable — using short entry price "
                      f"₹{entry_price:,.2f} as the limit-price anchor instead.")
            buy_limit = _tick_round(sym, cover_ltp * 1.005)
            try:
                oid = buy(sym, "NSE_EQ", qty, order_type="LIMIT", price=buy_limit,
                         product="INTRADAY", dry_run=dry_run)
            except Exception as exc:
                return {"pos": item["pos"], "sym": sym, "error": f"cover buy failed: {exc}"}

            ep, eq = (entry_price, qty) if dry_run else _poll_fill_ws_first(oid, entry_price, qty)
            if eq == 0:
                return {"pos": item["pos"], "sym": sym,
                        "error": f"!! NOT FILLED — cover buy rejected for {sym}. "
                                 f"Position left as-is — manual review required."}

            return {"pos": item["pos"], "sym": sym, "kind": "force_cover",
                    "ep": ep, "eq": eq, "oid": oid, "entry_price": entry_price}
        except Exception as exc:
            return {"pos": item["pos"], "sym": sym, "error": f"!! task crashed unexpectedly: {exc}"}

    chunk_size = MAX_ORDER_CALLS_PER_SECOND
    for i in range(0, len(classified), chunk_size):
        if i == 0:
            print(f"[dhan]   TIMING square_off_239 first order-affecting API call "
                  f"(batch 1 cancels): {_ts()}")   # TEMP verification timing
        batch = classified[i : i + chunk_size]

        _run_batch(batch, _cancel_fn)   # sub-step 1: cancels, non-fatal, printed inline

        # sub-step 2: force-cover -- ONLY the neither_filled items in this
        # batch make an actual Order-API call; cover_filled/stop_filled
        # resolve immediately below from the pre-fetched status, no thread
        # needed for those.
        neither = [item for item in batch if item["kind"] == "neither_filled"]
        force_cover_by_sym = {r["sym"]: r for r in _run_batch(neither, _force_cover_fn)}

        batch_results: list[dict] = []
        for item in batch:
            sym, kind = item["sym"], item["kind"]
            if kind == "cover_filled":
                cs = item["cover_status"]
                ep = float(cs.get("averageTradedPrice") or 0)
                eq = int(cs.get("filledQty") or 0) or item["qty"]
                batch_results.append({"pos": item["pos"], "sym": sym, "kind": "cover_target_hit",
                                      "ep": ep, "eq": eq, "oid": item["cover_oid"],
                                      "entry_price": item["entry_price"]})
            elif kind == "stop_filled":
                ss = item["stop_status"]
                ep = float(ss.get("averageTradedPrice") or 0)
                eq = int(ss.get("filledQty") or 0) or item["qty"]
                batch_results.append({"pos": item["pos"], "sym": sym, "kind": "stop_loss_hit",
                                      "ep": ep, "eq": eq, "oid": item["stop_oid"],
                                      "entry_price": item["entry_price"]})
            else:
                batch_results.append(force_cover_by_sym[sym])

        # ── Sequential apply for THIS batch: field updates + notify, then
        # this batch's ONE save -- never begin the next batch's cancels
        # until this save has completed (Part 2's "no half-cancelled state
        # on interruption" guarantee).
        chunk_dirty = False
        for res in batch_results:
            sym, pos = res["sym"], res["pos"]

            if "error" in res:
                print(f"[dhan]   {res['error']}")
                continue

            ep, eq, oid, kind = res["ep"], res["eq"], res["oid"], res["kind"]
            entry_price = res["entry_price"]
            pnl = (entry_price - ep) * eq   # short economics: profit when price falls
            ret = (entry_price - ep) / entry_price * 100 if entry_price else 0
            pos.update({
                "status":              "short_closed",
                "exit_price_239":      round(ep, 4),
                "exit_order_id_239":   oid,
                "exit_timestamp_239":  _ts(),
                "realized_return_pct": round(ret, 4),
                "realized_pnl":        round(pnl, 2),
            })
            chunk_dirty = True
            n_closed += 1

            if kind == "cover_target_hit":
                print(f"[dhan]   COVER TARGET HIT — squared off ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
                try:
                    notify.send_cover_target_hit(broker=_BROKER, symbol=f"{sym} [SHORT INTRADAY]",
                                                 entry_price=entry_price, exit_price=ep,
                                                 return_pct=ret, pnl=pnl,
                                                 bucket=bucket_label, dry_run=dry_run)
                except Exception as exc:
                    print(f"  [notify] cover_target_hit failed: {exc}", file=sys.stderr)
            elif kind == "stop_loss_hit":
                print(f"[dhan]   STOP-LOSS HIT — squared off ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
                try:
                    notify.send_short_stoploss_hit(broker=_BROKER, symbol=f"{sym} [SHORT INTRADAY]",
                                                   entry_price=entry_price, exit_price=ep,
                                                   return_pct=ret, pnl=pnl,
                                                   bucket=bucket_label, dry_run=dry_run)
                except Exception as exc:
                    print(f"  [notify] short_stoploss_hit failed: {exc}", file=sys.stderr)
            else:  # force_cover
                print(f"[dhan]   SQUARED OFF ₹{ep:,.2f}  P&L ₹{pnl:+,.2f}")
                try:
                    notify.send_square_off_239(broker=_BROKER, symbol=f"{sym} [SHORT INTRADAY]",
                                               entry_price=entry_price, exit_price=ep,
                                               return_pct=ret, pnl=pnl,
                                               bucket=bucket_label, dry_run=dry_run)
                except Exception as exc:
                    print(f"  [notify] square_off_239 failed: {exc}", file=sys.stderr)

        if not dry_run and chunk_dirty:
            _save_short_pos(positions)

        if i + chunk_size < len(classified):
            time.sleep(BATCH_SLEEP_SECONDS)

    print(f"\n[dhan] Short square-off complete. Closed: {n_closed}.")



# ══════════════════════════════════════════════════════════════════════════════
# LIMIT ENTRY — semi-aggressive, software-side tranching (3:06 PM → 3:20 PM)
# ══════════════════════════════════════════════════════════════════════════════
#
# Design (Option B — manual per-tranche placement, no exchange DQ):
#   • Invoked immediately after the pipeline finishes (~3:06 PM IST).
#   • For each signal, place a LIMIT BUY at best_bid + 1 tick, showing a
#     fixed tranche = floor(initial_desired / LIMIT_ENTRY_TRANCHE_DIVISOR)
#     shares.  Fixed (not decreasing remaining/10) so we get price averaging
#     as tranches fill at different bids, rather than one price for the
#     whole position.
#   • Every LIMIT_ENTRY_RECAL_SECS (default 10): re-fetch best bids via a
#     single batch /marketfeed/quote call for all active symbols.
#     ∙ If best_bid + tick > our active bid  → cancel existing order,
#       re-place at the new price.
#     ∙ Otherwise                            → leave existing order in place.
#   • If remaining < tranche_size → show the full remaining qty instead.
#   • At LIMIT_ENTRY_CUTOFF_HHMM (15:20): cancel all open limit orders, then
#     MARKET-sweep any remaining unfilled qty (wave 1 cancel → wave 2 market).
#   • The existing run_entry_321 cron ALSO fires at 15:20 (dedup-reads
#     positions_dhan_long.json right at cron start, before its own internal
#     15:20:57/15:21:00 holds) -- moved from a ~1min buffer (cutoff 15:19) to
#     the SAME clock minute as this cutoff (2026-09-22). This is no longer a
#     rare race: every run now genuinely overlaps run_entry_321's dedup read,
#     not just a slow-sweep edge case, so run_entry_321's
#     _wait_for_entry_limit_marker bounded wait (deadline 15:21:30) is
#     expected to actually block for a few seconds on a normal run, not just
#     exist as a fallback. run_entry_321 remains an independent safety net
#     for symbols where run_entry_limit completely failed (0 fills from both
#     the limit phase and the cutoff sweep) -- that part is unchanged.
#   • Position records are written in the same format as run_entry_321 with
#     actual_fill_price = VWAP across all partial fills (limit + sweep).
#
# Thread model: single coordinator loop; parallel order status checks and
# placements/cancels via ThreadPoolExecutor (same pattern as exit waves).
# All quote API calls share _quote_rate_limiter (1 req/1.5s, same as the rest
# of the file) — with all symbols batched in one call per tick this is fine.
#
# Edge cases handled:
#   • best_bid = 0 (no buyers in book): fall back to last_price as bid anchor,
#     or keep existing order if one is already live.
#   • Cancel races a just-traded order: always re-check status after cancel
#     to credit any fills that landed between the status poll and the cancel.
#   • Partial fills on a tranche: tracked via active_oid_credited (delta
#     crediting) so no fill is double-counted across ticks.
#   • Upper circuit: cap limit price at UC rather than above it.
#   • MTF-ineligibility rejection mid-loop: switch to CNC, resize shares.
#   • already-entered-today dedup (same check as run_entry_321).
#   • Zero-share allocation: skip with a clear log line.

LIMIT_ENTRY_RECAL_SECS      = 10   # seconds between recalibrations — easy to tune
LIMIT_ENTRY_CUTOFF_HHMM     = 1520 # HHMM: at/after this → cancel all + MARKET sweep
LIMIT_ENTRY_TRANCHE_DIVISOR = 10   # tranche = initial_desired // this

# Retries after a cancel, re-checking order status before trusting it --
# see _cancel_then_confirm's own docstring for why a single immediate
# re-check isn't reliable enough here.
_CANCEL_CONFIRM_RETRIES = 3
_CANCEL_CONFIRM_DELAY   = 0.4   # seconds between re-checks


def _now_hhmm() -> int:
    """Current time as HHMM integer (IST), e.g. 15:06 → 1506."""
    n = datetime.now(_IST)
    return n.hour * 100 + n.minute


def _get_quote_batch(symbols: list[str]) -> dict[str, dict]:
    """Batch-fetch /marketfeed/quote for every symbol in ONE call (chunked at
    _LTP_CHUNK = 900; Dhan's cap is 1000).  Returns:
        dict[sym -> {"best_bid": float, "upper_circuit": float|None,
                     "last_price": float}]
    Missing/failed symbols are absent from the result.

    Field names from Dhan's NSE_EQ segment response (same endpoint already
    used by _fetch_upper_circuit_batch; buy_price is the top-of-book buyer
    price confirmed by inspecting those live responses):
        buy_price            → best bid (best resting buy order)
        upper_circuit_limit  → daily UC price band
        last_price           → last traded price (LTP fallback when no bids)

    buy_price = 0 means no resting buyers — callers treat 0 as "no live bid"
    and either fall back to last_price or keep the existing order as-is."""
    result: dict[str, dict] = {}
    if not symbols:
        return result

    session, _ = _dhan_session()
    sym_to_sid: dict[str, int] = {}
    for sym in symbols:
        try:
            sym_to_sid[sym] = int(security_id(sym))
        except Exception as exc:
            print(f"[dhan]   quote batch: could not resolve securityId for {sym}: {exc}")
    if not sym_to_sid:
        return result

    sid_to_sym = {sid: sym for sym, sid in sym_to_sid.items()}
    sids       = list(sym_to_sid.values())

    for i in range(0, len(sids), _LTP_CHUNK):
        chunk = sids[i : i + _LTP_CHUNK]
        try:
            resp = _quote_post(session, f"{_DHAN_BASE}/marketfeed/quote", {"NSE_EQ": chunk})
            data = resp.json().get("data", {}).get("NSE_EQ", {})
        except Exception as exc:
            print(f"[dhan]   quote batch chunk {i}–{i+len(chunk)-1} failed: {exc}")
            continue
        for sid_str, row in data.items():
            sym = sid_to_sym.get(int(sid_str))
            if sym is None:
                continue
            uc_raw = float(row.get("upper_circuit_limit") or 0)
            result[sym] = {
                "best_bid":      float(row.get("buy_price") or 0),
                "upper_circuit": uc_raw if uc_raw > 0 else None,
                "last_price":    float(row.get("last_price") or 0),
            }
    return result


class _LimitSymState:
    """Mutable per-symbol state for run_entry_limit's coordinator loop.

    filled_total / vwap_num accumulate across ALL tranches (limit orders +
    the final MARKET sweep), so the position record's actual_fill_price is
    the true weighted-average fill price across the entire entry.

    active_oid_credited: how much of the CURRENT active order's filledQty
    we have already credited.  Prevents double-counting when the same order
    appears across multiple status-check ticks with a growing filledQty
    (partial fills before final TRADED confirmation).  Reset to 0 whenever
    active_oid is cleared.

    entry_order_ids: every real Dhan order id ever placed for this symbol
    across the whole entry (every LIMIT tranche + the final MARKET cutoff
    sweep, if any) -- appended at PLACEMENT time, not fill time, so a
    tranche that got cancelled/replaced for a better bid with zero fill
    still ends up in the list. That's harmless for charge lookups (a
    zero-fill order has no trade-book charge record to find anyway, see
    dhan/charges.py's _leg_charges), and simpler than tracking a separate
    "did this one actually fill" moment. Confirmed live 2026-09-28: before
    this field existed, every run_entry_limit position was saved with the
    literal placeholder entry_order_id="limit_entry_multi", which can never
    match a real Dhan orderId -- permanently stranding that leg's real
    brokerage/STT/exchange/SEBI/stamp/GST charges at 0/"pending" forever,
    not just until the next day's trade-book sync like a genuine same-day
    pending leg. This list is what actually gets saved as entry_order_id
    now (see run_entry_limit's position-write loop)."""

    __slots__ = (
        "symbol", "initial_desired", "tranche_size", "product", "ref",
        "capital_base", "return_pct", "return_bucket", "filled_total", "vwap_num",
        "active_oid", "active_oid_qty", "active_oid_credited", "active_bid",
        "entry_order_ids", "done", "pending",
    )

    def __init__(self, symbol: str, initial_desired: int, product: str,
                 ref: float, capital_base: float,
                 return_pct: float | None = None,
                 return_bucket: str | None = None) -> None:
        self.symbol              = symbol
        self.initial_desired     = initial_desired
        self.tranche_size        = max(1, initial_desired // LIMIT_ENTRY_TRANCHE_DIVISOR)
        self.product             = product
        self.ref                 = ref
        self.capital_base        = capital_base
        self.return_pct          = return_pct
        self.return_bucket       = return_bucket
        self.filled_total        = 0
        self.vwap_num            = 0.0
        self.active_oid:   str | None = None
        self.active_oid_qty      = 0
        self.active_oid_credited = 0
        self.active_bid          = 0.0
        self.entry_order_ids: list[str] = []
        self.done                = False
        # oid -> [qty_placed, credited]: orders we cancelled but never saw
        # reach a terminal status -- see run_entry_limit's _settle_cancelled.
        self.pending: dict[str, list[int]] = {}

    @property
    def in_flight(self) -> int:
        """Shares of unconfirmed-cancel orders that might still fill."""
        return sum(max(0, q - c) for q, c in self.pending.values())

    @property
    def remaining(self) -> int:
        return max(0, self.initial_desired - self.filled_total - self.in_flight)

    @property
    def avg_fill_price(self) -> float:
        return (self.vwap_num / self.filled_total) if self.filled_total > 0 else 0.0


def run_entry_limit(
    trade_date,
    dry_run:         bool                     = False,
    capital:         float                    = None,
    symbol:          str                      = None,
    symbols:         list[str]                = None,
    shares_override: int                      = None,
    cnc_only:        bool                     = False,
    prep_at:         tuple[int, int, int]      = None,
    fire_at:         tuple[int, int, int]      = None,
    bucket:          str                      = None,
) -> None:
    """Semi-aggressive tranched limit-order entry running from ~3:06 PM to
    3:20 PM IST (LIMIT_ENTRY_CUTOFF_HHMM).  At cutoff, cancels all open
    limit orders and sweeps remaining unfilled qty with MARKET orders.
    The existing run_entry_321 cron ALSO fires at 15:20 (see the module-level
    comment above this function's own block for the timing overlap this
    creates and how _wait_for_entry_limit_marker handles it) and acts as an
    independent safety net for any symbol that produced 0 fills here (both
    limit phase AND market sweep failed — e.g. circuit-locked stock).

    `symbols` (plural) trades an explicit SUBSET of today's trade list via
    this limit mechanism, leaving the rest for a normal run_entry_321 --entry
    run to pick up at 15:21 -- distinct from `symbol` (singular), which is a
    fully manual one-off trade outside the day's signals entirely (capital
    used directly, not divided). Mutually exclusive with `symbol`. Per-symbol
    allocation in subset mode still divides by the FULL day's signal count
    (see _full_signal_count) -- NOT by the subset size -- so every symbol
    gets the same slice it would have gotten under a normal single --entry
    run on all of today's signals, regardless of which mechanism buys it.
    Writes entry_limit_started_<date>.flag / entry_limit_done_<date>.flag so
    run_entry_321 can wait for this invocation to finish claiming its
    symbols before it reads positions_dhan_long.json for its own dedup --
    see _wait_for_entry_limit_marker.

    `prep_at`/`fire_at`, if given, are (hh, mm, ss) IST instants to hold
    until (via _hold_until) -- prep_at right BEFORE the balance check +
    ref-price prefetch + per-symbol sizing loop, fire_at right AFTER
    sizing finishes, immediately before the coordinator loop's first tick.
    Same two-stage shape as run_entry_321's own _LTP_FETCH_AT/_FIRE_AT
    holds, for the same reason: ref (used to decide SHARE COUNT --
    compute_shares(allocation, ref) -- a one-time decision, never
    recalculated later) goes stale the longer it sits before firing, so
    resolving it as LATE as safely possible keeps sizing closer to the
    live price WITHOUT compressing sizing into an unsafely short window
    (confirmed live 2026-09-23: a caller starting the whole process only
    ~8-10s before firing left no margin for a slow API response). The
    actual FILL price is unaffected either way -- the coordinator loop's
    first tick fetches its own fresh quote for bidding regardless of when
    sizing ran, so prep_at only changes how fresh `ref` (and therefore
    share count) is, not execution price. Passing fire_at without prep_at
    holds only once, right before firing, using whatever `ref` sizing
    happened to get (the original single-hold behavior). Both default to
    None, which skips their hold entirely -- fires as soon as sizing is
    done, byte-for-byte the behavior before these parameters existed.

    See module-level comment above for full design rationale."""

    if symbol is not None and symbols is not None:
        sys.exit("[dhan] --symbol and --symbols are mutually exclusive.")

    capital     = capital or TOTAL_CAPITAL
    manual_mode = symbol is not None
    subset_mode = symbols is not None

    if manual_mode and bucket is None:
        sys.exit("[dhan] Manual --symbol entries require --bucket (5-10/10-15/15-20) "
                  "-- no legacy fallback.")

    return_pct_map: dict[str, float] = {} if manual_mode else _load_return_pct_map(trade_date)

    print(f"\n{'='*60}")
    print(f"[dhan] Limit Entry {'  DRY RUN' if dry_run else ''}")
    print(f"[dhan] Trade date : {trade_date}  Capital: ₹{capital:,.0f}")
    print(f"[dhan] Recal every {LIMIT_ENTRY_RECAL_SECS}s | "
          f"Cutoff {LIMIT_ENTRY_CUTOFF_HHMM} | "
          f"Tranche ÷{LIMIT_ENTRY_TRANCHE_DIVISOR}")
    print(f"{'='*60}\n")

    # ── Load + dedup symbols ──────────────────────────────────────────────────
    if manual_mode:
        raw_syms = [symbol.upper()]
    elif subset_mode:
        raw_syms = [s.strip().upper() for s in symbols]
    else:
        raw_syms = _load_symbols(trade_date)

    positions = _load_long_pos()
    today_str = trade_date.isoformat()
    already_entered = {p["symbol"] for p in positions if p.get("entry_date") == today_str}
    syms = [s for s in raw_syms if s not in already_entered]
    if skipped_dedup := [s for s in raw_syms if s in already_entered]:
        print(f"[dhan] Already entered today — skipping: {', '.join(skipped_dedup)}")
    if not syms:
        print("[dhan] No symbols to enter — exiting.")
        return

    # "Started" marker -- written as early as possible (right after dedup,
    # before the potentially slow sequential sizing loop below) so the
    # protection window against run_entry_321's 15:21 read starts as soon as
    # this invocation genuinely has symbols to claim. Only --symbols mode
    # writes it -- see this function's own docstring for why full-list/manual
    # mode don't need it. Not written on a dry run -- a dry run claims nothing
    # real, and shouldn't make a real run_entry_321 wait on it.
    if subset_mode and not dry_run:
        started_path = _entry_limit_started_flag_path(trade_date)
        started_path.parent.mkdir(parents=True, exist_ok=True)
        started_path.write_text(json.dumps(
            {"symbols": syms, "started_at": _ts()}, indent=2, ensure_ascii=False))
        print(f"[dhan] Wrote {started_path} — run_entry_321 will wait for "
              f"entry_limit_done_{today_str}.flag before its own 15:21 dedup read.")

    # ── Prep hold (see this function's own docstring) -- balance check +
    # ref-price prefetch + sizing all happen AFTER this, as late as safely
    # possible before firing, so `ref` (and therefore share count) is as
    # fresh as the fire_at gap allows.
    if prep_at is not None:
        _hold_until(*prep_at, "run_entry_limit prep (ref price + margin check)")

    # ── Upfront balance check ─────────────────────────────────────────────────
    available_balance = _available_balance()
    if available_balance is None:
        print("[dhan]   WARNING: could not verify balance — proceeding without balance guard.")
        available_balance = float("inf")
    else:
        print(f"[dhan] Available balance: ₹{available_balance:,.2f}")

    # ── Size shares + MTF/CNC per symbol (mirrors run_entry_321 Phase 1) ──────
    # Full day's signal count, not len(syms) -- a --symbols subset (or a
    # full-list run with some symbols already dedup'd out) must NOT change
    # anyone's per-share allocation. See _full_signal_count's own docstring.
    n = 1 if manual_mode else _full_signal_count(trade_date)
    states: dict[str, _LimitSymState] = {}

    # Every symbol's reference price fetched CONCURRENTLY up front (see
    # _prefetch_ref_prices) instead of one at a time inside the loop below --
    # confirmed live 2026-09-23 this was the dominant cost of the sizing
    # phase (~8s for 4 symbols, sequential). Margin-check stays sequential,
    # inside the loop, unchanged -- see _prefetch_ref_prices' own docstring
    # for why only the candle fetch got this treatment.
    ref_prices = _prefetch_ref_prices(syms)

    for sym in syms:
        cached = ref_prices.get(sym)
        if isinstance(cached, Exception):
            print(f"[dhan]   SKIP {sym}: reference price failed — {cached}")
            continue
        ref, _ = cached

        if manual_mode:
            return_pct    = None
            return_bucket = bucket
        else:
            return_pct = return_pct_map.get(sym)
            if return_pct is None:
                print(f"[dhan]   SKIP {sym}: no return_pct recorded in today's trade list "
                      f"(can't assign an exit bucket).")
                continue
            return_bucket = _return_bucket_for_pct(return_pct)

        if manual_mode and shares_override:
            shares       = shares_override
            product      = "CNC"
            margin_req   = shares * ref
            capital_base = capital
        elif cnc_only:
            alloc        = (compute_allocation(capital, n)
                            if not manual_mode else capital)
            shares       = compute_shares(alloc, ref)
            if shares == 0:
                print(f"[dhan]   SKIP {sym}: 0 shares at ₹{ref:,.2f} on ₹{alloc:,.0f} (CNC)")
                continue
            product      = "CNC"
            margin_req   = shares * ref
            capital_base = capital
        else:
            alloc = compute_allocation(capital, n) if not manual_mode else capital
            shares = compute_shares(alloc, ref)
            if shares == 0:
                print(f"[dhan]   SKIP {sym}: 0 shares at ₹{ref:,.2f} on ₹{alloc:,.0f}")
                continue
            margin_info  = _margin_check(sym, shares, ref)
            has_leverage = margin_info is not None and margin_info["leverage"] >= 2
            if has_leverage:
                product      = "MTF"
                margin_req   = margin_info["margin_required"]
                capital_base = capital
            else:
                reason = ("margin check failed" if margin_info is None
                          else f"leverage {margin_info['leverage']:.2f}x < 2x")
                fallback_cap   = capital if manual_mode else capital / 2
                fallback_alloc = (compute_allocation(fallback_cap, n)
                                  if not manual_mode else fallback_cap)
                shares = compute_shares(fallback_alloc, ref)
                if shares == 0:
                    print(f"[dhan]   SKIP {sym}: 0 shares on CNC fallback ({reason})")
                    continue
                product      = "CNC"
                margin_req   = shares * ref
                capital_base = fallback_cap

        if available_balance < margin_req:
            print(f"[dhan]   SKIP {sym}: balance ₹{available_balance:,.2f} "
                  f"< margin ₹{margin_req:,.2f}")
            continue
        available_balance -= margin_req

        print(f"[dhan]   {sym}: {shares}× ref ₹{ref:,.2f} [{product}]  "
              f"tranche={max(1, shares // LIMIT_ENTRY_TRANCHE_DIVISOR)}  "
              f"margin ₹{margin_req:,.2f}  balance left ₹{available_balance:,.2f}")
        states[sym] = _LimitSymState(sym, shares, product, ref, capital_base,
                                      return_pct, return_bucket)

    if not states:
        print("[dhan] No tradeable symbols after sizing — exiting.")
        return

    if fire_at is not None:
        _hold_until(*fire_at, "run_entry_limit first tick")

    print(f"\n[dhan] Starting limit-order loop for {len(states)} symbol(s). "
          f"Cutoff at HHMM {LIMIT_ENTRY_CUTOFF_HHMM}.\n")

    # ── Inner helpers ─────────────────────────────────────────────────────────

    def _cancel_then_confirm(oid: str) -> dict | None:
        """Cancels oid, then re-checks its status -- retrying up to
        _CANCEL_CONFIRM_RETRIES times, _CANCEL_CONFIRM_DELAY apart, until a
        TERMINAL status (TRADED/REJECTED/CANCELLED/EXPIRED) comes back,
        rather than trusting a single immediate re-check.

        Confirmed live why this matters: Dhan's cancel and order-status
        endpoints aren't perfectly synchronized. BAJEL (2026-10-27): a
        cancel attempt failed with DH-906 "Order Status Is Changed" --
        meaning the order had ALREADY fully traded -- but the very next
        GET /orders/{id} call, made milliseconds later, still returned a
        stale filledQty crediting only 20 of the 50 shares that tranche
        actually filled. The coordinator loop clears active_oid right
        after this check and never revisits that order id again, so a
        stale snapshot here permanently undercounts filled_total -- the
        broker genuinely ends up holding more shares than the position
        record saves. Confirmed on two separate live entries before this
        retry was added (BAJEL short 30 of 537; FUSION short 29 of 1548,
        same signature but without an explicit cancel-API error that
        time -- just the status read lagging the fill) -- both only
        surfaced days later, as a broker-qty mismatch at exit time, and
        both had to be manually corrected from Dhan's real trade-book.

        A cancel call's own success/failure is never trusted as the
        signal -- only the re-checked order status is. Returns whatever
        the last attempt saw (terminal or not) if every retry is
        exhausted, same as the no-retry behavior before this fix -- never
        worse, just more likely to be right."""
        try:
            _dhan_cancel_order(oid)
        except Exception as exc:
            print(f"[dhan]   {oid}: cancel failed (may already be filled -- rechecking): {exc}")

        status: dict | None = None
        for attempt in range(_CANCEL_CONFIRM_RETRIES + 1):
            try:
                status = _dhan_order_status(oid)
            except Exception:
                status = None
            if status and (status.get("orderStatus") or "").upper() in (
                    "TRADED", "REJECTED", "CANCELLED", "EXPIRED"):
                break
            if attempt < _CANCEL_CONFIRM_RETRIES:
                time.sleep(_CANCEL_CONFIRM_DELAY)
        return status

    def _credit_status(st: _LimitSymState, o: dict) -> None:
        """Credit newly-filled qty from an order-status dict into st,
        avoiding double-counting via st.active_oid_credited.  Safe to call
        multiple times on the same order across ticks."""
        filled    = int(o.get("filledQty") or 0)
        new_fills = max(0, filled - st.active_oid_credited)
        if new_fills > 0:
            price = float(o.get("averageTradedPrice") or st.ref)
            st.vwap_num            += price * new_fills
            st.filled_total        += new_fills
            st.active_oid_credited += new_fills

    def _clear_active(st: _LimitSymState) -> None:
        st.active_oid          = None
        st.active_oid_qty      = 0
        st.active_oid_credited = 0
        st.active_bid          = 0.0

    _TERMINAL_STATUSES = ("TRADED", "REJECTED", "CANCELLED", "EXPIRED")

    def _settle_cancelled(st: _LimitSymState, o: dict | None) -> None:
        """Credit what a cancel+re-check showed, then drop the active order --
        but ONLY if that status was terminal. Confirmed live 2026-12-02
        (AONESTEELS, 10 of 395 shares lost): Dhan acknowledged the cancel,
        yet the order kept filling for ~4s more (12 -> 20 -> 28 -> 38 of 38,
        last fill 15:17:36) and never read terminal within
        _cancel_then_confirm's ~1.2s retry budget. Clearing it anyway
        discarded the order id forever, so the last 10 shares were never
        credited and the loop bought 10 extra elsewhere to catch up. A
        non-terminal order is instead parked in st.pending: its unfilled
        quantity is subtracted from st.remaining (so nothing is over-bought
        meanwhile) and _resolve_pending credits the rest once it settles."""
        if o:
            _credit_status(st, o)
        ost = ((o or {}).get("orderStatus") or "").upper()
        oid = st.active_oid
        if oid and not dry_run and ost not in _TERMINAL_STATUSES:
            st.pending[oid] = [st.active_oid_qty, st.active_oid_credited]
            print(f"[dhan]   !! {st.symbol}: cancel of {oid} not confirmed "
                  f"(status={ost or 'unknown'}, credited {st.active_oid_credited}/"
                  f"{st.active_oid_qty}) -- keeping it in flight, will re-check.")
        _clear_active(st)

    def _resolve_pending(st: _LimitSymState) -> None:
        """Re-check every parked order once; credit new fills; forget it once
        its status is terminal."""
        for oid in list(st.pending):
            qty, credited = st.pending[oid]
            try:
                o = _dhan_order_status(oid)
            except Exception as exc:
                print(f"[dhan]   {st.symbol}: pending {oid} status check failed: {exc}")
                continue
            if not o:
                continue
            filled = int(o.get("filledQty") or 0)
            new    = max(0, filled - credited)
            if new > 0:
                price = float(o.get("averageTradedPrice") or st.ref)
                st.vwap_num     += price * new
                st.filled_total += new
                st.pending[oid][1] = credited + new
            if (o.get("orderStatus") or "").upper() in _TERMINAL_STATUSES:
                del st.pending[oid]
                print(f"[dhan]   {st.symbol}: pending {oid} settled "
                      f"({o.get('orderStatus')}, total filled {filled}/{qty}"
                      f"{'; +' + str(new) + ' late' if new else ''}).")

    def _settle_all_pending(label: str, tries: int, delay: float) -> None:
        """Bounded wait for every parked order to reach a terminal status."""
        for attempt in range(tries):
            waiting = [st for st in states.values() if st.pending]
            if not waiting:
                return
            for st in waiting:
                _resolve_pending(st)
            if any(st.pending for st in states.values()) and attempt < tries - 1:
                time.sleep(delay)
        for st in states.values():
            for oid in st.pending:
                print(f"[dhan]   !! {st.symbol}: {oid} STILL not terminal after "
                      f"{label} -- recorded quantity may be short; CHECK DHAN MANUALLY.")

    _MTF_INELIGIBLE_REASONS = ("mtf product is not allow", "buy back is not allowed")

    # ── Coordinator loop ──────────────────────────────────────────────────────
    iteration = 0
    while True:
        tick_start = time.monotonic()
        iteration += 1
        active = [s for s, st in states.items() if not st.done]
        if not active:
            print("[dhan] All symbols fully filled — exiting limit loop.")
            break

        now_hhmm = _now_hhmm()
        print(f"[dhan] ── Tick {iteration}  HHMM={now_hhmm}  "
              f"active={len(active)} ──")

        # ══ CUTOFF PATH: cancel all limits → MARKET sweep ════════════════════
        if now_hhmm >= LIMIT_ENTRY_CUTOFF_HHMM:
            print(f"[dhan] Cutoff {LIMIT_ENTRY_CUTOFF_HHMM} — "
                  f"cancelling limit orders then MARKET sweep.")

            # Wave 1: cancel + re-check every active limit order
            def _cancel_and_recheck(sym: str) -> tuple[str, dict | None]:
                st = states[sym]
                if st.active_oid is None:
                    return sym, None
                return sym, _cancel_then_confirm(st.active_oid)

            syms_with_orders = [s for s in active if states[s].active_oid]
            if syms_with_orders:
                with ThreadPoolExecutor(max_workers=MAX_ORDER_CALLS_PER_SECOND) as ex:
                    futs = {ex.submit(_cancel_and_recheck, s): s
                            for s in syms_with_orders}
                    _wait_futures(futs.keys())
                    for fut in futs:
                        sym, o = fut.result()
                        _settle_cancelled(states[sym], o)

            # Let any unconfirmed cancel settle BEFORE sizing the sweep, so a
            # late fill isn't bought a second time as a MARKET order.
            _settle_all_pending("cutoff wait", tries=8, delay=0.5)

            # Wave 2: MARKET sweep for any remaining qty
            def _market_sweep_one(sym: str) -> dict:
                st  = states[sym]
                rem = st.remaining
                if rem <= 0:
                    return {"sym": sym, "oid": "", "qty": 0, "price": 0.0,
                            "err": "no_remainder"}
                print(f"[dhan]   {_ts()} — MARKET {rem}× {sym} [{st.product}] (cutoff sweep)"
                      + ("  (DRY RUN)" if dry_run else ""))
                if dry_run:
                    return {"sym": sym, "oid": "DRY_RUN",
                            "qty": rem, "price": st.ref, "err": None}
                try:
                    oid = buy(sym, "NSE_EQ", rem,
                              order_type="MARKET", product=st.product, dry_run=False)
                except Exception as exc:
                    return {"sym": sym, "oid": "", "qty": 0, "price": 0.0,
                            "err": f"ORDER FAILED: {exc}"}
                fill_price, fill_qty, _, _ = _poll_fill_strict(oid)
                if fill_qty == 0:
                    return {"sym": sym, "oid": oid, "qty": 0, "price": 0.0,
                            "err": "MARKET not confirmed (check manually)"}
                return {"sym": sym, "oid": oid,
                        "qty": fill_qty, "price": fill_price, "err": None}

            sweep_tasks = [s for s in active if states[s].remaining > 0]
            if sweep_tasks:
                with ThreadPoolExecutor(max_workers=4) as ex:
                    futs = {ex.submit(_market_sweep_one, s): s for s in sweep_tasks}
                    _wait_futures(futs.keys())
                    for fut in futs:
                        r   = fut.result()
                        sym = r["sym"]
                        st  = states[sym]
                        if r["err"] and r["err"] != "no_remainder":
                            print(f"[dhan]   {sym}: sweep — {r['err']}")
                        elif r["qty"] > 0:
                            st.vwap_num    += r["price"] * r["qty"]
                            st.filled_total += r["qty"]
                        if r["oid"]:
                            st.entry_order_ids.append(r["oid"])
                        st.done = True

            for sym in active:
                states[sym].done = True
            break  # exit coordinator loop after cutoff

        # ══ NORMAL TICK ═══════════════════════════════════════════════════════

        # Step 1: batch quote — one /marketfeed/quote call for all active syms
        quote_data: dict[str, dict] = {}
        try:
            quote_data = _get_quote_batch(active)
        except Exception as exc:
            print(f"[dhan]   quote batch failed: {exc} — skipping recal this tick")

        # Step 2: parallel status checks for symbols with a live order
        syms_with_orders = [s for s in active if states[s].active_oid]
        status_map: dict[str, dict | None] = {}
        if syms_with_orders:
            def _status_one(sym: str) -> tuple[str, dict | None]:
                try:
                    return sym, _dhan_order_status(states[sym].active_oid)
                except Exception as exc:
                    print(f"[dhan]   {sym}: status check failed: {exc}")
                    return sym, None

            with ThreadPoolExecutor(max_workers=MAX_ORDER_CALLS_PER_SECOND) as ex:
                futs = {ex.submit(_status_one, s): s for s in syms_with_orders}
                _wait_futures(futs.keys())
                for fut in futs:
                    sym, o = fut.result()
                    status_map[sym] = o

        # Step 3: decide next action per symbol
        to_cancel_rebid: list[str] = []  # bid improved → cancel, then re-place
        to_place_fresh:  list[str] = []  # no active order → place new tranche

        for sym in active:
            st = states[sym]
            o  = status_map.get(sym)

            if st.pending:
                _resolve_pending(st)

            if o is not None:
                ost = (o.get("orderStatus") or "").upper()
                _credit_status(st, o)

                if ost == "TRADED":
                    _clear_active(st)
                    if st.remaining <= 0 and not st.pending:
                        st.done = True
                        print(f"[dhan]   {sym}: fully filled "
                              f"({st.filled_total}× @ VWAP ₹{st.avg_fill_price:,.2f})")
                        continue

                elif ost in ("REJECTED", "CANCELLED", "EXPIRED"):
                    reject_msg = (o.get("omsErrorDescription") or "").lower()
                    # MTF-ineligibility mid-loop: switch product, resize once
                    if (st.product == "MTF"
                            and any(r in reject_msg for r in _MTF_INELIGIBLE_REASONS)):
                        print(f"[dhan]   {sym}: MTF REJECTED ({reject_msg.strip()}) — "
                              f"switching to CNC.")
                        if not manual_mode:
                            cnc_cap   = st.capital_base / 2
                            cnc_alloc = compute_allocation(cnc_cap, n)
                            new_sh    = compute_shares(cnc_alloc, st.ref)
                            if new_sh > 0:
                                st.initial_desired = new_sh
                                st.tranche_size    = max(1, new_sh // LIMIT_ENTRY_TRANCHE_DIVISOR)
                        st.product = "CNC"
                    _clear_active(st)

            if st.done:
                continue
            if st.remaining <= 0:
                if not st.pending:
                    st.done = True
                continue

            # Determine target bid from live quote
            qd = quote_data.get(sym)
            if qd is None:
                # quote fetch failed entirely this tick — leave order in place
                continue

            best_bid = qd.get("best_bid", 0)
            ltp      = qd.get("last_price", 0)
            bid_anchor = best_bid if best_bid > 0 else ltp  # fall back to LTP
            if bid_anchor == 0:
                # No price data at all — leave order in place (or wait)
                continue

            ts_val  = tick_size(sym)
            uc      = qd.get("upper_circuit")
            raw_bid = bid_anchor + ts_val
            if uc and raw_bid > uc:
                raw_bid = uc
            new_bid = _tick_round(sym, raw_bid)

            if st.active_oid is not None:
                # Cancel and re-place only if bid has genuinely improved
                if new_bid > st.active_bid:
                    to_cancel_rebid.append(sym)
                # else: still best — leave order
            else:
                to_place_fresh.append(sym)

        # Step 4: execute cancels (parallel)
        def _do_cancel(sym: str) -> tuple[str, dict | None]:
            st = states[sym]
            return sym, _cancel_then_confirm(st.active_oid)

        if to_cancel_rebid:
            with ThreadPoolExecutor(max_workers=MAX_ORDER_CALLS_PER_SECOND) as ex:
                futs = {ex.submit(_do_cancel, s): s for s in to_cancel_rebid}
                _wait_futures(futs.keys())
                for fut in futs:
                    sym, o = fut.result()
                    st = states[sym]
                    _settle_cancelled(st, o)
                    # Re-queue for fresh placement if still has qty left
                    if st.remaining > 0 and not st.done:
                        to_place_fresh.append(sym)

        # Step 5: place fresh tranches (parallel)
        def _place_tranche(sym: str) -> tuple[str, str, float, int]:
            """Returns (sym, order_id, bid_placed, qty_placed)."""
            st  = states[sym]
            rem = st.remaining
            if rem <= 0:
                return sym, "", 0.0, 0
            show_qty = min(st.tranche_size, rem)

            qd        = quote_data.get(sym) or {}
            best_bid  = qd.get("best_bid", 0)
            ltp       = qd.get("last_price", 0)
            bid_anchor = best_bid if best_bid > 0 else (ltp if ltp > 0 else st.ref)
            ts_val    = tick_size(sym)
            uc        = qd.get("upper_circuit")
            raw_bid   = bid_anchor + ts_val
            if uc and raw_bid > uc:
                raw_bid = uc
            bid = _tick_round(sym, raw_bid)

            print(f"[dhan]   {_ts()} — LIMIT BUY {show_qty}× {sym} @ ₹{bid:,.2f} "
                  f"[{st.product}]  remaining={rem}"
                  + ("  (DRY RUN)" if dry_run else ""))

            if dry_run:
                return sym, "DRY_RUN", bid, show_qty

            try:
                oid = buy(sym, "NSE_EQ", show_qty,
                          order_type="LIMIT", price=bid, product=st.product, dry_run=False)
                return sym, oid, bid, show_qty
            except Exception as exc:
                print(f"[dhan]   {sym}: place_order failed: {exc}")
                return sym, "", 0.0, 0

        if to_place_fresh:
            with ThreadPoolExecutor(max_workers=MAX_ORDER_CALLS_PER_SECOND) as ex:
                futs = {ex.submit(_place_tranche, s): s for s in to_place_fresh}
                _wait_futures(futs.keys())
                for fut in futs:
                    sym, oid, bid, qty = fut.result()
                    if oid and qty > 0:
                        st = states[sym]
                        st.active_oid          = oid
                        st.active_oid_qty      = qty
                        st.active_oid_credited = 0
                        st.active_bid          = bid
                        st.entry_order_ids.append(oid)

        # Step 6: sleep until next recal tick
        elapsed = time.monotonic() - tick_start
        sleep_s = max(0.0, LIMIT_ENTRY_RECAL_SECS - elapsed)
        if sleep_s > 0.1:
            time.sleep(sleep_s)

    # Last bounded wait for any order whose cancel was never confirmed, so the
    # saved quantity matches what the broker really filled.
    _settle_all_pending("final settle", tries=15, delay=1.0)

    # ── Write position records ────────────────────────────────────────────────
    # Re-load positions fresh so any concurrent write (unlikely but safe) is
    # included.  run_entry_321 safety-net will handle any sym with 0 fills
    # (not written here), so it can retry those with MARKET at 15:21.
    positions = _load_long_pos()
    n_entered  = 0
    n_partial  = 0
    n_zero     = 0

    for sym, st in states.items():
        if st.filled_total == 0:
            print(f"[dhan]   {sym}: 0 fills — not recording "
                  f"(run_entry_321 safety net will retry).")
            n_zero += 1
            try:
                notify.send_entry_failed(broker=_BROKER, symbol=sym,
                                         error_msg="0 fills in limit+sweep entry phase",
                                         dry_run=dry_run)
            except Exception:
                pass
            continue

        avg_price  = st.avg_fill_price
        fill_qty   = st.filled_total
        is_partial = fill_qty < st.initial_desired

        print(f"[dhan]   {sym}: {fill_qty}/{st.initial_desired}× @ VWAP ₹{avg_price:,.4f} "
              f"[{st.product}]"
              + ("  PARTIAL" if is_partial else "  FULL")
              + ("  (DRY RUN)" if dry_run else ""))

        # The real order id(s) that funded this fill (every LIMIT tranche +
        # the cutoff MARKET sweep, if any) -- see _LimitSymState.entry_order_ids'
        # own docstring for why this replaced the old "limit_entry_multi"
        # placeholder, which could never be matched back to a real charge
        # record. oid_display is a "+"-joined string for the CSV log/notify
        # (both plain-text contexts); the saved position itself keeps the
        # real LIST (see below) so dhan/charges.py can look each id up
        # individually. st.entry_order_ids should never actually be empty
        # here (filled_total > 0 implies at least one order contributed),
        # but the placeholder stays as a defensive fallback, not a silent []
        # that would make charge lookups look like "0 order ids" instead of
        # "something's wrong."
        oid_display = "+".join(st.entry_order_ids) if st.entry_order_ids else "limit_entry_multi"

        _append_log(trade_date, {
            "timestamp":       _ts(),
            "symbol":          sym,
            "quantity":        fill_qty,
            "ref_price":       round(st.ref, 4),
            "fill_price":      round(avg_price, 4),
            "leverage":        0.0,
            "margin_required": round(st.ref * fill_qty, 2),
            "order_id":        oid_display,
            "status":          "dry_run" if dry_run else "filled",
            "product":         st.product,
            "capital_base":    st.capital_base,
        })

        if not dry_run:
            positions.append({
                "broker":               _BROKER,
                "symbol":               sym,
                "entry_date":           today_str,
                "reference_price":      round(st.ref, 4),
                "shares_intended":      st.initial_desired,
                "actual_fill_price":    round(avg_price, 4),
                "actual_fill_quantity": fill_qty,
                "entry_order_id":       st.entry_order_ids or "limit_entry_multi",
                "status":               "open",
                "entry_timestamp":      _ts(),
                "product":              st.product,
                "return_pct":           st.return_pct,
                "return_bucket":        st.return_bucket,
            })

        try:
            notify.send_entry(broker=_BROKER, symbol=f"{sym} [{st.product}]",
                              fill_price=avg_price, shares=fill_qty,
                              bucket=st.return_bucket, dry_run=dry_run)
        except Exception as exc:
            print(f"  [notify] entry notify failed: {exc}", file=sys.stderr)

        n_entered += 1
        if is_partial:
            n_partial += 1

    if not dry_run and n_entered > 0:
        _save_long_pos(positions)

    # "Done" marker -- written AFTER _save_long_pos() above has returned
    # (or was correctly skipped because n_entered==0 -- zero fills is still
    # a completed, not a hung, invocation), so run_entry_321's own
    # _load_long_pos() read is guaranteed to see every claimed symbol this
    # invocation was ever going to record. See this function's own docstring
    # and _wait_for_entry_limit_marker for the full race this closes.
    if subset_mode and not dry_run:
        done_path = _entry_limit_done_flag_path(trade_date)
        done_path.parent.mkdir(parents=True, exist_ok=True)
        done_path.write_text(json.dumps({
            "symbols_claimed": list(states.keys()),
            "n_entered": n_entered, "n_partial": n_partial, "n_zero": n_zero,
            "done_at": _ts(),
        }, indent=2, ensure_ascii=False))
        print(f"[dhan] Wrote {done_path}")

    print(f"\n[dhan] Limit entry complete. "
          f"Entered: {n_entered}  Partial: {n_partial}  Zero-filled: {n_zero}")
    print(f"[dhan] Log: {_log_path(trade_date)}")


# ── CLI ────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Dhan entry+exit (independent of the Zerodha scripts)")
    grp = parser.add_mutually_exclusive_group(required=True)
    grp.add_argument("--entry",         action="store_true", help="Run entry (MARKET at 3:21)")
    grp.add_argument("--entry-limit",   action="store_true",
                     help="Semi-aggressive limit entry 3:06–3:19, MARKET sweep at cutoff")
    grp.add_argument("--exit-916",      action="store_true", help="Exit check at 9:16am")
    grp.add_argument("--exit-1159",     action="store_true", help="Forced exit at 11:59am")
    grp.add_argument("--square-off-239", action="store_true",
                     help="Square off shorts opened from 916/1159 exits (unconditional, 2:39pm)")
    grp.add_argument("--place-targets", action="store_true",
                     help="Place 17%% profit-target LIMIT sells for open longs (9:15am)")
    grp.add_argument("--reconcile",     action="store_true",
                     help="Close out any open long whose broker holding is already lower than "
                          "our records, AND recover any short-open order that filled after its "
                          "own confirmation poll gave up (see _reconcile_stale_exits and "
                          "_reconcile_pending_shorts' own comments). Run once/day, 9:12am, "
                          "before --place-targets -- square_off_239 also calls the short-side "
                          "reconcile itself, 3x/day, so this is a same-day backstop.")
    grp.add_argument("--sync-pnl",      action="store_true",
                     help="Regenerate results/strategy_pnl_simple.xlsx from the latest "
                          "position files. Run once after market close (~3:45pm), not "
                          "inline in any entry/exit stage.")
    parser.add_argument("--dry-run",  action="store_true", help="Simulate without placing orders")
    parser.add_argument("--date",     default=None, help="Trade date YYYY-MM-DD (--entry only; defaults to today)")
    parser.add_argument("--capital",  type=float, default=None,
                        help="Total capital for entries (defaults to TOTAL_CAPITAL if omitted). "
                             "In --symbol mode, this is the amount allocated to that one stock "
                             "(not divided by 4).")
    parser.add_argument("--symbol",   default=None,
                        help="Buy this one symbol instead of reading the day's trade list. "
                             "Shares are sized from --capital/ref-price unless --shares is given.")
    parser.add_argument("--symbols",  default=None,
                        help="--entry-limit only: comma-separated SUBSET of today's trade list to "
                             "trade via limit-entry, leaving the rest for a normal --entry run. "
                             "Per-symbol allocation still divides by the FULL day's signal count, "
                             "not the subset size. Mutually exclusive with --symbol.")
    parser.add_argument("--shares",   type=int, default=None,
                        help="Exact quantity to buy in --symbol mode (skips allocation-based sizing).")
    parser.add_argument("--prep-at",  default=None,
                        help="--entry-limit only: hold until this exact HHMM or HHMMSS IST "
                             "instant BEFORE the balance check + ref-price fetch + sizing "
                             "loop -- keeps the reference price (and therefore share count) "
                             "as fresh as possible without cutting it too close to --fire-at. "
                             "Optional; pairs with --fire-at (see that flag's help).")
    parser.add_argument("--fire-at",  default=None,
                        help="--entry-limit only: hold until this exact HHMM or HHMMSS IST "
                             "instant (e.g. 1517 or 151700) right after sizing finishes, before "
                             "the first order. Start the process a few seconds early and this "
                             "makes the first REAL order land at a precise, predictable second "
                             "instead of whenever sizing happened to finish.")
    parser.add_argument("--cnc-only", action="store_true",
                        help="Skip the MTF leverage check entirely -- buy every entry as CNC "
                             "using the full per-position allocation (--entry only).")
    parser.add_argument("--bucket", default=None, choices=["5-10", "10-15", "15-20"],
                        help="With --exit-916/--exit-1159/--square-off-239: REQUIRED -- "
                             "restrict this invocation to positions/shorts tagged with this "
                             "return-bucket at entry (see RETURN_BUCKETS), using that "
                             "bucket's own prep/fire times. With --entry/--entry-limit "
                             "--symbol (manual single-stock entry): REQUIRED -- the exit "
                             "bucket this position will be tagged with (no return_pct to "
                             "classify it from). Not valid in any other combination -- "
                             "trade-list entries compute their own bucket per-symbol from "
                             "return_pct. No legacy/default fallback.")
    args = parser.parse_args()

    if args.shares is not None and args.symbol is None:
        sys.exit("[dhan] --shares requires --symbol")
    if args.symbols is not None and args.symbol is not None:
        sys.exit("[dhan] --symbol and --symbols are mutually exclusive.")
    if args.symbols is not None and not args.entry_limit:
        sys.exit("[dhan] --symbols is only valid with --entry-limit.")
    if args.fire_at is not None and not args.entry_limit:
        sys.exit("[dhan] --fire-at is only valid with --entry-limit.")
    if args.prep_at is not None and not args.entry_limit:
        sys.exit("[dhan] --prep-at is only valid with --entry-limit.")
    _bucket_scope_exit          = args.exit_916 or args.exit_1159 or args.square_off_239
    _bucket_scope_manual_entry  = (args.entry or args.entry_limit) and args.symbol is not None
    if _bucket_scope_exit and args.bucket is None:
        sys.exit("[dhan] --bucket is required with --exit-916/--exit-1159/--square-off-239 "
                  "(no legacy fallback).")
    if _bucket_scope_manual_entry and args.bucket is None:
        sys.exit("[dhan] --bucket is required with --symbol (manual entries need an "
                  "explicit exit bucket; no legacy fallback).")
    if args.bucket is not None and not (_bucket_scope_exit or _bucket_scope_manual_entry):
        sys.exit("[dhan] --bucket is only valid with --exit-916/--exit-1159/--square-off-239, "
                  "or --entry/--entry-limit --symbol.")

    symbols_list = ([s.strip() for s in args.symbols.split(",") if s.strip()]
                    if args.symbols else None)

    def _parse_hhmmss(flag_name: str, raw: str) -> tuple[int, int, int]:
        s = raw.strip()
        if len(s) == 4:
            return int(s[:2]), int(s[2:4]), 0
        if len(s) == 6:
            return int(s[:2]), int(s[2:4]), int(s[4:6])
        sys.exit(f"[dhan] {flag_name} must be HHMM or HHMMSS")

    prep_at_tuple = _parse_hhmmss("--prep-at", args.prep_at) if args.prep_at else None
    fire_at_tuple = _parse_hhmmss("--fire-at", args.fire_at) if args.fire_at else None

    td = date.fromisoformat(args.date) if args.date else date.today()

    # Cross-process shadow-mode validation logging (Phase 1, see
    # dhan/order_update_feed.py) -- compares this stage's real
    # _poll_fill_strict/_poll_fill_safe fill confirmations against Dhan's
    # Order Update WebSocket feed (running in live_monitor.py's separate
    # process, cache read from results/order_update_cache.json). Purely
    # observational: does NOT change order execution behavior. Never allowed
    # to block a real trading run -- see FileBackedOrderCache's own
    # crash-safety on a torn read of that file. target_module=sys.modules
    # [__name__] is required here, not optional -- this script is invoked
    # directly by cron (python3.11 dhan/run_trades.py ...), so it runs as
    # sys.modules["__main__"], a SEPARATE module object from what a plain
    # `import dhan.run_trades` would return from inside enable_validation_
    # logging. Patching that separate copy has zero effect on the functions
    # check_exit_916/force_exit_1159/etc. actually call -- confirmed live
    # 2026-09-08/09 this silently no-opped in every cron-triggered run since
    # Phase 1 was wired in (see enable_validation_logging's own docstring).
    try:
        from dhan.order_update_feed import FileBackedOrderCache, enable_validation_logging
        enable_validation_logging(FileBackedOrderCache(), target_module=sys.modules[__name__])
    except Exception as exc:
        print(f"[dhan]   !! shadow-mode validation logging failed to enable: {exc} "
              f"(non-fatal -- continuing without it)", file=sys.stderr)

    try:
        if args.entry_limit:
            run_entry_limit(trade_date=td, dry_run=args.dry_run, capital=args.capital,
                            symbol=args.symbol, symbols=symbols_list,
                            shares_override=args.shares, cnc_only=args.cnc_only,
                            prep_at=prep_at_tuple, fire_at=fire_at_tuple,
                            bucket=args.bucket)
        elif args.entry:
            run_entry_321(trade_date=td, dry_run=args.dry_run, capital=args.capital,
                          symbol=args.symbol, shares_override=args.shares, cnc_only=args.cnc_only,
                          bucket=args.bucket)
        elif args.exit_916:
            check_exit_916(dry_run=args.dry_run, bucket=args.bucket)
        elif args.exit_1159:
            force_exit_1159(dry_run=args.dry_run, bucket=args.bucket)
        elif args.square_off_239:
            square_off_239(dry_run=args.dry_run, bucket=args.bucket)
        elif args.sync_pnl:
            _sync_pnl_workbook()
        elif args.reconcile:
            _reconcile_stale_exits(_load_long_pos(), dry_run=args.dry_run)
            _reconcile_pending_shorts(dry_run=args.dry_run)
        else:
            place_targets_915(dry_run=args.dry_run)
    except (EnvironmentError, RuntimeError, ValueError) as exc:
        print(f"\nERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    # Best-effort final flush of any still-in-flight [WS_VALIDATION]
    # comparison threads (see join_pending_validations' own docstring) --
    # runs AFTER all real trading work above is already done, so the bounded
    # wait here costs nothing real. Wrapped so a logging-only problem can
    # never fail or delay a real trading run's exit status.
    try:
        from dhan.order_update_feed import join_pending_validations
        join_pending_validations()
    except Exception:
        pass
