#!/usr/bin/env python3
"""
test_entry_limit_subset.py -- standalone verifier for:
  1. _full_signal_count(trade_date) -- reads trade_list_<date>.csv's row
     count, loud failure (SystemExit) if the file is missing.
  2. run_entry_321 and run_entry_limit() both derive `n` for
     compute_allocation(capital, n) from _full_signal_count -- the FULL
     day's signal count -- not len(whatever local symbol list this
     particular invocation happened to build (a --symbols subset, or a
     post-dedup remainder). Every symbol gets the same capital/N slice
     regardless of which mechanism buys it or how many other symbols were
     already claimed.
  3. run_entry_limit()'s new --symbols subset mode: markers
     (entry_limit_started_<date>.flag / entry_limit_done_<date>.flag) are
     written only in --symbols mode, never in full-list or manual --symbol
     mode.
  4. The position-overlap hand-off: symbols already claimed by a
     run_entry_limit --symbols invocation are skipped by a subsequent
     run_entry_321 full-list run (existing dedup, confirmed still correct
     with the new subset mode in play).
  5. _wait_for_entry_limit_marker -- no-ops on a normal day (no started
     flag), returns promptly once the done flag appears, and times out with
     a loud alert (never hangs) past the bounded deadline on a simulated
     slow/hung sweep -- using an injected fake clock/sleep, not a real wait.

Mocks every Dhan API call (buy/order_status/cancel/margin/quote/balance) --
zero real network calls, zero real orders. Uses a temp directory for
_RESULTS_DIR so this suite never touches the real results/ tree.

Usage:
    python dhan/test/test_entry_limit_subset.py

Exit 0 on all-pass, exit 1 on any failure.
"""

import copy
import csv
import io
import json
import sys
import tempfile
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch, MagicMock
from zoneinfo import ZoneInfo

_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "pipeline"))

import dhan.run_trades as rt   # noqa: E402

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
failures = 0


def check(label: str, condition: bool, detail: str = "") -> None:
    global failures
    if condition:
        print(f"  {PASS}  {label}")
    else:
        failures += 1
        print(f"  {FAIL}  {label}" + (f"  [{detail}]" if detail else ""))


class FakeStore:
    """Backs positions_dhan_long.json with an in-memory list -- no real file
    I/O. Shared across two calls (e.g. run_entry_limit then run_entry_321) to
    prove the hand-off actually persists between them, same pattern as
    test_targets.py's FakeStore."""
    def __init__(self, positions=None):
        self.positions = copy.deepcopy(positions or [])
        self.save_count = 0

    def load(self):
        return copy.deepcopy(self.positions)

    def save(self, positions):
        self.positions = copy.deepcopy(positions)
        self.save_count += 1


def write_trade_list(trades_dir: Path, trade_date: date, symbols: list[str],
                     return_pct: float = 7.0) -> None:
    trades_dir.mkdir(parents=True, exist_ok=True)
    with open(trades_dir / f"trade_list_{trade_date.isoformat()}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["symbol", "shares", "ref_price", "return_pct"])
        for sym in symbols:
            w.writerow([sym, 100, 100.0, return_pct])


def fresh_tmp_root() -> Path:
    return Path(tempfile.mkdtemp())


# ── compute_allocation spy ──────────────────────────────────────────────────

def make_allocation_spy():
    calls = []
    real = rt.compute_allocation

    def spy(capital, n):
        calls.append((capital, n))
        return real(capital, n)
    return spy, calls


# ── Shared fakes for run_entry_limit's sizing loop + coordinator tick loop ──

def entry_limit_fakes(ref_price=100.0, leverage=3.0):
    order_qty: dict[str, tuple[int, float]] = {}
    counter = {"n": 0}

    def fake_available_balance():
        return 10_000_000.0

    def fake_get_reference_price(sym):
        return (ref_price, 1500)

    def fake_margin_check(sym, qty, price):
        return {"leverage": leverage, "margin_required": qty * price / leverage}

    def fake_get_quote_batch(syms):
        return {s: {"best_bid": ref_price, "last_price": ref_price, "upper_circuit": None}
                for s in syms}

    def fake_tick_size(sym):
        return 0.05

    def fake_buy(symbol, exch, qty, order_type=None, price=None, product=None,
                 dry_run=False, **kw):
        counter["n"] += 1
        oid = f"ORD{counter['n']}"
        order_qty[oid] = (qty, price or ref_price)
        return oid

    def fake_order_status(oid):
        qty, price = order_qty[oid]
        return {"orderStatus": "TRADED", "filledQty": qty, "averageTradedPrice": price}

    def fake_cancel_order(oid):
        return None

    return {
        "_available_balance": fake_available_balance,
        "get_reference_price": fake_get_reference_price,
        "_margin_check": fake_margin_check,
        "_get_quote_batch": fake_get_quote_batch,
        "tick_size": fake_tick_size,
        "buy": fake_buy,
        "_dhan_order_status": fake_order_status,
        "_dhan_cancel_order": fake_cancel_order,
    }


def run_entry_limit_with_fakes(trade_date, tmp_root, store, *, symbol=None, symbols=None,
                                capital=None, allocation_spy=None, prep_at=None, fire_at=None,
                                hold_spy=None, ref_price_fn=None, bucket=None):
    fakes = entry_limit_fakes()
    if ref_price_fn is not None:
        fakes["get_reference_price"] = ref_price_fn
    patches = [
        patch.object(rt, "_RESULTS_DIR", tmp_root),
        patch.object(rt, "_LOG_DIR", tmp_root / "trades"),
        patch.object(rt, "_load_long_pos", store.load),
        patch.object(rt, "_save_long_pos", store.save),
        patch.object(rt.time, "sleep", lambda s: None),
        patch.object(rt, "_sync_pnl_workbook", lambda: None),
        patch.object(rt.notify, "send_entry", MagicMock()),
        patch.object(rt.notify, "send_entry_failed", MagicMock()),
    ] + [patch.object(rt, name, fn) for name, fn in fakes.items()]
    if allocation_spy is not None:
        patches.append(patch.object(rt, "compute_allocation", allocation_spy))
    if hold_spy is not None:
        patches.append(patch.object(rt, "_hold_until", hold_spy))

    from contextlib import ExitStack
    with ExitStack() as stack:
        for p in patches:
            stack.enter_context(p)
        rt.run_entry_limit(trade_date=trade_date, dry_run=False, capital=capital,
                           symbol=symbol, symbols=symbols, prep_at=prep_at, fire_at=fire_at,
                           bucket=bucket)


def run_entry_321_with_fakes(trade_date, tmp_root, store, *, capital=None,
                              allocation_spy=None):
    fakes = entry_limit_fakes()   # reused for get_reference_price/_margin_check/tick_size only

    # run_entry_321 uses buy() + _poll_fill_strict() (not order_status polling
    # like run_entry_limit) -- build matching fakes that immediately confirm
    # a full fill for whatever qty was placed.
    placed: dict[str, tuple[int, float]] = {}

    def fake_buy_321(symbol, exch, qty, order_type=None, price=None, product=None,
                      dry_run=False, **kw):
        oid = f"ORD321-{symbol}"
        placed[oid] = (qty, price)
        return oid

    def fake_poll_fill_strict_321(order_id):
        qty, price = placed[order_id]
        return (price, qty, False, "")

    from contextlib import ExitStack
    with ExitStack() as stack:
        stack.enter_context(patch.object(rt, "_RESULTS_DIR", tmp_root))
        stack.enter_context(patch.object(rt, "_LOG_DIR", tmp_root / "trades"))
        stack.enter_context(patch.object(rt, "_load_long_pos", store.load))
        stack.enter_context(patch.object(rt, "_save_long_pos", store.save))
        stack.enter_context(patch.object(rt.time, "sleep", lambda s: None))
        stack.enter_context(patch.object(rt, "_sync_pnl_workbook", lambda: None))
        stack.enter_context(patch.object(rt.notify, "send_entry", MagicMock()))
        stack.enter_context(patch.object(rt.notify, "send_entry_failed", MagicMock()))
        stack.enter_context(patch.object(rt, "_available_balance", fakes["_available_balance"]))
        stack.enter_context(patch.object(rt, "get_reference_price", fakes["get_reference_price"]))
        stack.enter_context(patch.object(rt, "_margin_check", fakes["_margin_check"]))
        stack.enter_context(patch.object(rt, "security_id", lambda sym: 12345))
        stack.enter_context(patch.object(rt, "_fetch_upper_circuit_batch", lambda syms: {}))
        stack.enter_context(patch.object(rt, "get_ltp_batch",
                                          lambda syms: {s: 100.0 for s in syms}))
        stack.enter_context(patch.object(rt, "tick_size", fakes["tick_size"]))
        stack.enter_context(patch.object(rt, "buy", fake_buy_321))
        stack.enter_context(patch.object(rt, "_poll_fill_strict", fake_poll_fill_strict_321))
        if allocation_spy is not None:
            stack.enter_context(patch.object(rt, "compute_allocation", allocation_spy))
        rt.run_entry_321(trade_date=trade_date, dry_run=False, capital=capital)
    return placed


# ═════════════════════════════════════════════════════════════════════════════
print("Scenario 1 -- _full_signal_count: row count + loud failure\n")
# ═════════════════════════════════════════════════════════════════════════════

TD1 = date(2026, 9, 23)
tmp1 = fresh_tmp_root()
write_trade_list(tmp1 / "trades", TD1, ["A", "B", "C", "D", "E", "F"])

with patch.object(rt, "_RESULTS_DIR", tmp1):
    n1 = rt._full_signal_count(TD1)
check("6-row trade_list -> _full_signal_count returns 6", n1 == 6, str(n1))

tmp1b = fresh_tmp_root()
with patch.object(rt, "_RESULTS_DIR", tmp1b):
    try:
        rt._full_signal_count(TD1)
        missing_file_exits = False
    except SystemExit:
        missing_file_exits = True
check("missing trade_list -> _full_signal_count exits loudly (SystemExit)",
      missing_file_exits)


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 2 -- run_entry_limit --symbols subset: n = FULL day count, "
      "not subset size\n")
# ═════════════════════════════════════════════════════════════════════════════

TD2 = date(2026, 9, 23)
tmp2 = fresh_tmp_root()
write_trade_list(tmp2 / "trades", TD2, ["A", "B", "C", "D", "E", "F"])
store2 = FakeStore()
spy2, calls2 = make_allocation_spy()

run_entry_limit_with_fakes(TD2, tmp2, store2, symbols=["A", "B", "C"],
                           capital=1_500_000.0, allocation_spy=spy2)

expected_alloc = rt.compute_allocation(1_500_000.0, 6)   # = 250,000
check("--symbols subset (3 of 6): every compute_allocation call used n=6",
      all(n == 6 for _, n in calls2), str(calls2))
check("--symbols subset: resulting allocation is capital/6 (₹250,000), not capital/4 or /3",
      expected_alloc == 250_000.0, str(expected_alloc))

claimed_syms2 = {p["symbol"] for p in store2.positions}
check("--symbols subset: exactly A/B/C entered, D/E/F untouched",
      claimed_syms2 == {"A", "B", "C"}, str(claimed_syms2))
for p in store2.positions:
    shares = p["actual_fill_quantity"]
    check(f"--symbols subset: {p['symbol']} shares match compute_shares(250000, 100.0)",
          shares == rt.compute_shares(expected_alloc, 100.0), str(shares))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 3 -- run_entry_limit full-list mode: n unchanged (still full count)\n")
# ═════════════════════════════════════════════════════════════════════════════

TD3 = date(2026, 9, 23)
tmp3 = fresh_tmp_root()
write_trade_list(tmp3 / "trades", TD3, ["A", "B", "C", "D", "E", "F"])
store3 = FakeStore()
spy3, calls3 = make_allocation_spy()

run_entry_limit_with_fakes(TD3, tmp3, store3, capital=1_500_000.0, allocation_spy=spy3)

check("full-list mode (no --symbol/--symbols): every compute_allocation call used n=6",
      len(calls3) > 0 and all(n == 6 for _, n in calls3), str(calls3))
check("full-list mode: all 6 symbols entered",
      {p["symbol"] for p in store3.positions} == {"A", "B", "C", "D", "E", "F"},
      str({p["symbol"] for p in store3.positions}))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 4 -- run_entry_limit manual --symbol mode: unaffected "
      "(capital used directly, compute_allocation never called)\n")
# ═════════════════════════════════════════════════════════════════════════════

TD4 = date(2026, 9, 23)
tmp4 = fresh_tmp_root()
write_trade_list(tmp4 / "trades", TD4, ["A", "B", "C", "D", "E", "F"])
store4 = FakeStore()
spy4, calls4 = make_allocation_spy()

run_entry_limit_with_fakes(TD4, tmp4, store4, symbol="ZZZ", capital=250_000.0,
                           allocation_spy=spy4, bucket="5-10")

check("manual --symbol mode: compute_allocation never called (capital used directly)",
      calls4 == [], str(calls4))
check("manual --symbol mode: ZZZ entered with the exact capital given",
      len(store4.positions) == 1 and store4.positions[0]["symbol"] == "ZZZ",
      str(store4.positions))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 5 -- markers: written ONLY in --symbols mode\n")
# ═════════════════════════════════════════════════════════════════════════════

started_path2 = rt._entry_limit_started_flag_path(TD2)
done_path2    = rt._entry_limit_done_flag_path(TD2)
with patch.object(rt, "_RESULTS_DIR", tmp2):
    started_exists = rt._entry_limit_started_flag_path(TD2).exists()
    done_exists    = rt._entry_limit_done_flag_path(TD2).exists()
check("--symbols mode: entry_limit_started_<date>.flag was written", started_exists)
check("--symbols mode: entry_limit_done_<date>.flag was written", done_exists)

if done_exists:
    done_content = json.loads((tmp2 / "trades" / f"entry_limit_done_{TD2.isoformat()}.flag").read_text())
    check("done marker: symbols_claimed matches the actual claimed set",
          set(done_content.get("symbols_claimed", [])) == {"A", "B", "C"},
          str(done_content))

with patch.object(rt, "_RESULTS_DIR", tmp3):
    started_fulllist = (tmp3 / "trades" / f"entry_limit_started_{TD3.isoformat()}.flag").exists()
    done_fulllist    = (tmp3 / "trades" / f"entry_limit_done_{TD3.isoformat()}.flag").exists()
check("full-list mode: NO entry_limit_started marker written", not started_fulllist)
check("full-list mode: NO entry_limit_done marker written", not done_fulllist)

with patch.object(rt, "_RESULTS_DIR", tmp4):
    started_manual = (tmp4 / "trades" / f"entry_limit_started_{TD4.isoformat()}.flag").exists()
    done_manual    = (tmp4 / "trades" / f"entry_limit_done_{TD4.isoformat()}.flag").exists()
check("manual --symbol mode: NO entry_limit_started marker written", not started_manual)
check("manual --symbol mode: NO entry_limit_done marker written", not done_manual)


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 6 -- position-overlap hand-off: run_entry_limit --symbols "
      "claims A/B/C first, run_entry_321 on the full 6-symbol list must skip "
      "them and only attempt D/E/F\n")
# ═════════════════════════════════════════════════════════════════════════════

TD6 = date(2026, 9, 23)
tmp6 = fresh_tmp_root()
write_trade_list(tmp6 / "trades", TD6, ["A", "B", "C", "D", "E", "F"])
store6 = FakeStore()   # SAME store threaded through both calls -- proves the hand-off

run_entry_limit_with_fakes(TD6, tmp6, store6, symbols=["A", "B", "C"], capital=1_500_000.0)
check("hand-off step 1: A/B/C claimed by run_entry_limit --symbols",
      {p["symbol"] for p in store6.positions} == {"A", "B", "C"},
      str({p["symbol"] for p in store6.positions}))

placed_321 = run_entry_321_with_fakes(TD6, tmp6, store6, capital=1_500_000.0)

final_syms6 = {p["symbol"] for p in store6.positions}
check("hand-off step 2: run_entry_321 result has all 6 symbols, no duplicates",
      final_syms6 == {"A", "B", "C", "D", "E", "F"} and len(store6.positions) == 6,
      str(store6.positions))
attempted_321 = {oid.split("-", 1)[1] for oid in placed_321}
check("hand-off step 2: run_entry_321 only PLACED ORDERS for D/E/F (A/B/C skipped, not re-bought)",
      attempted_321 == {"D", "E", "F"}, str(attempted_321))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 7 -- run_entry_321's own n also comes from _full_signal_count "
      "(sanity: identical value to len(symbols) on a normal day -- no behavior change)\n")
# ═════════════════════════════════════════════════════════════════════════════

TD7 = date(2026, 9, 23)
tmp7 = fresh_tmp_root()
write_trade_list(tmp7 / "trades", TD7, ["A", "B", "C", "D", "E", "F"])
store7 = FakeStore()
spy7, calls7 = make_allocation_spy()

run_entry_321_with_fakes(TD7, tmp7, store7, capital=1_500_000.0, allocation_spy=spy7)
check("normal run_entry_321 day: n=6 (matches old len(symbols)-based value exactly)",
      len(calls7) > 0 and all(n == 6 for _, n in calls7), str(calls7))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 8 -- _wait_for_entry_limit_marker: normal day (no started flag) "
      "is a zero-cost no-op\n")
# ═════════════════════════════════════════════════════════════════════════════

TD8 = date(2026, 9, 24)
tmp8 = fresh_tmp_root()
(tmp8 / "trades").mkdir(parents=True, exist_ok=True)
sleep_calls8 = []

with patch.object(rt, "_RESULTS_DIR", tmp8):
    rt._wait_for_entry_limit_marker(TD8, _sleep_fn=lambda s: sleep_calls8.append(s))

check("no started flag -> _wait_for_entry_limit_marker returns immediately, zero sleeps",
      sleep_calls8 == [], str(sleep_calls8))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 9 -- _wait_for_entry_limit_marker: marker appears mid-wait -> "
      "returns promptly, no timeout alert\n")
# ═════════════════════════════════════════════════════════════════════════════

TD9 = date(2026, 9, 24)
tmp9 = fresh_tmp_root()
with patch.object(rt, "_RESULTS_DIR", tmp9):
    started9 = rt._entry_limit_started_flag_path(TD9)
    started9.parent.mkdir(parents=True, exist_ok=True)
    started9.write_text(json.dumps({"symbols": ["X"], "started_at": "t0"}))
    done9 = rt._entry_limit_done_flag_path(TD9)

    # Fake clock starts well before the deadline; each sleep_fn call advances
    # it and, on the 2nd call, writes the done marker -- simulates the sweep
    # finishing mid-wait, without any real wall-clock delay in this test.
    clock = {"now": datetime(2026, 9, 24, 15, 19, 0, tzinfo=rt._IST)}
    sleep_calls9 = []

    def fake_now9():
        return clock["now"]

    def fake_sleep9(s):
        sleep_calls9.append(s)
        clock["now"] += timedelta(seconds=s)
        if len(sleep_calls9) == 2:
            done9.write_text(json.dumps({"symbols_claimed": ["X"], "done_at": "t1"}))

    buf9 = io.StringIO()
    with redirect_stdout(buf9):
        rt._wait_for_entry_limit_marker(TD9, _now_fn=fake_now9, _sleep_fn=fake_sleep9)

check("marker appears mid-wait: returns after a few polls, not the full deadline",
      1 <= len(sleep_calls9) <= 3, str(sleep_calls9))
check("marker appears mid-wait: no timeout ALERT logged",
      "ALERT" not in buf9.getvalue(), buf9.getvalue()[-200:])
check("marker appears mid-wait: 'found -- proceeding' logged",
      "proceeding" in buf9.getvalue())


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 10 -- _wait_for_entry_limit_marker: simulated slow/hung sweep "
      "-- done flag never appears -> bounded timeout, loud alert, NO hang\n")
# ═════════════════════════════════════════════════════════════════════════════

TD10 = date(2026, 9, 24)
tmp10 = fresh_tmp_root()
with patch.object(rt, "_RESULTS_DIR", tmp10):
    started10 = rt._entry_limit_started_flag_path(TD10)
    started10.parent.mkdir(parents=True, exist_ok=True)
    started10.write_text(json.dumps({"symbols": ["X"], "started_at": "t0"}))
    # done flag deliberately never written -- simulates a hung/crashed sweep

    clock10 = {"now": datetime(2026, 9, 24, 15, 21, 0, tzinfo=rt._IST)}

    def fake_now10():
        return clock10["now"]

    sleep_calls10 = []
    def fake_sleep10(s):
        sleep_calls10.append(s)
        clock10["now"] += timedelta(seconds=s)

    buf10 = io.StringIO()
    with redirect_stdout(buf10):
        rt._wait_for_entry_limit_marker(TD10, _now_fn=fake_now10, _sleep_fn=fake_sleep10)

check("slow sweep: function returned (did not hang/raise) past the deadline", True)
check("slow sweep: fake clock actually crossed the 15:21:30 deadline",
      clock10["now"] >= clock10["now"].replace(hour=15, minute=21, second=30),
      str(clock10["now"]))
check("slow sweep: a bounded number of polls, not an infinite loop",
      0 < len(sleep_calls10) < 120, str(len(sleep_calls10)))
check("slow sweep: loud ALERT logged", "ALERT" in buf10.getvalue(), buf10.getvalue()[-300:])
check("slow sweep: alert mentions run_entry_limit and proceeding anyway",
      "run_entry_limit" in buf10.getvalue() and "Proceeding" in buf10.getvalue())


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 11 -- --symbol and --symbols are mutually exclusive\n")
# ═════════════════════════════════════════════════════════════════════════════

TD11 = date(2026, 9, 23)
tmp11 = fresh_tmp_root()
write_trade_list(tmp11 / "trades", TD11, ["A", "B"])
with patch.object(rt, "_RESULTS_DIR", tmp11):
    try:
        rt.run_entry_limit(trade_date=TD11, symbol="A", symbols=["A", "B"], capital=100.0)
        mutual_exclusion_enforced = False
    except SystemExit:
        mutual_exclusion_enforced = True
check("run_entry_limit(symbol=, symbols=) together -> SystemExit", mutual_exclusion_enforced)


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 12 -- _prefetch_ref_prices fetches every symbol CONCURRENTLY, "
      "not sequentially, and preserves per-symbol success/failure exactly\n")
# ═════════════════════════════════════════════════════════════════════════════

import time as _time_mod

_PREFETCH_DELAY = 0.3
_prefetch_syms = ["SLOWA", "SLOWB", "SLOWC", "SLOWD", "FAILSYM"]

def _slow_ref_price(sym):
    _time_mod.sleep(_PREFETCH_DELAY)
    if sym == "FAILSYM":
        raise ValueError("no candle data")
    return (100.0 + len(sym), 1520)

with patch.object(rt, "get_reference_price", _slow_ref_price):
    t0 = _time_mod.monotonic()
    result12 = rt._prefetch_ref_prices(_prefetch_syms)
    elapsed12 = _time_mod.monotonic() - t0

check("prefetch of 5 symbols (0.3s each) finishes in well under 5x0.3s=1.5s (concurrent, not sequential)",
      elapsed12 < 1.0, f"{elapsed12:.3f}s")
check("prefetch still took at least ~0.3s (didn't just skip the work)",
      elapsed12 >= _PREFETCH_DELAY * 0.8, f"{elapsed12:.3f}s")
check("successful symbols return (ref, hhmm) tuples",
      result12["SLOWA"] == (100.0 + len("SLOWA"), 1520), str(result12.get("SLOWA")))
check("failing symbol's exception is captured, not raised",
      isinstance(result12["FAILSYM"], ValueError), str(result12.get("FAILSYM")))

# End-to-end: run_entry_limit still gives the exact same per-symbol SKIP
# behavior for a ref-price failure when going through the real sizing loop
# (not just _prefetch_ref_prices in isolation).
TD12 = date(2026, 9, 23)
tmp12 = fresh_tmp_root()
write_trade_list(tmp12 / "trades", TD12, ["GOOD1", "GOOD2", "BADSYM"])
store12 = FakeStore()

def _mixed_ref_price(sym):
    if sym == "BADSYM":
        raise ValueError("no candle data at all")
    return (100.0, 1520)

buf12 = io.StringIO()
with redirect_stdout(buf12):
    run_entry_limit_with_fakes(TD12, tmp12, store12, symbols=["GOOD1", "GOOD2", "BADSYM"],
                               capital=1_500_000.0, ref_price_fn=_mixed_ref_price)
check("end-to-end: BADSYM skipped with the expected message, GOOD1/GOOD2 still entered",
      "SKIP BADSYM: reference price failed" in buf12.getvalue()
      and {p["symbol"] for p in store12.positions} == {"GOOD1", "GOOD2"},
      str({p["symbol"] for p in store12.positions}))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 13 -- fire_at: holds until the given instant right before the "
      "first tick, and is a complete no-op (never calls _hold_until) when omitted\n")
# ═════════════════════════════════════════════════════════════════════════════

TD13 = date(2026, 9, 23)
tmp13 = fresh_tmp_root()
write_trade_list(tmp13 / "trades", TD13, ["A", "B"])
store13 = FakeStore()
hold_calls13 = []

def fake_hold_until13(hh, mm, ss, label):
    hold_calls13.append((hh, mm, ss, label))

run_entry_limit_with_fakes(TD13, tmp13, store13, symbols=["A"], capital=1_500_000.0,
                           fire_at=(15, 17, 0), hold_spy=fake_hold_until13)
check("fire_at=(15,17,0) -> _hold_until called with exactly that instant",
      hold_calls13 == [(15, 17, 0, "run_entry_limit first tick")], str(hold_calls13))

TD13b = date(2026, 9, 23)
tmp13b = fresh_tmp_root()
write_trade_list(tmp13b / "trades", TD13b, ["A", "B"])
store13b = FakeStore()
hold_calls13b = []

def fake_hold_until13b(hh, mm, ss, label):
    hold_calls13b.append((hh, mm, ss, label))

run_entry_limit_with_fakes(TD13b, tmp13b, store13b, symbols=["A"], capital=1_500_000.0,
                           fire_at=None, hold_spy=fake_hold_until13b)
check("fire_at=None (default) -> _hold_until never called -- zero behavior change",
      hold_calls13b == [], str(hold_calls13b))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 14 -- prep_at: holds BEFORE the ref-price fetch/sizing loop, "
      "in the right order relative to fire_at, and is a no-op when omitted\n")
# ═════════════════════════════════════════════════════════════════════════════

TD14 = date(2026, 9, 23)
tmp14 = fresh_tmp_root()
write_trade_list(tmp14 / "trades", TD14, ["A", "B"])
store14 = FakeStore()
hold_calls14 = []
ref_price_call_order14 = []

def fake_hold_until14(hh, mm, ss, label):
    hold_calls14.append((hh, mm, ss, label))

def tracking_ref_price14(sym):
    ref_price_call_order14.append(sym)
    return (100.0, 1520)

run_entry_limit_with_fakes(TD14, tmp14, store14, symbols=["A"], capital=1_500_000.0,
                           prep_at=(15, 16, 50), fire_at=(15, 17, 0),
                           hold_spy=fake_hold_until14, ref_price_fn=tracking_ref_price14)

check("prep_at + fire_at: _hold_until called with BOTH instants, in order",
      hold_calls14 == [
          (15, 16, 50, "run_entry_limit prep (ref price + margin check)"),
          (15, 17, 0, "run_entry_limit first tick"),
      ], str(hold_calls14))
check("ref-price fetch happened (sizing ran) -- confirms prep hold didn't block sizing itself",
      ref_price_call_order14 == ["A"], str(ref_price_call_order14))

TD14b = date(2026, 9, 23)
tmp14b = fresh_tmp_root()
write_trade_list(tmp14b / "trades", TD14b, ["A", "B"])
store14b = FakeStore()
hold_calls14b = []

def fake_hold_until14b(hh, mm, ss, label):
    hold_calls14b.append((hh, mm, ss, label))

run_entry_limit_with_fakes(TD14b, tmp14b, store14b, symbols=["A"], capital=1_500_000.0,
                           prep_at=None, fire_at=None, hold_spy=fake_hold_until14b)
check("prep_at=None, fire_at=None (default) -> _hold_until never called at all",
      hold_calls14b == [], str(hold_calls14b))


# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 15 -- _cancel_then_confirm: a cancel-vs-fill race (BAJEL/FUSION, "
      "2026-10-27/11-03) must not silently undercount filled_total\n")
# ═════════════════════════════════════════════════════════════════════════════
# Reproduces the exact live incident: a tranche's bid gets outbid (triggering
# cancel+rebid), the cancel call itself raises (Dhan's real DH-906 "Order
# Status Is Changed" -- meaning the order had ALREADY fully traded), and the
# FIRST status re-check right after still returns a stale PART_TRADED
# snapshot (lower filledQty than the real final fill). Before the fix, a
# single re-check would accept that stale snapshot and `_clear_active`
# would then abandon the order id forever, permanently losing the
# difference -- confirmed live as BAJEL short 30 of 537 and FUSION short 29
# of 1548. The fix (_cancel_then_confirm) retries the status re-check until
# a TERMINAL status (TRADED here) comes back, so the raced tranche's FULL
# fill gets credited instead of the stale partial one.

TD15 = date(2026, 9, 23)
tmp15 = fresh_tmp_root()
write_trade_list(tmp15 / "trades", TD15, ["RACED"])
store15 = FakeStore()

order_qty15: dict[str, tuple[int, float]] = {}
call_count15: dict[str, int] = {}
counter15 = {"n": 0}


total_real_qty_placed15 = {"n": 0}


def fake_buy15(symbol, exch, qty, order_type=None, price=None, product=None,
               dry_run=False, **kw):
    counter15["n"] += 1
    oid = f"ORD{counter15['n']}"
    order_qty15[oid] = (qty, price or 100.0)
    total_real_qty_placed15["n"] += qty
    return oid


def fake_order_status15(oid):
    call_count15[oid] = call_count15.get(oid, 0) + 1
    qty, price = order_qty15[oid]
    if oid == "ORD1":
        # The raced tranche: first 2 checks (the main-loop snapshot, then
        # _cancel_then_confirm's own first re-check) return a stale
        # PART_TRADED -- only the 3rd check (after one retry) reveals the
        # real, full TRADED fill.
        if call_count15[oid] <= 2:
            return {"orderStatus": "PART_TRADED", "filledQty": 4, "averageTradedPrice": price}
        return {"orderStatus": "TRADED", "filledQty": qty, "averageTradedPrice": price}
    # Every other tranche: plain immediate full fill, nothing racy.
    return {"orderStatus": "TRADED", "filledQty": qty, "averageTradedPrice": price}


def fake_cancel_order15(oid):
    if oid == "ORD1" and call_count15.get(oid, 0) <= 1:
        # Simulates Dhan's real DH-906 "Order Status Is Changed" -- the
        # cancel itself fails because the order had already traded.
        raise RuntimeError("Order Status Is Changed")
    return None


# Bid improves after tick 1 (100.0 -> 101.0), forcing exactly one
# cancel+rebid decision on ORD1 -- then holds steady so later re-placed
# tranches aren't raced again.
quote_tick15 = {"n": 0}


def fake_quote_batch15(syms):
    quote_tick15["n"] += 1
    bid = 100.0 if quote_tick15["n"] == 1 else 101.0
    return {s: {"best_bid": bid, "last_price": bid, "upper_circuit": None} for s in syms}


fakes15 = entry_limit_fakes()
fakes15["buy"] = fake_buy15
fakes15["_dhan_order_status"] = fake_order_status15
fakes15["_dhan_cancel_order"] = fake_cancel_order15
fakes15["_get_quote_batch"] = fake_quote_batch15

patches15 = [
    patch.object(rt, "_RESULTS_DIR", tmp15),
    patch.object(rt, "_LOG_DIR", tmp15 / "trades"),
    patch.object(rt, "_load_long_pos", store15.load),
    patch.object(rt, "_save_long_pos", store15.save),
    patch.object(rt.time, "sleep", lambda s: None),
    patch.object(rt, "_sync_pnl_workbook", lambda: None),
    patch.object(rt.notify, "send_entry", MagicMock()),
    patch.object(rt.notify, "send_entry_failed", MagicMock()),
    # Pin well before the 1520 cutoff -- without this, a test run outside
    # real trading hours falls straight into the cutoff/MARKET-sweep
    # branch (which polls fills via a totally different function,
    # _poll_fill_strict) and never exercises the normal-tick cancel+rebid
    # path (_do_cancel/_cancel_then_confirm) this scenario exists to test.
    patch.object(rt, "_now_hhmm", lambda: 1517),
] + [patch.object(rt, name, fn) for name, fn in fakes15.items()]

from contextlib import ExitStack
with ExitStack() as stack15:
    for p in patches15:
        stack15.enter_context(p)
    rt.run_entry_limit(trade_date=TD15, dry_run=False, capital=40_000.0, symbols=["RACED"])

check("ORD1's cancel was actually raced (raised) at least once, not a no-op test",
      call_count15.get("ORD1", 0) >= 3, str(call_count15.get("ORD1")))
check("RACED entered with its FULL real fill (100), not short by the raced "
      "tranche's stale partial credit",
      len(store15.positions) == 1 and store15.positions[0]["actual_fill_quantity"] == 100,
      str(store15.positions))
# The discriminating check: the loop re-sizes each new tranche off
# st.remaining (initial_desired - filled_total), so an undercounted credit
# doesn't just under-report -- it makes the loop place EXTRA real orders to
# "catch up" to initial_desired, silently over-buying at the broker while
# still recording exactly 100. This is exactly what happened live (BAJEL
# recorded 507 but the broker held 537): total REAL quantity sent to buy()
# must equal the recorded 100 exactly, not exceed it.
check("no silent over-buying to compensate for an undercounted credit -- "
      "total real quantity placed at the broker equals the recorded 100, not more",
      total_real_qty_placed15["n"] == 100, str(total_real_qty_placed15["n"]))

# ═════════════════════════════════════════════════════════════════════════════
print("\nScenario 16 -- cancel acknowledged but the order keeps filling past "
      "_cancel_then_confirm's whole retry budget (AONESTEELS, 2026-12-02)\n")
# ═════════════════════════════════════════════════════════════════════════════
# Live incident: a 38-share tranche read PART_TRADED 12/38, the cancel was
# acknowledged, and every status re-check inside the ~1.2s retry budget still
# read PART_TRADED (20, 20, 20, 28) -- the order only finished at 38/38 about
# 4s later. Scenario 15's fix retries until TERMINAL, but gives up after 3
# retries and returned that non-terminal snapshot; the loop credited 28,
# cleared the order id, and never saw the last 10 shares -- then bought 10
# extra elsewhere to reach its target (broker held 395 vs 385 recorded).
# Fix: a non-terminal order is parked as "pending", its unfilled quantity is
# held out of st.remaining (no over-buying meanwhile), and it is re-checked
# on later ticks / before the cutoff sweep / before saving, so the late fill
# is credited. Discriminating signal: total REAL quantity placed must equal
# the recorded quantity (old code: recorded 100, placed 102).

TD16 = date(2026, 9, 24)
tmp16 = fresh_tmp_root()
write_trade_list(tmp16 / "trades", TD16, ["LATEFILL"])
store16 = FakeStore()

order_qty16: dict[str, tuple[int, float]] = {}
calls16: dict[str, int] = {}
counter16 = {"n": 0}
placed16 = {"n": 0}


def fake_buy16(symbol, exch, qty, order_type=None, price=None, product=None,
               dry_run=False, **kw):
    counter16["n"] += 1
    oid = f"ORD{counter16['n']}"
    order_qty16[oid] = (qty, price or 100.0)
    placed16["n"] += qty
    return oid


def fake_order_status16(oid):
    calls16[oid] = calls16.get(oid, 0) + 1
    qty, price = order_qty16[oid]
    if oid == "ORD1":
        # call 1 = main-loop snapshot; calls 2-5 = _cancel_then_confirm's
        # initial re-check + its 3 retries -- ALL still non-terminal and
        # rising. Only a later, separate check sees the real final fill.
        partial = {1: 4, 2: 6, 3: 6, 4: 6, 5: 8}
        if calls16[oid] in partial:
            return {"orderStatus": "PART_TRADED", "filledQty": partial[calls16[oid]],
                    "averageTradedPrice": price}
        return {"orderStatus": "TRADED", "filledQty": qty, "averageTradedPrice": price}
    return {"orderStatus": "TRADED", "filledQty": qty, "averageTradedPrice": price}


quote16 = {"n": 0}


def fake_quote_batch16(syms):
    quote16["n"] += 1
    bid = 100.0 if quote16["n"] == 1 else 101.0
    return {s: {"best_bid": bid, "last_price": bid, "upper_circuit": None} for s in syms}


fakes16 = entry_limit_fakes()
fakes16["buy"] = fake_buy16
fakes16["_dhan_order_status"] = fake_order_status16
fakes16["_dhan_cancel_order"] = lambda oid: None   # cancel is ACKNOWLEDGED, no error
fakes16["_get_quote_batch"] = fake_quote_batch16

patches16 = [
    patch.object(rt, "_RESULTS_DIR", tmp16),
    patch.object(rt, "_LOG_DIR", tmp16 / "trades"),
    patch.object(rt, "_load_long_pos", store16.load),
    patch.object(rt, "_save_long_pos", store16.save),
    patch.object(rt.time, "sleep", lambda s: None),
    patch.object(rt, "_sync_pnl_workbook", lambda: None),
    patch.object(rt.notify, "send_entry", MagicMock()),
    patch.object(rt.notify, "send_entry_failed", MagicMock()),
    patch.object(rt, "_now_hhmm", lambda: 1517),
] + [patch.object(rt, name, fn) for name, fn in fakes16.items()]

with ExitStack() as stack16:
    for p_ in patches16:
        stack16.enter_context(p_)
    rt.run_entry_limit(trade_date=TD16, dry_run=False, capital=40_000.0, symbols=["LATEFILL"])

check("ORD1 was checked past the whole cancel-confirm retry budget (>=6 status calls)",
      calls16.get("ORD1", 0) >= 6, str(calls16.get("ORD1")))
check("LATEFILL recorded with the FULL 100 shares",
      len(store16.positions) == 1 and store16.positions[0]["actual_fill_quantity"] == 100,
      str(store16.positions))
check("no over-buying: total REAL quantity placed equals the recorded 100 "
      "(old behaviour placed 102 for a recorded 100)",
      placed16["n"] == 100, str(placed16["n"]))


print()
if failures:
    print(f"{failures} check(s) FAILED.")
    sys.exit(1)
print("All checks PASSED.")
sys.exit(0)
