#!/usr/bin/env python3.11
"""NIFTY "Heavyweights Meter" -- SIGNAL-ONLY paper runner (data, state, log, Telegram).

    python3.11 research/nifty_meter/run.py                      # live: cron at 09:55 IST
    python3.11 research/nifty_meter/run.py --replay 2026-12-23  # past day, prints instead of sending

Never places an order. Auth is dhan.auth.get_session() only: this file never calls
RenewToken and never writes dhan/.token.json (the 08:00/20:00 cron owns renewal).
The strategy itself is in strategy.py (pure logic).

Live loop: a 5-minute check at 10:00, 10:05 ... 15:15 (just after the previous 1-min
candle completes) sends a Telegram message whenever the meter is STRONG or WEAK; only
the 15-minute checks 10:00-14:30 can open the paper trade. While a paper position is open NIFTY is
polled every minute for the stop. The day is rebuilt from the candles on every tick, so
a restart cannot create a second trade; state/ only remembers what was already sent.
"""
from __future__ import annotations

import argparse
import csv
import fcntl
import html
import json
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "pipeline"))
sys.path.insert(0, str(HERE))

import data_loader                      # noqa: E402  (loads pipeline/.env, shared candle rate limiter)
import strategy as st                   # noqa: E402
from dhan import trade                  # noqa: E402
from dhan.auth import BASE_URL, get_session   # noqa: E402

IST = ZoneInfo("Asia/Kolkata")
OUT_DIR = ROOT / "results" / "nifty_meter"
TRADES_CSV = OUT_DIR / "trades.csv"
STATE_DIR = HERE / "state"
CSV_FIELDS = ["date", "status", "side", "signal_time", "entry", "day_open", "stop", "meter",
              "exit_time", "exit_price", "exit_reason", "points", "note"]

SETTLE_S = 5            # wait after the minute boundary before fetching
RETRY_S = 10               # pause between refetches of a check with missing candles
RETRY_WINDOW_S = 60        # ... for at most this long before the fault is declared
FINAL_DEADLINE = 15 * 60 + 45


def log(msg: str) -> None:
    print(f"{datetime.now(IST):%Y-%m-%d %H:%M:%S}  {msg}", flush=True)


# ── data ──────────────────────────────────────────────────────────────────────

_nifty = None


def resolve_nifty() -> tuple:
    """(securityId, exchangeSegment, instrument) for NIFTY 50 spot, from the Dhan scrip master."""
    global _nifty
    if _nifty:
        return _nifty
    trade._refresh_if_stale()
    rows = []
    with open(trade._CACHE_FILE, newline="") as f:
        for r in csv.DictReader(f):
            if (r.get("SEM_EXM_EXCH_ID") == "NSE" and r.get("SEM_SEGMENT") == "I"
                    and r.get("SEM_INSTRUMENT_NAME") == "INDEX"
                    and (r.get("SEM_TRADING_SYMBOL") or "").strip().upper() == "NIFTY"):
                rows.append(r["SEM_SMST_SECURITY_ID"].strip())
    if len(rows) != 1:
        raise RuntimeError(f"expected exactly one NSE index row for NIFTY in the scrip master, got {rows}")
    _nifty = (rows[0], "IDX_I", "INDEX")
    return _nifty


def fetch_index(session, day: date) -> list:
    """NIFTY spot 1-min candles. data_loader._fetch_dhan_chunk hardcodes NSE_EQ/EQUITY, so
    the index call is repeated here with the same rate limiter, retry and parser."""
    sid, seg, ins = resolve_nifty()
    payload = {"securityId": sid, "exchangeSegment": seg, "instrument": ins, "interval": 1,
               "oi": False, "fromDate": f"{day} 00:00:00", "toDate": f"{day} 23:59:59"}
    backoff = data_loader._RETRY_BACKOFF
    for attempt in range(data_loader._MAX_RETRIES + 1):
        data_loader._candle_rate_limiter.acquire()
        resp = session.post(f"{BASE_URL}/charts/intraday", json=payload, timeout=30)
        if resp.status_code == 429 and attempt < data_loader._MAX_RETRIES:
            time.sleep(backoff)
            backoff *= 2
            continue
        break
    if not resp.ok:
        raise RuntimeError(f"NIFTY candles: HTTP {resp.status_code} {resp.text[:200]}")
    body = resp.json()
    if isinstance(body, dict) and body.get("status") == "failure":
        raise RuntimeError(f"NIFTY candles failed: {body.get('remarks')}")
    return data_loader._transpose_response(body)


def rows_to_bars(rows: list, day: date, before_min: int | None) -> dict:
    """Candle rows -> {minute: Bar}; completed candles only (minute < before_min)."""
    out = {}
    for ts, o, h, l, c, *_ in rows:
        dt = datetime.fromisoformat(ts).astimezone(IST)
        m = dt.hour * 60 + dt.minute
        if dt.date() != day or m < st.OPEN_MIN or m > st.LAST_BAR:
            continue
        if before_min is not None and m >= before_min:
            continue
        out[m] = st.Bar(float(o), float(h), float(l), float(c))
    return out


def fetch_bars(session, day: date, symbols: list, before_min: int | None) -> tuple:
    """({symbol: {minute: Bar}}, {symbol: error text}). A failed symbol gets no bars, which
    the strategy sees as a data fault -- nothing is ever filled in."""
    bars, errors = {}, {}
    for s in symbols:
        try:
            rows = fetch_index(session, day) if s == st.INDEX else \
                data_loader._fetch_dhan_chunk(session, str(trade.security_id(s)), day, day, 1)
            bars[s] = rows_to_bars(rows, day, before_min)
        except Exception as exc:                       # noqa: BLE001
            errors[s] = f"{type(exc).__name__}: {exc}"[:200]
            bars[s] = {}
    return bars, errors


NO_DATA_ALERT = ("no candles for any of the 11 symbols (market holiday, or Dhan has no data). "
                 "Retrying at every 5-minute check until 15:15; a holiday ends here with just this alert.")


def no_data_at_all(bars: dict, errors: dict) -> bool:
    """True when every symbol came back empty without any fetch error: a holiday or a
    silent outage. With fetch errors it is an ordinary data fault instead."""
    return not errors and not any(bars.get(s) for s in st.SYMBOLS)


def settle_check(T: int, known_gaps: set, step, clock=None, sleep=None,
                window_s: float = RETRY_WINDOW_S, retry_s: float = RETRY_S):
    """Late candles: refetch for up to window_s seconds before a data fault is declared.

    step() fetches, merges and evaluates once -> (DayResult, fetch_errors). Refetching
    continues only while check T is a fault AND some of its missing candles have not yet
    had their full window (known_gaps = candles already declared missing at an earlier
    check). So a permanent gap costs one 60 s wait, not 60 s at every later check.
    Returns (DayResult, Check for T or None, fetch_errors); the caller records chk.gaps
    as declared when the check is still a fault.
    """
    clock, sleep = clock or time.monotonic, sleep or time.sleep     # looked up at call time
    t0 = clock()
    while True:
        res, errors = step()
        chk = next((c for c in res.checks if c.minute == T), None)
        fresh = [g for g in (chk.gaps if chk else []) if tuple(g) not in known_gaps]
        if chk is None or chk.ok or not fresh:
            return res, chk, errors
        left = window_s - (clock() - t0)
        if left <= 0:
            return res, chk, errors
        sleep(min(retry_s, left))


# ── messages ──────────────────────────────────────────────────────────────────

def format_alert(alert: st.Alert) -> str:
    c = alert.check
    fo = ("> open + 50" if c.label == "STRONG" else "< open")
    lines = [
        f"NIFTY METER  {st.hhmm(c.minute)}  {c.label}",
        f"NIFTY {c.price:.2f}   from open {c.price - c.day_open:+.2f} pts",
        f"day high {c.day_high:.2f}   low {c.day_low:.2f}   open {c.day_open:.2f}",
        f"meter {c.meter:.1f}%",
        f"open filter ({fo}): {'PASS' if c.filter_ok else 'FAIL'}",
        ("PAPER ENTRY -- " if alert.paper_entry else "") + alert.note,
        "",
        f"{'stock':<11}{'wt%':>6}{'since 09:15':>13}{'meter pts 5m':>14}",
    ]
    for r in sorted(c.stocks, key=lambda r: -r.weight):
        lines.append(f"{r.symbol:<11}{r.weight * 100:>6.1f}{r.pct_since_open:>+12.2f}%{r.pts_5m:>+14.2f}")
    lines.append(f"{'sum':<11}{'':>6}{'':>13}{sum(r.pts_5m for r in c.stocks):>+14.2f}")
    return "\n".join(lines)


def trade_line(T: int, res: st.DayResult) -> str:
    """Where the paper trade stands as of check T (only what was known by then)."""
    sig, ex = res.signal, res.exit
    if sig is not None and sig.minute <= T:
        if ex is not None and ex.minute < T:
            return (f"paper trade: {sig.side} from {st.hhmm(sig.minute)} @ {sig.entry:.2f} CLOSED "
                    f"{st.hhmm(ex.minute)} @ {ex.price:.2f} ({ex.reason}) {res.points:+.2f} pts")
        return (f"paper trade: {sig.side} from {st.hhmm(sig.minute)} @ {sig.entry:.2f}, stop {sig.stop:.2f}, "
                f"OPEN")
    if res.filtered_at is not None and res.filtered_at <= T:
        return f"paper trade: none today (first signal at {st.hhmm(res.filtered_at)} failed the open filter)"
    if T > st.LAST_ENTRY_CHECK:
        return f"paper trade: none (no new entries after {st.hhmm(st.LAST_ENTRY_CHECK)})"
    return "paper trade: none yet, watching"


def status_parts(chk: st.Check, res: st.DayResult) -> tuple:
    """(text above the table, the table, text below it). The 15-minute status, in plain words: where NIFTY is, what the meter says, how far each
    side is from a signal, and which heavyweights moved the meter."""
    T, p = chk.minute, chk.price
    m = chk.meter                       # None while the basket range is still zero (e.g. a flat test day)
    tick = lambda ok: "✅" if ok else "❌"
    to_hi = (p / chk.day_high - 1) * 100
    to_lo = (p / chk.day_low - 1) * 100
    from_open = p - chk.day_open
    d15 = sum(r.pts_15m or 0 for r in chk.stocks)

    long_c = [
        (p >= chk.day_high * st.NEAR_HIGH, f"NIFTY at its day high (within 0.1%)   now {to_hi:+.2f}% from high"),
        (m is not None and m >= st.STRONG_METER, f"meter {st.STRONG_METER:.0f} or more   now {'n/a' if m is None else f'{m:.1f}'}"),
        (p > chk.day_open + st.LONG_OPEN_MARGIN, f"NIFTY more than {st.LONG_OPEN_MARGIN} pts above today's open   now {from_open:+.1f}"),
    ]
    short_c = [
        (p <= chk.day_low * st.NEAR_LOW, f"NIFTY at its day low (within 0.1%)   now {to_lo:+.2f}% from low"),
        (m is not None and m <= st.WEAK_METER, f"meter {st.WEAK_METER:.0f} or less   now {'n/a' if m is None else f'{m:.1f}'}"),
        (p < chk.day_open, f"NIFTY below today's open   now {from_open:+.1f}"),
    ]
    head = {"STRONG": "STRONG (long setup)", "WEAK": "WEAK (short setup)"}.get(chk.label, "no signal")
    when = ("a signal now counts as a paper entry" if T <= st.LAST_ENTRY_CHECK
            else "information only: no new entries after 14:30")
    lines = [
        f"NIFTY METER {st.hhmm(T)}: {head}",
        f"({when})",
        "",
        f"NIFTY now {p:.2f}   ({from_open:+.2f} vs today's open {chk.day_open:.2f})",
        f"Today's high {chk.day_high:.2f}   low {chk.day_low:.2f}",
        "",
        f"METER {'n/a' if m is None else f'{m:.1f}'} out of 100",
        "  (0 = the 10 heavyweights at their weakest of the day, 100 = at their strongest)",
        f"  moved {d15:+.1f} in the last 15 min",
        "",
    ]
    for name, conds in (("LONG needs all 3", long_c), ("SHORT needs all 3", short_c)):
        lines.append(f"{name}: {sum(ok for ok, _ in conds)} of 3 met")
        lines += [f"  {tick(ok)} {txt}" for ok, txt in conds]
        lines.append("")
    lines.append(trade_line(T, res))
    lines += ["", "HEAVYWEIGHTS (biggest first)"]
    table = [f"{'stock':<11}{'weight':>7}{'today':>8}{'15m effect':>12}"]
    for r in sorted(chk.stocks, key=lambda r: -r.weight):
        eff = "n/a" if r.pts_15m is None else f"{r.pts_15m:+.1f}"
        table.append(f"{r.symbol:<11}{r.weight * 100:>6.0f}%{r.pct_since_open:>+7.2f}%{eff:>12}")
    foot = ("today = % change since 09:15\n15m effect = points this stock added to the meter "
            "in the last 15 minutes")
    return "\n".join(lines), "\n".join(table), foot


def format_status(chk: st.Check, res: st.DayResult) -> str:
    """Plain-text version (replay / tests)."""
    return "\n".join(status_parts(chk, res))


def deliver_status(sender, chk: st.Check, res: st.DayResult) -> None:
    """Telegram: normal wrapping text, with only the stock table in a monospace box (a whole-message
    box scrolls sideways on a phone and cuts lines off)."""
    if hasattr(sender, "send_status"):
        sender.send_status("live_tracking", status_parts(chk, res))
    else:
        sender.send("live_tracking", format_status(chk, res))


def format_status_fault(T: int, chk: st.Check) -> str:
    return f"NIFTY METER  {st.hhmm(T)}  STATUS unavailable: missing/stale data: {', '.join(chk.fault)}"


STATUS_STEP = 15          # minutes between the status messages (live_tracking topic)


def status_due(T: int) -> bool:
    return T % STATUS_STEP == 0


def format_entry(sig: st.Signal) -> str:
    return (f"NIFTY METER  PAPER ENTRY  {sig.side}  {st.hhmm(sig.minute)}\n"
            f"entry {sig.entry:.2f}   stop {sig.stop:.2f}   day open {sig.day_open:.2f}\n"
            f"meter {sig.meter:.1f}%   (signal only, no order placed)")


def format_exit(sig: st.Signal, ex: st.Exit, pts: float) -> str:
    return (f"NIFTY METER  PAPER EXIT  {sig.side}  {st.hhmm(ex.minute)}  ({ex.reason})\n"
            f"entry {sig.entry:.2f} -> exit {ex.price:.2f}   {pts:+.2f} pts gross")


class Sender:
    """Telegram via pipeline/notify.py (imported lazily: it needs the .env credentials)."""
    def send(self, topic: str, text: str) -> None:
        import notify
        notify._send(f"<pre>{html.escape(text)}</pre>", topic)


    def send_status(self, topic: str, parts: tuple) -> None:
        import notify
        head, table, foot = (html.escape(x) for x in parts)
        notify._send(f"{head}\n<pre>{table}</pre>\n{foot}", topic)


class PrintSender:
    """--replay: print what would have been sent."""
    def send(self, topic: str, text: str) -> None:
        print(f"\n--- would send [{topic}] ---\n{text}")

    def send_status(self, topic: str, parts: tuple) -> None:
        self.send(topic, "\n".join(parts))


# ── state and log ─────────────────────────────────────────────────────────────

def state_path(day: date) -> Path:
    return STATE_DIR / f"state_{day}.json"


def load_state(day: date) -> dict:
    p = state_path(day)
    base = {"date": str(day), "last_check": 0, "faulted": [], "sent": [], "status_sent": [], "texts": [],
            "declared_gaps": [], "no_data": False, "entry_sent": False, "filtered_sent": False, "exit_sent": False, "logged": False}
    if p.exists():
        try:
            base.update(json.loads(p.read_text()))
        except Exception:                                # noqa: BLE001
            log(f"state file unreadable, starting from the candles: {p}")
    return base


def save_state(state: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    p = state_path(date.fromisoformat(state["date"]))
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    tmp.replace(p)


def log_row(day: date, res: st.DayResult, note: str, status: str | None = None) -> None:
    """One row per day in results/nifty_meter/trades.csv (replaces an existing row for the day)."""
    sig, ex = res.signal, res.exit
    row = {"date": str(day), "status": status or res.status,
           "side": sig.side if sig else "", "signal_time": st.hhmm(sig.minute) if sig else "",
           "entry": f"{sig.entry:.2f}" if sig else "", "day_open": f"{sig.day_open:.2f}" if sig else "",
           "stop": f"{sig.stop:.2f}" if sig else "", "meter": f"{sig.meter:.1f}" if sig else "",
           "exit_time": st.hhmm(ex.minute) if ex else "", "exit_price": f"{ex.price:.2f}" if ex else "",
           "exit_reason": ex.reason if ex else "", "points": f"{res.points:+.2f}" if ex else "",
           "note": note}
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rows = []
    if TRADES_CSV.exists():
        with open(TRADES_CSV, newline="") as f:
            rows = [r for r in csv.DictReader(f) if r["date"] != str(day)]
    rows.append(row)
    rows.sort(key=lambda r: r["date"])
    with open(TRADES_CSV, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        w.writerows(rows)


def day_note(res: st.DayResult) -> str:
    faults = [c for c in res.checks if c.fault]
    entry_faults = [c for c in faults if c.minute % st.ENTRY_STEP == 0 and c.minute <= st.LAST_ENTRY_CHECK]
    parts = []
    if res.filtered_at is not None:
        parts.append(f"first signal {st.hhmm(res.filtered_at)} failed the open filter")
    if entry_faults:
        parts.append("data fault at 15-min check(s) " + ",".join(st.hhmm(c.minute) for c in entry_faults))
    if res.monitor_gaps:
        parts.append(f"{len(res.monitor_gaps)} NIFTY candle(s) missing while in trade")
    return "; ".join(parts)


# ── replay ────────────────────────────────────────────────────────────────────

def replay(day: date, write_log: bool) -> int:
    session, _ = get_session()
    bars, errors = fetch_bars(session, day, st.SYMBOLS, None)
    for s, e in errors.items():
        print(f"fetch error {s}: {e}")
    if not bars.get(st.INDEX):
        print(f"{day}: no NIFTY candles (holiday, or Dhan has no intraday data for that date)")
        return 1
    sender = PrintSender()
    res = st.evaluate_day(bars, st.CLOSE_MIN)
    n_ok = sum(1 for c in res.checks if c.ok)
    print(f"{day}: {len(res.checks)} five-minute checks, {n_ok} evaluated, "
          f"{sum(1 for c in res.checks if c.fault)} data faults, {len(res.alerts)} STRONG/WEAK alerts")
    for c in res.checks:
        if c.fault:
            print(f"  {st.hhmm(c.minute)} DATA FAULT: {', '.join(c.fault)}")
    for c in res.checks:
        if c.ok and status_due(c.minute):
            deliver_status(sender, c, res)
    for a in res.alerts:
        sender.send("signals", format_alert(a))
    if res.signal:
        sender.send("entries_exits", format_entry(res.signal))
    if res.exit:
        sender.send("entries_exits", format_exit(res.signal, res.exit, res.points))
    print("\n=== replay result ===")
    sig, ex = res.signal, res.exit
    if sig:
        print(f"{day}  {sig.side} at {st.hhmm(sig.minute)}  entry {sig.entry:.2f}  stop {sig.stop:.2f}  "
              f"day_open {sig.day_open:.2f}  meter {sig.meter:.1f}%")
        if ex:
            print(f"        exit {st.hhmm(ex.minute)} @ {ex.price:.2f} ({ex.reason})  {res.points:+.2f} pts gross")
        else:
            print(f"        still open ({res.status})")
        if res.monitor_gaps:
            print(f"        NOTE: {len(res.monitor_gaps)} NIFTY candle(s) missing while in trade")
    else:
        print(f"{day}  no trade ({res.status}) {day_note(res)}")
    if write_log:
        log_row(day, res, (day_note(res) + " [replay]").strip())
        print(f"row written to {TRADES_CSV}")
    return 0


# ── live ──────────────────────────────────────────────────────────────────────

def now_ist() -> datetime:
    return datetime.now(IST)


def sleep_until(target: datetime) -> None:
    while True:
        left = (target - now_ist()).total_seconds()
        if left <= 0:
            return
        time.sleep(min(left, 30))


def at(day: date, minute: int, second: int = SETTLE_S) -> datetime:
    return datetime(day.year, day.month, day.day, minute // 60, minute % 60, second, tzinfo=IST)


def run_live() -> int:
    day = now_ist().date()
    if day.weekday() >= 5:
        log("weekend, nothing to do")
        return 0
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    lock = open(STATE_DIR / f"lock_{day}", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another nifty_meter run holds today's lock, exiting")
        return 0

    sender = Sender()
    try:
        session, _ = get_session()
    except Exception as exc:                             # noqa: BLE001
        sender.send("errors", f"NIFTY METER: no valid Dhan token ({type(exc).__name__}). Not renewing here; the 08:00/20:00 cron owns that.")
        log(f"no Dhan session: {exc}")
        return 1
    try:
        resolve_nifty()
    except Exception as exc:                             # noqa: BLE001
        sender.send("errors", f"NIFTY METER: cannot resolve NIFTY spot id: {exc}")
        return 1

    state = load_state(day)
    if state["logged"]:
        log("today is already finished and logged, exiting")
        return 0
    bars: dict = {s: {} for s in st.SYMBOLS}
    last_res: st.DayResult | None = None
    failures = 0
    log(f"started; last processed check {st.hhmm(state['last_check']) if state['last_check'] else '-'}")

    def alert_once(text: str) -> None:
        if text not in state["texts"]:
            state["texts"].append(text)
            save_state(state)
            sender.send("errors", "NIFTY METER: " + text)

    while True:
        now = now_ist()
        nm = now.hour * 60 + now.minute
        pending = [t for t in st.ALERT_CHECKS if t > state["last_check"]]
        wakes = []
        if pending:
            wakes.append(at(day, pending[0]))                      # next 5-minute check
        if last_res is not None and last_res.status == "OPEN":
            wakes.append(at(day, nm + 1))                          # watch the stop every minute
        if last_res is None and nm >= st.FIRST_CHECK:
            wakes.append(now)                                      # restart: rebuild at once
        if not wakes:
            log("nothing left to wait for")
            return 0
        sleep_until(min(wakes))
        now = now_ist()
        nm = now.hour * 60 + now.minute

        try:
            due = [t for t in st.ALERT_CHECKS if state["last_check"] < t <= nm]
            T = due[-1] if due else None
            symbols = st.SYMBOLS if T is not None else [st.INDEX]
            known = {tuple(g) for g in state["declared_gaps"]}

            def step():
                nonlocal nm
                now_ = now_ist()
                nm = now_.hour * 60 + now_.minute
                new, errs = fetch_bars(session, day, symbols, nm)
                # keep earlier good candles when a fetch fails: the strategy then sees a
                # missing latest candle (stale) and declares a data fault instead of guessing
                bars.update({s_: v for s_, v in new.items() if s_ not in errs})
                return st.evaluate_day(bars, nm, frozenset(state["faulted"])), errs

            if T is None:                                          # minute tick while in a position
                res, errors = step()
                chk = None
            else:
                # no refetch window once "no data at all" is known (holiday/outage)
                res, chk, errors = settle_check(T, known, step,
                                                window_s=0 if state["no_data"] else RETRY_WINDOW_S)
            last_res = res

            if T is not None:
                state["no_data"] = no_data_at_all(bars, errors)
                if state["no_data"]:
                    # holiday or total outage: one alert, then keep retrying every check until 15:15
                    log(f"{st.hhmm(T)} no candles for any of the 11 symbols")
                    alert_once(NO_DATA_ALERT)
                elif chk is not None and chk.fault:
                    log(f"{st.hhmm(T)} data fault: {chk.fault} {errors}")
                    state["declared_gaps"] = sorted({*known, *map(tuple, chk.gaps)})
                    if T % st.ENTRY_STEP == 0 and T <= st.LAST_ENTRY_CHECK:   # an entry check was lost
                        state["faulted"].append(T)
                        # constant text for the same gap, so alert_once sends it once, not at every check
                        alert_once(f"entry checks skipped from {st.hhmm(min(state['faulted']))}, "
                                   f"missing/stale data: {', '.join(chk.fault)} {errors or ''}".strip())
                for a in res.alerts:
                    if a.check.minute == T and T not in state["sent"]:
                        state["sent"].append(T)
                        save_state(state)
                        sender.send("signals", format_alert(a))
                        log(f"{st.hhmm(T)} {a.check.label} sent ({a.note})")
                if status_due(T) and T not in state["status_sent"] and not state["no_data"]:
                    try:                               # a status problem must never block alerts, entries or exits
                        if chk is not None:
                            state["status_sent"].append(T)
                            save_state(state)
                            if chk.ok:
                                deliver_status(sender, chk, res)
                            else:
                                sender.send("live_tracking", format_status_fault(T, chk))
                            log(f"{st.hhmm(T)} status sent")
                    except Exception as exc:           # noqa: BLE001
                        log(f"{st.hhmm(T)} status failed: {type(exc).__name__}: {exc}")
                        alert_once(f"15-minute status failed: {type(exc).__name__}: {str(exc)[:120]}")
                state["last_check"] = T
            if res.signal and not state["entry_sent"]:
                state["entry_sent"] = True
                save_state(state)
                sender.send("entries_exits", format_entry(res.signal))
            if res.status == "FILTERED" and not state["filtered_sent"]:
                state["filtered_sent"] = True
                save_state(state)
                sender.send("entries_exits", f"NIFTY METER: first signal at {st.hhmm(res.filtered_at)} "
                                             "failed the open filter, no trade today")
            if res.exit and not state["exit_sent"]:
                state["exit_sent"] = True
                save_state(state)
                sender.send("entries_exits", format_exit(res.signal, res.exit, res.points))
            if res.signal and res.monitor_gaps:
                alert_once(f"{len(res.monitor_gaps)} NIFTY candle(s) missing while in trade "
                           f"(first {st.hhmm(res.monitor_gaps[0])})")
            save_state(state)

            if res.status == "OPEN" and nm >= FINAL_DEADLINE:
                log_row(day, res, "close candle never arrived; position unresolved", status="UNRESOLVED")
                alert_once("15:29 NIFTY candle never arrived, paper position left unresolved")
                state["logged"] = True
                save_state(state)
                return 1
            if state["last_check"] >= st.LAST_ALERT_CHECK and res.status != "OPEN":
                if no_data_at_all(bars, {}):
                    log_row(day, res, "no candles for any symbol all day (market holiday or Dhan outage)",
                            status="NO_DATA")
                else:
                    log_row(day, res, day_note(res))
                state["logged"] = True
                save_state(state)
                log(f"day finished: {res.status} {res.points if res.points is not None else ''}")
                return 0
            failures = 0
        except Exception as exc:                                    # noqa: BLE001
            failures += 1
            log(f"tick failed ({failures}): {type(exc).__name__}: {exc}")
            alert_once(f"tick failed: {type(exc).__name__}: {str(exc)[:150]}")
            if failures >= 30:
                return 1
            time.sleep(20)


def main() -> int:
    ap = argparse.ArgumentParser(description="NIFTY Heavyweights Meter, signal-only paper runner")
    ap.add_argument("--replay", metavar="YYYY-MM-DD", help="run a past day, print instead of sending")
    ap.add_argument("--write-log", action="store_true", help="with --replay: also write the day's row to trades.csv")
    args = ap.parse_args()
    if args.replay:
        return replay(date.fromisoformat(args.replay), args.write_log)
    return run_live()


if __name__ == "__main__":
    sys.exit(main())
