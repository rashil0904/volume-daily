"""NIFTY "Heavyweights Meter" -- pure strategy logic (no I/O, no clock, no network).

SIGNAL-ONLY / PAPER. Nothing in here places or can place an order.

Data model
  bars = {symbol: {minute_of_day: Bar}} for "NIFTY" plus the 10 heavyweights, 1-minute
  candles labelled by their START minute (09:15 candle = minute 555), completed candles
  only. "Price at time T" is the close of the candle before T (10:30 uses the 10:29 one).

Meter (every symbol needs a candle for every minute 09:15 .. T-1, otherwise the check is
a data fault and nothing is computed -- values are never filled in):
  base_i = 09:15 close of stock i;  w_i = weight / sum(weights)
  B  = sum w_i * close_i / base_i      (BH with highs, BL with lows, per minute)
  Top = max BH so far, Bottom = min BL so far (both include 09:15)
  meter = (B - Bottom) / (Top - Bottom) * 100

Rules (unchanged by the 5-minute notifications)
  ENTRY is evaluated only on the 15-minute checks 10:00 .. 14:30 (LAST_ENTRY_CHECK). First qualifying check
  of the day is the only one that counts; if it fails the open filter there is no trade.
    LONG : NIFTY >= day_high*0.999 and meter >= 85 and NIFTY > day_open + 50
    SHORT: NIFTY <= day_low *1.001 and meter <= 15 and NIFTY < day_open
  EXIT: LONG stop = max(entry-70, day_open), hit when a 1-min low <= stop;
        SHORT stop = min(entry+70, day_open), hit when a 1-min high >= stop.
        No target, no re-entry. Otherwise exit at the 15:30 close. Exit recorded at the
        stop price. Gross index points only.

Notifications (information only, same arithmetic, every 5 minutes 10:00 .. 15:15; the ones
after 14:30 can never be an entry):
  STRONG: NIFTY >= day_high*0.999 and meter >= 85
  WEAK  : NIFTY <= day_low *1.001 and meter <= 15
"""
from __future__ import annotations

from dataclasses import dataclass, field

INDEX = "NIFTY"
WEIGHTS_PCT = {                      # percent; normalised by their sum below
    "HDFCBANK": 20.23, "ICICIBANK": 17.99, "RELIANCE": 14.36, "BHARTIARTL": 9.80,
    "SBIN": 7.43, "LT": 7.32, "AXISBANK": 6.56, "INFY": 6.42, "M&M": 5.03,
    "BAJFINANCE": 4.86,
}
STOCKS = list(WEIGHTS_PCT)
SYMBOLS = [INDEX] + STOCKS

OPEN_MIN = 9 * 60 + 15               # 09:15 candle
FIRST_CHECK = 10 * 60                # 10:00
LAST_ENTRY_CHECK = 14 * 60 + 30      # last 15-minute entry check, 14:30 inclusive
LAST_ALERT_CHECK = 15 * 60 + 15      # last 5-minute alert check, 15:15 inclusive
ALERT_STEP = 5                       # notification cadence (minutes)
ENTRY_STEP = 15                      # entry cadence (minutes)
LAST_BAR = 15 * 60 + 29              # the 15:29 candle closes at 15:30
CLOSE_MIN = 15 * 60 + 30

ALERT_CHECKS = list(range(FIRST_CHECK, LAST_ALERT_CHECK + 1, ALERT_STEP))
ENTRY_CHECKS = list(range(FIRST_CHECK, LAST_ENTRY_CHECK + 1, ENTRY_STEP))

NEAR_HIGH = 0.999
NEAR_LOW = 1.001
STRONG_METER = 85.0
WEAK_METER = 15.0
LONG_OPEN_MARGIN = 50.0
STOP_POINTS = 70.0


@dataclass(frozen=True)
class Bar:
    o: float
    h: float
    l: float
    c: float


@dataclass
class StockRow:
    symbol: str
    weight: float            # fraction
    pct_since_open: float    # % change of the latest close vs the 09:15 close
    pts_5m: float            # contribution to the meter over the last 5 minutes (meter %-points)
    pts_15m: float | None = None   # same, over the last 15 minutes (shown in the 15-minute status)


@dataclass
class Check:
    minute: int              # check time T (minutes since midnight)
    fault: list = field(default_factory=list)       # short human-readable reasons
    gaps: list = field(default_factory=list)        # raw [(symbol, minute)] of the missing candles
    price: float | None = None
    day_open: float | None = None
    day_high: float | None = None
    day_low: float | None = None
    B: float | None = None
    top: float | None = None
    bottom: float | None = None
    meter: float | None = None
    label: str | None = None             # "STRONG" | "WEAK" | None
    filter_ok: bool | None = None
    stocks: list = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.fault


@dataclass
class Alert:
    check: Check
    paper_entry: bool
    note: str                # why it is (or is not) the paper entry


@dataclass
class Signal:
    side: str                # "LONG" | "SHORT"
    minute: int
    entry: float
    day_open: float
    stop: float
    meter: float


@dataclass
class Exit:
    minute: int              # candle minute of the stop hit, or CLOSE_MIN
    price: float
    reason: str              # "stop" | "close"


@dataclass
class DayResult:
    checks: list
    alerts: list
    status: str              # WATCHING | NO_SIGNAL | FILTERED | OPEN | CLOSED
    signal: Signal | None = None
    filtered_at: int | None = None
    exit: Exit | None = None
    points: float | None = None
    monitor_gaps: list = field(default_factory=list)


# ── small pure helpers ────────────────────────────────────────────────────────

def hhmm(minute: int) -> str:
    return f"{minute // 60:02d}:{minute % 60:02d}"


def weights() -> dict:
    """Weights as fractions summing to 1.0."""
    total = sum(WEIGHTS_PCT.values())
    return {s: v / total for s, v in WEIGHTS_PCT.items()}


def meter_value(B: float, top: float, bottom: float) -> float | None:
    """(B - Bottom) / (Top - Bottom) * 100; None while the range is still zero."""
    if top is None or bottom is None or top <= bottom:
        return None
    return (B - bottom) / (top - bottom) * 100.0


def classify(price: float, day_high: float, day_low: float, meter: float | None) -> str | None:
    """STRONG / WEAK / None -- the price+meter part of the entry rule, no open filter."""
    if meter is None:
        return None
    if price >= day_high * NEAR_HIGH and meter >= STRONG_METER:
        return "STRONG"
    if price <= day_low * NEAR_LOW and meter <= WEAK_METER:
        return "WEAK"
    return None


def side_of(label: str) -> str:
    return "LONG" if label == "STRONG" else "SHORT"


def open_filter_ok(label: str, price: float, day_open: float) -> bool:
    """STRONG (long): NIFTY > open + 50.  WEAK (short): NIFTY < open."""
    if label == "STRONG":
        return price > day_open + LONG_OPEN_MARGIN
    return price < day_open


def stop_price(side: str, entry: float, day_open: float) -> float:
    if side == "LONG":
        return max(entry - STOP_POINTS, day_open)
    return min(entry + STOP_POINTS, day_open)


def stock_meter_points(weight: float, close_now: float, close_prev: float, base: float,
                       top: float, bottom: float) -> float | None:
    """One stock's contribution to the meter over a window, in meter %-points.

    The basket is 1.0 at 09:15 (each stock normalised by its own 09:15 close), so the
    stock moves the basket by weight * (close_now - close_prev) / base. Dividing by the
    basket range (Top - Bottom) and scaling by 100 gives meter points; the ten values add
    up to the meter's own change over the window (while Top and Bottom are unchanged).

    Your note wrote this as weight * (stock % change) / ((Top - Bottom) * 100); taken
    literally that is the share of the range (0-1), i.e. 100x smaller than the meter's
    own %-scale, so it is multiplied back by 100 here.
    """
    if top is None or bottom is None or top <= bottom or not base:
        return None
    return weight * (close_now - close_prev) / base / (top - bottom) * 100.0


def points(side: str, entry: float, exit_price: float) -> float:
    return round((exit_price - entry) if side == "LONG" else (entry - exit_price), 2)


def _summarise_gaps(gaps: list) -> list:
    """Short human-readable fault list: 'HDFCBANK 10:03', capped."""
    out = [f"{s} {hhmm(m)}" for s, m in gaps[:6]]
    if len(gaps) > 6:
        out.append(f"... +{len(gaps) - 6} more")
    return out


# ── the day ───────────────────────────────────────────────────────────────────

def evaluate_day(bars: dict, now_min: int, skip=frozenset()) -> DayResult:
    """Run the whole day so far from the candles (so a restart rebuilds identically).

    now_min : current minute-of-day; only checks T <= now_min are evaluated (the T-1
              candle is complete by then) and only candles before now_min are used.
    skip    : check minutes that were declared a data fault live; they stay skipped even
              if the missing candles show up later.
    """
    w = weights()
    nifty = bars.get(INDEX, {})
    bases = {s: bars.get(s, {}).get(OPEN_MIN) for s in STOCKS}
    day_open = nifty[OPEN_MIN].o if OPEN_MIN in nifty else None

    last_T = min(LAST_ALERT_CHECK, now_min)
    top = bottom = hi = lo = None
    gaps: list = []
    B_at: dict = {}
    checks: list = []
    alerts: list = []
    signal: Signal | None = None
    filtered_at: int | None = None

    for m in range(OPEN_MIN, last_T):                       # last candle used: last_T - 1
        nb = nifty.get(m)
        if nb is None:
            gaps.append((INDEX, m))
        else:
            hi = nb.h if hi is None else max(hi, nb.h)
            lo = nb.l if lo is None else min(lo, nb.l)
        b = bh = bl = 0.0
        stocks_full = True
        for s in STOCKS:
            bar, base = bars.get(s, {}).get(m), bases[s]
            if bar is None or base is None:
                gaps.append((s, m))
                stocks_full = False
                continue
            k = w[s] / base.c
            b += k * bar.c
            bh += k * bar.h
            bl += k * bar.l
        if stocks_full:
            top = bh if top is None else max(top, bh)
            bottom = bl if bottom is None else min(bottom, bl)
            B_at[m] = b

        T = m + 1
        if T < FIRST_CHECK or T % ALERT_STEP:
            continue
        # ---- a 5-minute check at T --------------------------------------------------
        if T in skip:
            checks.append(Check(T, fault=["skipped: data fault recorded live"]))
            continue
        if gaps or day_open is None:
            checks.append(Check(T, fault=_summarise_gaps(gaps) or ["no NIFTY 09:15 candle"], gaps=list(gaps)))
            continue
        price = nifty[T - 1].c
        B = B_at[T - 1]
        meter = meter_value(B, top, bottom)
        label = classify(price, hi, lo, meter)
        chk = Check(T, price=price, day_open=day_open, day_high=hi, day_low=lo, B=B,
                    top=top, bottom=bottom, meter=meter, label=label)
        checks.append(chk)
        for s in STOCKS:                                    # stock table for every healthy check
            base, now_c = bases[s].c, bars[s][T - 1].c
            prev5, prev15 = bars[s][T - 6].c, bars[s][T - 16].c    # no gaps in 09:15..T-1, so present
            chk.stocks.append(StockRow(
                s, w[s], (now_c / base - 1.0) * 100.0,
                stock_meter_points(w[s], now_c, prev5, base, top, bottom),
                stock_meter_points(w[s], now_c, prev15, base, top, bottom)))
        if label is None:
            continue
        chk.filter_ok = open_filter_ok(label, price, day_open)

        # ---- paper-entry decision: first qualifying 15-minute check only ----------------
        decided_before = signal is not None or filtered_at is not None
        if decided_before:
            what = (f"{signal.side} taken at {hhmm(signal.minute)}" if signal
                    else f"no trade today, open filter failed at {hhmm(filtered_at)}")
            alerts.append(Alert(chk, False, f"information only: {what}"))
        elif T > LAST_ENTRY_CHECK:
            alerts.append(Alert(chk, False, f"information only: after the {hhmm(LAST_ENTRY_CHECK)} last entry check"))
        elif T % ENTRY_STEP:
            alerts.append(Alert(chk, False, "information only: not a 15-minute entry check"))
        elif chk.filter_ok:
            side = side_of(label)
            signal = Signal(side, T, price, day_open, stop_price(side, price, day_open), meter)
            alerts.append(Alert(chk, True, f"PAPER ENTRY: {side} at {price:.2f}, stop {signal.stop:.2f}"))
        else:
            filtered_at = T
            alerts.append(Alert(chk, False, "information only: open filter failed, no trade today"))

    # ---- exit ----------------------------------------------------------------------------
    exit_: Exit | None = None
    pts = None
    monitor_gaps: list = []
    if signal is not None:
        last_seen = min(LAST_BAR, now_min - 1)
        for m in range(signal.minute, last_seen + 1):
            bar = nifty.get(m)
            if bar is None:
                monitor_gaps.append(m)
                continue
            if (signal.side == "LONG" and bar.l <= signal.stop) or \
               (signal.side == "SHORT" and bar.h >= signal.stop):
                exit_ = Exit(m, signal.stop, "stop")
                break
        if exit_ is None and now_min >= CLOSE_MIN and LAST_BAR in nifty:
            exit_ = Exit(CLOSE_MIN, nifty[LAST_BAR].c, "close")
        if exit_ is not None:
            pts = points(signal.side, signal.entry, exit_.price)

    if signal is not None:
        status = "CLOSED" if exit_ else "OPEN"
    elif filtered_at is not None:
        status = "FILTERED"
    else:
        status = "NO_SIGNAL" if now_min >= LAST_ENTRY_CHECK else "WATCHING"
    return DayResult(checks, alerts, status, signal, filtered_at, exit_, pts, monitor_gaps)
