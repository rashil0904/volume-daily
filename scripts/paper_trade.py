#!/usr/bin/env python3.11
"""
Paper trading for the volume-daily BTST signals: no orders are ever placed.

Live trading stopped 2026-12-10. The 15:10 signal pipeline still writes
results/trades/trade_list_<date>.csv every day; this script paper-trades that
list with the same rules the live bot used, from Dhan 1-minute candles
(read-only Data API):

  Entry  (signal day)   : every symbol in the trade list, at the close of the
                          15:20 one-minute candle (the price at 15:21:00, when
                          the live MARKET safety-net entry fired), for the
                          `shares` the pipeline sized.
  Exit   (next trading day), per return bucket (RETURN_BUCKETS in
          dhan/run_trades.py):
     1. 17% target (fill x 1.17, resting from 09:15): if any candle's high
        reaches it before the stage decides, exit at the target (or at the
        open, if the day opens above it).
     2. Exit check at 09:16 / 09:18 / 09:44 (5-10 / 10-15 / 15-20): price
        above the fill -> exit there.
     3. Otherwise hold (target still live) until the forced exit at
        10:18 / 11:59 / 11:41 and exit there, whatever the price.
  Not modelled: the mirrored intraday shorts, charges/slippage, the 0.5%
  upper-circuit cap on the target, the half-exit on missing data.

Ledger: results/paper/paper_trades.csv (one row per paper position). The run
is idempotent: it enters every trade list from PAPER_START on that is not in
the ledger yet, and settles every open row whose exit day has data up to its
forced-exit time. A holiday simply means no candles, so the row waits.

Cron (Mon-Fri 16:05, before the 16:15 data push that commits results/):
    python3.11 /root/volume-daily/scripts/paper_trade.py >> /root/paper_trade.log 2>&1

    --no-telegram   skip the Telegram summary
"""
from __future__ import annotations

import argparse
import csv
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "pipeline"))

import data_loader                      # noqa: E402  (loads pipeline/.env)
import notify                           # noqa: E402
from dhan.auth import get_session       # noqa: E402
from dhan.trade import security_id      # noqa: E402

IST         = ZoneInfo("Asia/Kolkata")
PAPER_START = date(2026, 12, 10)        # first signal day not traded live
TRADES_DIR  = ROOT / "results" / "trades"
LEDGER      = ROOT / "results" / "paper" / "paper_trades.csv"
TARGET_MULT = 1.17
ENTRY_HHMM  = (15, 20)                  # candle whose close = price at 15:21:00

# (exit-check fire, forced-exit fire) per bucket -- same instants as the live
# RETURN_BUCKETS schedule. Price "at" HH:MM:00 = close of the HH:MM-1 candle.
SCHEDULE = {
    "5-10":  ((9, 16), (10, 18)),
    "10-15": ((9, 18), (11, 59)),
    "15-20": ((9, 44), (11, 41)),
}

FIELDS = ["entry_date", "symbol", "return_pct", "bucket", "shares", "ref_price",
          "entry_price", "target_price", "status", "exit_date", "exit_time",
          "exit_price", "exit_reason", "pnl", "return_on_trade_pct", "note"]


def bucket_for(return_pct: float) -> str:
    if return_pct <= 10.0:
        return "5-10"
    if return_pct <= 15.0:
        return "10-15"
    return "15-20"


def minute(hh: int, mm: int, delta: int = 0) -> tuple[int, int]:
    t = hh * 60 + mm + delta
    return divmod(t, 60)


# ── data ──────────────────────────────────────────────────────────────────────

_session = None


def candles_1min(symbol: str, frm: date, to: date) -> dict[date, list[dict]]:
    """1-minute candles per trading day in [frm, to], each a dict with
    hm=(hh, mm), open, high, low, close. Empty dict if Dhan has none."""
    global _session
    if _session is None:
        _session, _ = get_session()
    rows = data_loader._fetch_dhan_chunk(_session, str(security_id(symbol)), frm, to, 1)
    days: dict[date, list[dict]] = {}
    for ts, o, h, l, c, *_ in rows:
        dt = datetime.fromisoformat(ts).astimezone(IST)
        days.setdefault(dt.date(), []).append(
            {"hm": (dt.hour, dt.minute), "open": float(o), "high": float(h),
             "low": float(l), "close": float(c)})
    for d in days.values():
        d.sort(key=lambda r: r["hm"])
    return days


def price_at(day: list[dict], hh: int, mm: int) -> float | None:
    """Last traded price at HH:MM:00 = close of the latest candle before it."""
    before = [r for r in day if r["hm"] < (hh, mm)]
    return before[-1]["close"] if before else None


# ── ledger ────────────────────────────────────────────────────────────────────

def load_ledger() -> list[dict]:
    if not LEDGER.exists():
        return []
    with LEDGER.open(newline="") as f:
        return list(csv.DictReader(f))


def save_ledger(rows: list[dict]) -> None:
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    tmp = LEDGER.with_suffix(".tmp")
    with tmp.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    tmp.replace(LEDGER)


# ── entry ─────────────────────────────────────────────────────────────────────

def enter_day(d: date, now: datetime) -> list[dict]:
    path = TRADES_DIR / f"trade_list_{d}.csv"
    with path.open(newline="") as f:
        signals = list(csv.DictReader(f))
    new = []
    for s in signals:
        sym, ret = s["symbol"].strip().upper(), float(s["return_pct"])
        row = {k: "" for k in FIELDS}
        row.update(entry_date=str(d), symbol=sym, return_pct=f"{ret:.2f}",
                   bucket=bucket_for(ret), shares=s["shares"], ref_price=s["ref_price"])
        try:
            day = candles_1min(sym, d, d).get(d, [])
        except Exception as exc:
            row.update(status="error", note=f"candle fetch failed: {exc}")
            new.append(row)
            continue
        px = price_at(day, *minute(*ENTRY_HHMM, +1))
        if px is None:
            row.update(status="no_entry", note="no 1-min candles up to 15:21")
        else:
            row.update(status="open", entry_price=f"{px:.2f}",
                       target_price=f"{px * TARGET_MULT:.2f}")
        new.append(row)
    return new


# ── exit ──────────────────────────────────────────────────────────────────────

def settle(row: dict, now: datetime) -> bool:
    """Simulates the next-day exit; returns True if the row was closed."""
    entry_d  = date.fromisoformat(row["entry_date"])
    fill     = float(row["entry_price"])
    target   = float(row["target_price"])
    shares   = int(row["shares"])
    check_t, forced_t = SCHEDULE[row["bucket"]]

    days = candles_1min(row["symbol"], entry_d + timedelta(days=1), now.date())
    later = sorted(d for d in days if d > entry_d)
    if not later:
        return False                    # next trading day not reached yet
    exit_d, day = later[0], days[later[0]]
    if exit_d == now.date() and (now.hour, now.minute) < minute(*forced_t, +1):
        return False                    # forced-exit instant not passed yet

    def target_hit_until(hh: int, mm: int):
        for r in day:
            if r["hm"] >= (hh, mm):
                return None
            if r["high"] >= target:
                px = r["open"] if r["open"] >= target else target
                return r["hm"], px
        return None

    hit = target_hit_until(*forced_t)
    check_px = price_at(day, *check_t)
    if hit and hit[0] < check_t:
        hm, px, reason = hit[0], hit[1], "target_17pct"
    elif check_px is not None and check_px > fill:
        hm, px, reason = check_t, check_px, f"exit_check_{check_t[0]}:{check_t[1]:02d}"
    elif hit:
        hm, px, reason = hit[0], hit[1], "target_17pct"
    else:
        px = price_at(day, *forced_t)
        if px is None:
            row.update(note=f"no candles before forced exit on {exit_d}")
            return False
        hm, reason = forced_t, f"forced_exit_{forced_t[0]}:{forced_t[1]:02d}"

    pnl = (px - fill) * shares
    row.update(status="closed", exit_date=str(exit_d), exit_time=f"{hm[0]:02d}:{hm[1]:02d}",
               exit_price=f"{px:.2f}", exit_reason=reason, pnl=f"{pnl:.2f}",
               return_on_trade_pct=f"{(px - fill) / fill * 100:.2f}")
    return True


# ── report ────────────────────────────────────────────────────────────────────

def summary(entered: list[dict], closed: list[dict], ledger: list[dict]) -> str:
    lines = ["<b>[PAPER] volume-daily BTST</b> (no real orders)"]
    if closed:
        tot = sum(float(r["pnl"]) for r in closed)
        lines.append(f"\n<b>Exits</b> ({len(closed)}), total ₹{tot:+,.0f}")
        for r in closed:
            lines.append(f"{r['symbol']} [{r['bucket']}] {r['entry_price']}→{r['exit_price']} "
                         f"{r['exit_reason']} {float(r['return_on_trade_pct']):+.2f}% "
                         f"₹{float(r['pnl']):+,.0f}")
    if entered:
        lines.append(f"\n<b>New paper entries</b> ({len(entered)}), 15:21 price")
        for r in entered:
            px = r["entry_price"] or r["status"]
            lines.append(f"{r['symbol']} [{r['bucket']}] {r['shares']} @ {px}  "
                         f"(signal {r['return_pct']}%)")
    done = [r for r in ledger if r["status"] == "closed"]
    if done:
        tot = sum(float(r["pnl"]) for r in done)
        wins = sum(float(r["pnl"]) > 0 for r in done)
        lines.append(f"\nSince {PAPER_START}: {len(done)} closed, {wins} winners, ₹{tot:+,.0f} gross")
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-telegram", action="store_true")
    args = ap.parse_args()

    now = datetime.now(IST)
    ledger = load_ledger()
    known = {r["entry_date"] for r in ledger}

    entered = []
    for path in sorted(TRADES_DIR.glob("trade_list_*.csv")):
        d = date.fromisoformat(path.stem.removeprefix("trade_list_"))
        if d < PAPER_START or str(d) in known:
            continue
        if d == now.date() and (now.hour, now.minute) < (15, 21):
            continue                    # entry price not known yet
        rows = enter_day(d, now)
        print(f"[paper] {d}: entered {sum(r['status'] == 'open' for r in rows)}/{len(rows)}")
        entered += rows
        ledger += rows

    closed = []
    for row in ledger:
        if row["status"] != "open":
            continue
        try:
            if settle(row, now):
                closed.append(row)
                print(f"[paper] closed {row['symbol']} ({row['entry_date']}): "
                      f"{row['exit_reason']} {row['exit_price']}  pnl {row['pnl']}")
        except Exception as exc:
            print(f"[paper] !! settle failed for {row['symbol']}: {exc}", file=sys.stderr)

    save_ledger(ledger)
    if not entered and not closed:
        print("[paper] nothing new")
        return 0
    msg = summary(entered, closed, ledger)
    print(msg)
    if not args.no_telegram:
        notify._send(msg, topic="entries_exits")
    return 0


if __name__ == "__main__":
    sys.exit(main())
