"""Tests for nifty_meter/strategy.py (pure logic). Run:  python3.11 research/nifty_meter/test_strategy.py

Covers: the meter formula, stop prices, the STRONG/WEAK classification (and the open
filter), and the per-stock meter-points calculation. The 2026-12-23 reference trade is
checked against real candles with  run.py --replay 2026-12-23  (needs the Dhan API).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import strategy as st  # noqa: E402

FAILS = []


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}" + (f"   [{detail}]" if detail and not ok else ""))
    if not ok:
        FAILS.append(name)


def near(a, b, tol=1e-9):
    return a is not None and abs(a - b) <= tol


# ── 1. meter formula ─────────────────────────────────────────────────────────
print("\n1. meter")
m = st.meter_value(0.99840, 1.00589, 0.99760)
check("B=0.99840 Top=1.00589 Bottom=0.99760 -> 9.7", round(m, 1) == 9.7, m)
check("B at Top -> 100", near(st.meter_value(1.00589, 1.00589, 0.99760), 100.0))
check("B at Bottom -> 0", near(st.meter_value(0.99760, 1.00589, 0.99760), 0.0))
check("zero range -> None (no meter yet)", st.meter_value(1.0, 1.0, 1.0) is None)
check("weights sum to 1 and are normalised", near(sum(st.weights().values()), 1.0)
      and near(st.weights()["HDFCBANK"], 20.23 / sum(st.WEIGHTS_PCT.values())))

# ── 2. stops ─────────────────────────────────────────────────────────────────
print("\n2. stop price")
check("long entry 25460 open 25400 -> 25400", st.stop_price("LONG", 25460, 25400) == 25400)
check("long entry 25500 open 25400 -> entry-70 = 25430", st.stop_price("LONG", 25500, 25400) == 25430)
check("short entry 25325.85 open 25400 -> entry+70 = 25395.85",
      near(st.stop_price("SHORT", 25325.85, 25400), 25395.85))
check("short entry 25325.85 open 25350 -> open 25350", st.stop_price("SHORT", 25325.85, 25350) == 25350)
check("points: short stopped at +70 = -70", st.points("SHORT", 25325.85, 25395.85) == -70.0)
check("points: long +30", st.points("LONG", 25460, 25490) == 30.0)

# ── 3. STRONG / WEAK classification ──────────────────────────────────────────
print("\n3. classification (price, day_high, day_low, meter)")
H, L = 25500.0, 25300.0
near_hi, near_lo = H * st.NEAR_HIGH, L * st.NEAR_LOW        # 25474.5, 25325.3
c = st.classify
check("at the high, meter 90 -> STRONG", c(H, H, L, 90) == "STRONG")
check("exactly meter 85 -> STRONG (>=)", c(H, H, L, 85.0) == "STRONG")
check("meter 84.9 -> none", c(H, H, L, 84.9) is None)
check("just inside 0.999*high -> STRONG", c(near_hi + 0.01, H, L, 90) == "STRONG")
check("just outside 0.999*high -> none", c(near_hi - 0.01, H, L, 90) is None)
check("at the low, meter 10 -> WEAK", c(L, H, L, 10) == "WEAK")
check("exactly meter 15 -> WEAK (<=)", c(L, H, L, 15.0) == "WEAK")
check("meter 15.1 -> none", c(L, H, L, 15.1) is None)
check("just inside 1.001*low -> WEAK", c(near_lo - 0.01, H, L, 10) == "WEAK")
check("just outside 1.001*low -> none", c(near_lo + 0.01, H, L, 10) is None)
check("mid-range, meter 50 -> none", c(25400, H, L, 50) is None)
check("near high but meter low -> none", c(H, H, L, 40) is None)
check("near low but meter high -> none", c(L, H, L, 60) is None)
check("no meter yet -> none", c(H, H, L, None) is None)
check("STRONG is a long, WEAK is a short", st.side_of("STRONG") == "LONG" and st.side_of("WEAK") == "SHORT")
check("STRONG open filter: > open+50 (strict)", st.open_filter_ok("STRONG", 25451, 25400)
      and not st.open_filter_ok("STRONG", 25450, 25400) and not st.open_filter_ok("STRONG", 25420, 25400))
check("WEAK open filter: < open (strict)", st.open_filter_ok("WEAK", 25399, 25400)
      and not st.open_filter_ok("WEAK", 25400, 25400) and not st.open_filter_ok("WEAK", 25410, 25400))
check("alert grid is every 5 min 10:00..15:15 (64), entry grid every 15 10:00..14:30 (19)",
      len(st.ALERT_CHECKS) == 64 and st.ALERT_CHECKS[0] == 600 and st.ALERT_CHECKS[-1] == 915
      and st.ENTRY_CHECKS[-1] == 870
      and len(st.ENTRY_CHECKS) == 19 and set(st.ENTRY_CHECKS) <= set(st.ALERT_CHECKS))

# ── 4. meter points per stock ────────────────────────────────────────────────
print("\n4. meter points (per stock, last 5 minutes)")
w = st.weights()
top, bottom = 1.00589, 0.99760                          # range 0.00829
# HDFCBANK: base 1000, 5 minutes ago 1000, now 1001 (+0.1% of base)
p = st.stock_meter_points(w["HDFCBANK"], 1001.0, 1000.0, 1000.0, top, bottom)
expect = w["HDFCBANK"] * 0.001 / (top - bottom) * 100
check("+0.1% on HDFCBANK -> w*0.001/range*100", near(p, expect, 1e-9), p)
check("... which is about +2.4 meter points", 2.3 < p < 2.5, p)
check("no move -> 0", st.stock_meter_points(w["SBIN"], 800.0, 800.0, 790.0, top, bottom) == 0.0)
check("a fall is negative", st.stock_meter_points(w["INFY"], 1500.0, 1510.0, 1505.0, top, bottom) < 0)
check("no range yet -> None", st.stock_meter_points(0.2, 101.0, 100.0, 100.0, 1.0, 1.0) is None)
check("heavier weight, same move -> proportionally more points",
      near(st.stock_meter_points(0.2, 101, 100, 100, top, bottom),
           2 * st.stock_meter_points(0.1, 101, 100, 100, top, bottom)))

# the ten contributions add up to the meter's own change over the window
base = {s: 100.0 + 37.0 * i for i, s in enumerate(st.STOCKS)}
then = {s: base[s] * (1 + 0.004 * ((i % 3) - 1)) for i, s in enumerate(st.STOCKS)}
now_ = {s: then[s] * (1 + 0.0015 * (1 if i % 2 else -0.6)) for i, s in enumerate(st.STOCKS)}
B_then = sum(w[s] * then[s] / base[s] for s in st.STOCKS)
B_now = sum(w[s] * now_[s] / base[s] for s in st.STOCKS)
total = sum(st.stock_meter_points(w[s], now_[s], then[s], base[s], top, bottom) for s in st.STOCKS)
d_meter = st.meter_value(B_now, top, bottom) - st.meter_value(B_then, top, bottom)
check("sum of the 10 stocks' points == meter change over the window", near(total, d_meter, 1e-9),
      f"{total} vs {d_meter}")

# ── 5. alert window 10:00-15:15, entries only on 15-minute checks 10:00-14:30 ────────
print("\n5. alert window and entry timing (synthetic day)")


def synth_day(rise_from, step_pts):
    """Flat (no meter yet) until minute rise_from, then NIFTY +step_pts per minute and every
    stock +0.02% per minute, so from then on the basket sits at its Top (meter 100)."""
    bars = {sym: {} for sym in st.SYMBOLS}
    for mn in range(st.OPEN_MIN, st.LAST_BAR + 1):
        k = max(0, mn - rise_from)
        px = 25000.0 + step_pts * k
        bars[st.INDEX][mn] = st.Bar(px, px, px, px)
        for sym in st.STOCKS:
            p = 1000.0 * (1 + 0.0002 * k)
            bars[sym][mn] = st.Bar(p, p, p, p)
    return bars


# (a) the move only starts after 14:30 -> alerts yes, entry never
res = st.evaluate_day(synth_day(14 * 60 + 31, 6.0), st.CLOSE_MIN)
mins = [a.check.minute for a in res.alerts]
check("late move: alerts run 14:35 .. 15:15 every 5 min", mins == list(range(875, 916, 5)), mins)
check("late move: every alert after 14:30 says 'information only'",
      all(a.note.startswith("information only") for a in res.alerts), [a.note for a in res.alerts][:2])
a1445 = next(a for a in res.alerts if a.check.minute == 885)
check("14:45 is STRONG with the open filter passing, yet no paper entry",
      a1445.check.label == "STRONG" and a1445.check.filter_ok is True and not a1445.paper_entry
      and "last entry check" in a1445.note, a1445.note)
check("late move: no trade, status NO_SIGNAL", res.signal is None and res.status == "NO_SIGNAL", res.status)
check("no 5-minute check beyond 15:15", max(c.minute for c in res.checks) == 915)

# (b) the move starts at 13:45 -> only a 15-minute check can take the entry
res = st.evaluate_day(synth_day(13 * 60 + 45, 20.0), st.CLOSE_MIN)
by = {a.check.minute: a for a in res.alerts}
check("13:50 and 13:55 are STRONG + filter pass but 5-minute only -> information only",
      all(by[t].check.label == "STRONG" and by[t].check.filter_ok and not by[t].paper_entry
          and "not a 15-minute entry check" in by[t].note for t in (830, 835)), [by[830].note, by[835].note])
check("14:00 (15-minute check) is the paper entry",
      by[840].paper_entry and res.signal and res.signal.minute == 840 and res.signal.side == "LONG", res.signal)
check("entry at the 13:59 close 25280, stop = max(entry-70, open) = 25210",
      res.signal.entry == 25280.0 and res.signal.stop == 25210.0, res.signal)
check("alerts after the entry are information only and run to 15:15",
      all(not by[t].paper_entry and by[t].note.startswith("information only") for t in by if t > 840)
      and max(by) == 915)
check("no stop hit -> exits at the 15:30 close (the 15:29 candle close)",
      res.exit and res.exit.reason == "close" and res.exit.price == 25000.0 + 20 * (929 - 825)
      and res.status == "CLOSED", res.exit)
check("while the position is open (now 15:20) the day is OPEN",
      st.evaluate_day(synth_day(13 * 60 + 45, 20.0), 15 * 60 + 20).status == "OPEN")

print(f"\n{'ALL PASSED' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
