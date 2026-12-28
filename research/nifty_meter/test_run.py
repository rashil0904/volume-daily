"""Tests for the runner fixes in nifty_meter/run.py. Run:  python3.11 research/nifty_meter/test_run.py

  Fix 1  late candles: a check with a missing candle refetches for up to 60 s before it
         is declared a data fault; a candle already declared missing is not waited for again.
  Fix 2  no data at all (holiday / silent outage): one alert to the errors topic, retry at
         every check until 15:15 (no 60 s waits), a NO_DATA row at the end -- not a quiet exit.

No network, no Telegram, no Dhan token: the real live loop runs on a fake clock against
synthetic candles, with every file written to a temp folder.
"""
import sys
import tempfile
import types
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run   # noqa: E402
import strategy as st   # noqa: E402

FAILS = []


def check(name, ok, detail=""):
    print(f"  {'ok  ' if ok else 'FAIL'} {name}" + (f"   [{detail}]" if detail and not ok else ""))
    if not ok:
        FAILS.append(name)


def flat_day() -> dict:
    """Every symbol flat all day: complete candles, no meter, so no signal can ever fire."""
    bars = {s: {} for s in st.SYMBOLS}
    for m in range(st.OPEN_MIN, st.LAST_BAR + 1):
        bars[st.INDEX][m] = st.Bar(25000.0, 25000.0, 25000.0, 25000.0)
        for s in st.STOCKS:
            bars[s][m] = st.Bar(1000.0, 1000.0, 1000.0, 1000.0)
    return bars


# ── 1. settle_check: late candles ────────────────────────────────────────────
print("\n1. late candles -> refetch up to 60 s before declaring a fault")

T = 10 * 60 + 30                 # the 10:30 check needs the 10:29 candle of every symbol
LATE = ("SBIN", T - 1)


class Rig:
    """step() = one fetch + evaluate on a virtual clock (a fetch takes 3 s)."""
    def __init__(self, arrive_at_call=None):
        self.t, self.calls, self.sleeps = 0.0, 0, []
        self.arrive = arrive_at_call
        self.bars = flat_day()
        self.hidden = self.bars["SBIN"].pop(T - 1)

    def step(self):
        self.calls += 1
        self.t += 3.0
        if self.arrive is not None and self.calls >= self.arrive:
            self.bars["SBIN"][T - 1] = self.hidden
        return st.evaluate_day(self.bars, T), {}

    def clock(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s

    def settle(self, known=frozenset(), **kw):
        return run.settle_check(T, set(known), self.step, clock=self.clock, sleep=self.sleep, **kw)


rig = Rig(arrive_at_call=3)
res, chk, _ = rig.settle()
check("candle arrives on the 3rd fetch -> check is fine, no fault", chk.ok and chk.label is None and not chk.gaps)
check("... after exactly two 10 s pauses", rig.sleeps == [10, 10] and rig.calls == 3, (rig.sleeps, rig.calls))

rig = Rig()
res, chk, _ = rig.settle()
check("candle never arrives -> declared a fault, with the missing candle named",
      not chk.ok and chk.gaps == [LATE], chk.gaps)
check("... having waited no more than 60 s in total", 0 < sum(rig.sleeps) <= 60 and rig.t <= 60 + 3 + 1e-9,
      (sum(rig.sleeps), rig.t))
check("... and refetched several times meanwhile", rig.calls >= 5, rig.calls)

rig = Rig()
res, chk, _ = rig.settle(known={LATE})
check("a candle already declared missing earlier is not waited for again",
      not chk.ok and rig.sleeps == [] and rig.calls == 1, (rig.sleeps, rig.calls))

rig = Rig()
res, chk, _ = rig.settle(window_s=0)
check("window 0 (no-data day) -> a single fetch", not chk.ok and rig.calls == 1 and rig.sleeps == [])

rig = Rig(arrive_at_call=1)
res, chk, _ = rig.settle()
check("candle already there -> one fetch, no wait", chk.ok and rig.calls == 1 and rig.sleeps == [])

rig = Rig()
rig.bars["LT"].pop(T - 3)                       # an older candle also missing
res, chk, _ = rig.settle(known={LATE})
check("a different, new gap still gets its own window",
      sorted(chk.gaps) == sorted([LATE, ("LT", T - 3)]) and rig.sleeps != [], (chk.gaps, rig.sleeps))

# ── 2. no data at all ────────────────────────────────────────────────────────
print("\n2. no_data_at_all")
check("every symbol empty, no fetch error -> True", run.no_data_at_all({s: {} for s in st.SYMBOLS}, {}))
check("empty but a fetch errored -> False (an ordinary fault)",
      not run.no_data_at_all({s: {} for s in st.SYMBOLS}, {"NIFTY": "HTTP 500"}))
check("any symbol has candles -> False", not run.no_data_at_all({**{s: {} for s in st.SYMBOLS}, "SBIN": {555: st.Bar(1, 1, 1, 1)}}, {}))


# ── 3. the real live loop on a fake clock ───────────────────────────────────
DAY = date(2026, 12, 23)        # a Wednesday
IST = run.IST


def drive(full: dict, *, hidden_until: dict | None = None, never: set | None = None):
    """Run run.run_live() for DAY from 09:55 with fake time, data and Telegram.
    hidden_until {(symbol, minute): datetime} -> candle visible only from that time;
    never {(symbol, minute)} -> candle never visible. Returns a dict of what happened."""
    hidden_until, never = hidden_until or {}, never or set()
    tmp = Path(tempfile.mkdtemp())
    orig = {k: getattr(run, k) for k in
            ("STATE_DIR", "OUT_DIR", "TRADES_CSV", "get_session", "resolve_nifty", "fetch_bars", "now_ist", "Sender", "time")}
    clock = [datetime(2026, 12, 23, 9, 55, tzinfo=IST)]
    sent, fetches = [], []

    def fetch_bars(session, day, symbols, before_min):
        fetches.append((clock[0], tuple(symbols)))
        clock[0] += timedelta(seconds=0.3 * len(symbols))
        out = {}
        for s in symbols:
            out[s] = {m: b for m, b in full[s].items()
                      if m < before_min and (s, m) not in never
                      and not ((s, m) in hidden_until and clock[0] < hidden_until[(s, m)])}
        return out, {}

    class Sender:
        def send(self, topic, text):
            sent.append((clock[0], topic, text.splitlines()[0]))

    def sleep(s):
        clock[0] += timedelta(seconds=s)

    try:
        run.STATE_DIR, run.OUT_DIR, run.TRADES_CSV = tmp / "state", tmp / "out", tmp / "out" / "trades.csv"
        run.get_session = lambda: (None, None)
        run.resolve_nifty = lambda: ("13", "IDX_I", "INDEX")
        run.fetch_bars = fetch_bars
        run.now_ist = lambda: clock[0]
        run.Sender = Sender
        run.time = types.SimpleNamespace(sleep=sleep, monotonic=lambda: clock[0].timestamp())
        rc = run.run_live()
        state = run.load_state(DAY)
        csv_text = run.TRADES_CSV.read_text() if run.TRADES_CSV.exists() else ""
    finally:
        for k, v in orig.items():
            setattr(run, k, v)
    return {"rc": rc, "sent": sent, "fetches": fetches, "end": clock[0], "state": state, "csv": csv_text}


print("\n3a. holiday / no data at all: one alert, keep retrying to 15:15")
r = drive({s: {} for s in st.SYMBOLS})
errs = [m for m in r["sent"] if m[1] == "errors"]
full_fetches = [t for t, syms in r["fetches"] if len(syms) == len(st.SYMBOLS)]
check("exits 0 only at the end of the day, not quietly at the first check", r["rc"] == 0 and r["end"].hour * 60 + r["end"].minute >= 915,
      r["end"])
check("exactly one alert, to the errors topic, saying there were no candles",
      len(errs) == 1 and "no candles for any of the 11 symbols" in errs[0][2], errs)
check("nothing else was sent (no signals, no entries)", len(r["sent"]) == 1, r["sent"])
first = [t for t in full_fetches if t.strftime("%H:%M") in ("10:00", "10:01")]
check("the first check gets its 60 s refetch window (late data), then one fetch per check",
      len(first) >= 2 and len(full_fetches) == 63 + len(first), (len(first), len(full_fetches)))
check("... a fetch at each of the 64 five-minute checks, 10:00 to 15:15",
      len({t.strftime("%H:%M") for t in full_fetches if t.minute % 5 == 0 and t.second == 5}) == 64)
check("... the last at 15:15:05, the first at 10:00:05",
      full_fetches[-1].strftime("%H:%M:%S") == "15:15:05" and full_fetches[0].strftime("%H:%M:%S") == "10:00:05",
      (full_fetches[0], full_fetches[-1]))
check("no refetch windows after the first check once no data is known",
      len(r["fetches"]) == 63 + len(first), len(r["fetches"]))
check("a NO_DATA row is logged for the day", f"{DAY},NO_DATA," in r["csv"], r["csv"])

print("\n3b. a late candle (arrives 30 s after the check) is not a fault")
full = flat_day()
r = drive(full, hidden_until={("SBIN", 629): datetime(2026, 12, 23, 10, 30, 35, tzinfo=IST)})
check("no alert, 10:30 not marked faulted, no declared gaps",
      not [m for m in r["sent"] if m[1] == "errors"] and 630 not in r["state"]["faulted"]
      and r["state"]["declared_gaps"] == [], (r["sent"], r["state"]["faulted"], r["state"]["declared_gaps"]))
check("it refetched the 10:30 check while waiting",
      sum(1 for t, syms in r["fetches"] if len(syms) == 11 and t.strftime("%H:%M") == "10:30") >= 2)

print("\n3c. a candle that never arrives: fault declared once, later checks fault too (current rule)")
r = drive(full, never={("SBIN", 629)})
errs = [m for m in r["sent"] if m[1] == "errors"]
check("one fault alert for the 10:30 entry check", len(errs) == 1 and "10:30" in errs[0][2], errs)
check("10:30 is recorded faulted and the gap is remembered", 630 in r["state"]["faulted"]
      and r["state"]["declared_gaps"] == [["SBIN", 629]], (r["state"]["faulted"], r["state"]["declared_gaps"]))
check("every later 15-minute check also faults (the gap stays inside 09:15..T-1)",
      all(t in r["state"]["faulted"] for t in range(630, 871, 15)), r["state"]["faulted"])
fetch_10_35 = [t for t, syms in r["fetches"] if len(syms) == 11 and t.strftime("%H:%M") == "10:35"]
check("... and the later checks do not wait 60 s again (one fetch at 10:35)", len(fetch_10_35) == 1, len(fetch_10_35))

print("\n4. 15-minute status to live_tracking: every 15 minutes, neutral or not, once each")
r = drive(flat_day())
live = [m for m in r["sent"] if m[1] == "live_tracking"]
want = [f"{h:02d}:{mi:02d}" for h in range(10, 16) for mi in (0, 15, 30, 45) if 600 <= h * 60 + mi <= 915]
check("22 status messages, 10:00 to 15:15, one per 15-minute mark",
      [m[2].split()[2].rstrip(":") for m in live] == want and len(live) == 22, [m[2] for m in live][:3])
check("they are sent on a neutral day (no STRONG/WEAK, nothing else sent)",
      len(r["sent"]) == 22 and all("no signal" in m[2] for m in live), len(r["sent"]))
check("state remembers them (no repeats on a restart)", r["state"]["status_sent"] == [int(x[:2]) * 60 + int(x[3:]) for x in want])
r = drive(flat_day(), never={("SBIN", 629)})
live = [m for m in r["sent"] if m[1] == "live_tracking"]
check("a faulted 15-minute check sends a short 'status unavailable' line instead",
      any("10:30" in m[2] and "unavailable" in m[2] for m in live), [m[2] for m in live][:4])

print(f"\n{'ALL PASSED' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
