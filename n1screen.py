#!/usr/bin/env python3
"""N1 screen - the DSE record behind the N1 paper book, one GitHub Actions job a session (replaces DEPTH01).

Same session gate, politeness (one request per 2 s) and back-off as collector.py. Each minute: the DSE price list, then
the order books of the signal names (>= +8%, turnover >= Tk 5m), of the earlier sessions' signal names (they may be
held) and of the other gainers (>= +5%). After the end it reads on until DSE's book time (asOf) reaches the end, at
most POST_S. Files: polls_<day>.csv (a row per followed name per minute: price, turnover, best bid/offer),
reads_<day>.csv (the minutes read), depth_<day>.csv (every level). The log shows the live gainer table."""
from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import json
import os
import sys
import urllib.parse
from datetime import datetime, timedelta, timezone

import collector as C

SIGNAL_RET, MIN_VALUE, KEEP_RET = 0.08, 5_000_000.0, 0.05
POST_S = 15 * 60
GAP_S = 2.0                          # one request every 2 s, the rate depth01 ran at
WAKE_S = 10 * 60                     # the collect job starts this long before the open
MAX_WAIT_S = 340 * 60                # longest wait inside the wait job (below its timeout)
FAILS_STOP = 3                       # requests in a row that failed after the whole back-off: stop (a backup continues)
NEXT_FILE = "next_session.json"   # the preset {date, open, close} of the next session, committed by the workflow
SCREEN_EVERY = 5                     # minutes between the tables in the log
POLL_COLS = ["ts", "code", "last", "prev_close", "turnover", "bid", "bid_qty", "offer", "offer_qty", "as_of", "category"]
READ_COLS = ["ts", "to_end", "complete", "open"]
DEPTH_COLS = ["fetch_utc", "as_of", "code", "side", "level", "price", "qty", "orders", "past_end"]


def quotes_of(payload) -> dict:
    """{code: {last, prev_close, turnover, category}} of the equities with a price."""
    out = {}
    for r in C.rows_as_dicts(payload):
        last, prev = C._num(r.get("ltp")), C._num(r.get("ycp"))
        if last > 0 and prev > 0 and str(r.get("assetType") or "").upper() == "EQ":
            out[str(r.get("code")).strip().upper()] = {"last": last, "prev_close": prev,
                                                      "turnover": C._num(r.get("value")) * 1e6,
                                                      "category": str(r.get("category") or "").strip().upper()}
    return out


def ret(q: dict) -> float:
    return q["last"] / q["prev_close"] - 1.0


def signals(quotes: dict) -> list:
    ok = [c for c, q in quotes.items() if ret(q) >= SIGNAL_RET - 1e-12 and q["turnover"] >= MIN_VALUE]
    return sorted(ok, key=lambda c: -quotes[c]["turnover"])


def as_of_time(text: str):
    try:
        return datetime.strptime(text, "%b %d, %Y at %I:%M %p").replace(tzinfo=C.DHAKA)
    except ValueError:
        return None


def earlier_picks(folder: str) -> set:
    out = set()
    for path in glob.glob(os.path.join(folder, "**", "picks.json"), recursive=True):
        try:
            with open(path, encoding="utf-8") as f:
                out |= set(json.load(f))
        except (OSError, ValueError) as e:
            print(f"WARNING {path}: {e}")
    return out


class Screen:
    def __init__(self, out: str, http, now=None, sleep=None, log=print, held=frozenset()):
        self.out, self.http, self.log, self.held = out, http, log, set(held)
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.sleep = sleep or C.time.sleep
        self.picks, self.skip, self.books, self.fails, self.day = set(), set(), {}, 0, ""
        self.status = {"state": "running", "stop_reason": ""}

    def dhaka(self) -> datetime:
        return self.now().astimezone(C.DHAKA)

    def _append(self, name: str, cols: list, rows: list) -> None:
        path = os.path.join(self.out, f"{name}_{self.day}.csv")
        new = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, cols, restval="")
            if new:
                w.writeheader()
            w.writerows(rows)

    def _try(self, call):
        """call(); None after a request that kept failing. FAILS_STOP in a row end the run."""
        try:
            got = call()
        except C.StopDay:
            self.fails += 1
            if self.fails >= FAILS_STOP:
                raise
            return None
        self.fails = 0
        return got

    def book(self, code: str, end: datetime) -> bool:
        """One book into depth_<day>.csv; True when it was read."""
        url = C.DEPTH_HOST + C.DEPTH_PATH.format(code=urllib.parse.quote(code, safe=""))
        try:
            data = self._try(lambda: self.http.json(url))
        except C.NotFound:
            self.skip.add(code)
            return False
        if not isinstance(data, dict) or str(data.get("code", code)).upper() != code:
            return False
        stamp = self.now().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        as_of = str(data.get("asOf") or "")
        when = as_of_time(as_of)
        past = "" if when is None else int(when >= end)
        rows, best = [], {"as_of": as_of, "when": when, "at": self.dhaka()}
        for side, key, name in (("bid", "bids", "bid"), ("ask", "asks", "offer")):
            for level, lv in enumerate(data.get(key) or [], 1):
                price, qty = C._num(lv.get("price")), int(C._num(lv.get("quantity")))
                rows.append({"fetch_utc": stamp, "as_of": as_of, "code": code, "side": side, "level": level,
                             "price": price, "qty": qty, "orders": lv.get("orders", ""), "past_end": past})
                if level == 1:
                    best[name], best[name + "_qty"] = price, qty
        self._append("depth", DEPTH_COLS, rows or [{"fetch_utc": stamp, "as_of": as_of, "code": code,
                                                    "side": "none", "level": 0, "past_end": past}])
        self.books[code] = best
        return True

    def minute(self, open_at: datetime, end: datetime) -> bool:
        """One price list and the books it names; True when a price list was read."""
        start = self.dhaka()
        payload = self._try(lambda: self.http.json(C.WWW + C.PRICES_PATH))
        if payload is None:
            return False
        sess = payload.get("session") if isinstance(payload, dict) else None
        listed = str((sess or {}).get("date") or self.day)
        quotes = quotes_of(payload) if listed == self.day else {}
        if not quotes:
            self.log(f"{start:%H:%M} price list not usable (date {listed})")
            return False
        sig = signals(quotes)
        self.picks |= set(sig)                   # all: the paper buy may go down the list
        first = [c for c in dict.fromkeys(sig + sorted(self.held | self.picks)) if c not in self.skip]
        rest = sorted((c for c, q in quotes.items() if ret(q) >= KEEP_RET - 1e-12 and c not in first
                       and c not in self.skip), key=lambda c: (c in self.books, self.books.get(c, {}).get("at", start)))
        done = []
        for i, code in enumerate(first + rest):
            if i >= len(first) and (self.dhaka() - start).total_seconds() >= 60 - C.MIN_GAP_S:
                break
            if self.book(code, end):
                done.append(code)
        ts = start.strftime("%Y-%m-%d %H:%M:%S")
        rows = []
        for c in first + rest:
            q, b = quotes.get(c), self.books.get(c)
            fresh = b if b and b["at"] >= start else {}
            if q or fresh:                       # a held name without a trade today keeps its bid (the sell side)
                rows.append({"ts": ts, "code": c, **(q or {}), **{k: fresh.get(k, "") for k in POLL_COLS[5:10]}})
        self._append("polls", POLL_COLS, rows)
        self._append("reads", READ_COLS, [{"ts": ts, "to_end": round((end - start).total_seconds() / 60, 6),
                                           "complete": int(all(c in done or c in self.skip for c in first)),
                                           "open": f"{open_at:%H:%M}"}])
        self.table(start, rows, sig)
        return True

    def table(self, t: datetime, rows: list, sig: list) -> None:
        if t.minute % SCREEN_EVERY:
            return
        self.log(f"--- {t:%H:%M} gainers (* signal) ---")
        for r in sorted((r for r in rows if "last" in r), key=lambda r: (r["code"] not in sig, -ret(r)))[:15]:
            self.log(f"{('*' if r['code'] in sig else ' ') + r['code']:<12}{r['last']:>9.1f}{ret(r) * 100:>+7.2f}%"
                     f"  bid {r['bid']} x {r['bid_qty']}  ask {r['offer']} x {r['offer_qty']}")

    def complete(self, end: datetime) -> bool:
        """Every followed book (any book when none is followed) is stamped at the end or later."""
        need = (self.picks | self.held) - self.skip
        if not need:
            return any(b["when"] and b["when"] >= end for b in self.books.values())
        times = [self.books.get(c, {}).get("when") for c in need]
        return all(t and t >= end for t in times)

    def run(self) -> int:
        start = self.dhaka()
        self.day = start.date().isoformat()
        os.makedirs(self.out, exist_ok=True)
        try:
            return self._run(start)
        except Exception as e:  # noqa: BLE001 - keep what was read and say why
            self.log(f"STOPPED: {type(e).__name__}: {e}")
            self.status.update(state="stopped", stop_reason=f"{type(e).__name__}: {e}")
            return 1
        finally:
            with open(os.path.join(self.out, "status.json"), "w", encoding="utf-8") as f:
                json.dump(dict(self.status, day=self.day, picks=sorted(self.picks)), f)

    def _exit(self, why: str) -> int:
        self.log(f"no collection today: {why}")
        self.status.update(state="skipped", stop_reason=why)
        return 0

    def hours(self, start: datetime):
        """(open, end) of today's session from DSE; None (and why, in status) when there is none to record."""
        if start.weekday() in C.WEEKEND:
            return self._exit("Friday/Saturday")
        try:
            if start.date() in C.holidays_from_page(self.http.text(C.WWW + C.HOLIDAYS_PATH), start.year):
                return self._exit("DSE holiday (dse.com.bd/holidays)")
        except ValueError as e:
            self.log(f"WARNING holidays page not parsed ({e})")
        prices = self.http.json(C.WWW + C.PRICES_PATH)
        session = None
        for code in sorted(C.eq_codes(C.rows_as_dicts(prices)))[:C.SESSION_PROBE_CODES]:
            try:
                ans = self.http.json(C.DEPTH_HOST + C.DEPTH_PATH.format(code=code))
                session = ans.get("session") or {}
                break
            except C.NotFound:
                continue
        if session is None:
            raise C.StopDay("no session block from api/live/depth")
        if session.get("tradingDay") is False:
            return self._exit("DSE session JSON: not a trading day")
        op, cl = C.session_hours(session)
        open_at = start.replace(hour=op[0], minute=op[1], second=0, microsecond=0)
        end = start.replace(hour=cl[0], minute=cl[1], second=0, microsecond=0)
        if self.dhaka() >= end + timedelta(seconds=POST_S):
            return self._exit("after DSE's close")
        if (open_at - self.dhaka()).total_seconds() > C.EARLY_LIMIT_S:
            return self._exit("started too long before the open; a later run collects")
        return open_at, end

    def plan(self, path: str = NEXT_FILE) -> dict:
        """Preset the next session: today while it can still be recorded, else the next day that is not a weekend or a
        DSE holiday. Hours are DSE's current ones; the day's own are read again when a run fires."""
        now = self.dhaka()
        prices = self.http.json(C.WWW + C.PRICES_PATH)
        session = None
        for code in sorted(C.eq_codes(C.rows_as_dicts(prices)))[:C.SESSION_PROBE_CODES]:
            try:
                session = self.http.json(C.DEPTH_HOST + C.DEPTH_PATH.format(code=code)).get("session") or {}
                break
            except C.NotFound:
                continue
        if session is None:
            raise C.StopDay("no session block from api/live/depth")
        op, cl = C.session_hours(session)
        page = self.http.text(C.WWW + C.HOLIDAYS_PATH)
        day = now.date()
        over = now >= now.replace(hour=cl[0], minute=cl[1], second=0, microsecond=0) + timedelta(seconds=POST_S)
        if over or session.get("tradingDay") is False:
            day += timedelta(days=1)
        for _ in range(30):
            try:
                closed = C.holidays_from_page(page, day.year)
            except ValueError as e:
                self.log(f"WARNING holidays page not parsed ({e})")
                closed = set()
            if day.weekday() not in C.WEEKEND and day not in closed:
                break
            day += timedelta(days=1)
        else:
            raise C.StopDay("no trading day in the next 30 (holidays page)")
        nxt = {"date": day.isoformat(), "open": "%02d:%02d" % op, "close": "%02d:%02d" % cl}
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps(nxt) + "\n")
        self.log(f"next session preset: {nxt['date']} {nxt['open']}-{nxt['close']} Dhaka")
        return nxt

    def wait(self, path: str = NEXT_FILE) -> bool:
        """Sleep to WAKE_S before today's open: GitHub starts schedules late, so the runs start hours early and wait
        here. False: no session today (holiday, over) or the open is further than one job can wait."""
        start = self.dhaka()
        self.day = start.date().isoformat()
        try:
            with open(path, encoding="utf-8") as f:
                preset = str(json.load(f)["date"])
        except (OSError, ValueError, KeyError, TypeError):
            preset = ""
        if preset > self.day:                    # a missing or old preset never skips: DSE is asked below
            self.log(f"not due: next session preset {preset}")
            return False
        try:
            got = self.hours(start)
        except Exception as e:  # noqa: BLE001 - let the collect job try: it has its own back-off
            self.log(f"session not read ({type(e).__name__}: {e}): collecting")
            return True
        if not got:
            return False
        left = (got[0] - self.dhaka()).total_seconds() - WAKE_S
        if left > MAX_WAIT_S:
            self.log("the open is too far away: a later start waits")
            return False
        while left > 0:
            self.sleep(min(left, 300))
            left = (got[0] - self.dhaka()).total_seconds() - WAKE_S
        return True

    def _run(self, start: datetime) -> int:
        got = self.hours(start)
        if not got:
            return 0
        open_at, end = got
        while self.dhaka() < open_at:
            self.sleep(min((open_at - self.dhaka()).total_seconds(), 300))
        limit = start + timedelta(seconds=C.RUN_LIMIT_S)          # from the job start: the wait counts
        while True:
            t = self.dhaka()
            if t >= end + timedelta(seconds=POST_S) or (t >= end and self.complete(end)):
                self.status.update(state="done")
                return 0
            if t >= limit:
                self.status.update(state="time-limit", stop_reason="run time limit; a backup run continues")
                return 0
            self.minute(open_at, end)
            left = 60 - (self.dhaka() - t).total_seconds()
            if left > 0:
                self.sleep(left)


def picks_of(polls: list) -> list:
    """The signal names in polls files (a killed job left no status.json)."""
    out = set()
    for path in polls:
        with open(path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                last, prev = C._num(r.get("last")), C._num(r.get("prev_close"))
                if last > 0 and prev > 0 and signals({r["code"]: {"last": last, "prev_close": prev,
                                                                  "turnover": C._num(r.get("turnover"))}}):
                    out.add(r["code"])
    return sorted(out)


def finalize(out_dir: str) -> str:
    """Manifest with the sha256 of every file, in out/<name>/; picks in out/picks/. -> the artifact name or ''."""
    try:
        with open(os.path.join(out_dir, "status.json"), encoding="utf-8") as f:
            st = json.load(f)
    except (OSError, ValueError):
        files = sorted(glob.glob(os.path.join(out_dir, "polls_*.csv")))
        if not files:
            return ""
        st = {"day": files[-1][-14:-4], "state": "killed", "picks": picks_of(files[-1:])}
    found = glob.glob(os.path.join(out_dir, f"*_{st['day']}.csv"))
    if not found:
        return ""
    name = f"n1screen-{st['day']}"
    os.makedirs(os.path.join(out_dir, name), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "picks"), exist_ok=True)
    shas = {}
    for src in found:
        with open(src, "rb") as f:
            data = f.read()
        data = data[:data.rfind(b"\n") + 1]                      # a killed job: whole lines only
        base = os.path.basename(src)
        with open(os.path.join(out_dir, name, base), "wb") as f:
            f.write(data)
        shas[base] = hashlib.sha256(data).hexdigest()
    with open(os.path.join(out_dir, name, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump({"day": st["day"], "state": st.get("state"), "stop_reason": st.get("stop_reason", ""),
                   "files": shas}, f)
    with open(os.path.join(out_dir, "picks", "picks.json"), "w", encoding="utf-8") as f:
        json.dump(st.get("picks") or [], f)
    return name


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("plan", "wait", "run", "finalize"), nargs="?", default="run")
    ap.add_argument("--out", default="out")
    a = ap.parse_args(argv)
    if a.cmd == "finalize":
        name = finalize(a.out)
        print(f"name={name}")
        gho = os.environ.get("GITHUB_OUTPUT")
        if gho:
            with open(gho, "a", encoding="utf-8") as f:
                f.write(f"name={name}\nday={name[9:]}\n")
        return 0
    C.MIN_GAP_S = GAP_S
    if a.cmd == "plan":
        Screen(a.out, C.Http()).plan()
        return 0
    if a.cmd == "wait":
        go = "true" if Screen(a.out, C.Http()).wait() else "false"
        print(f"go={go}")
        gho = os.environ.get("GITHUB_OUTPUT")
        if gho:
            with open(gho, "a", encoding="utf-8") as f:
                f.write(f"go={go}\n")
        return 0
    return Screen(a.out, C.Http(), held=earlier_picks("picks")).run()


if __name__ == "__main__":
    sys.exit(main())
