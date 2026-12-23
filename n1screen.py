#!/usr/bin/env python3
"""The DSE record, one GitHub Actions job a session (replaces DEPTH01).

Same session gate, politeness (one request per 2 s) and back-off as collector.py. Each minute: the DSE price list, then
the order books: in the first EARLY_MIN minutes the previous session's saved names (at most HELD_CAP) first, afterwards
the list's leaders (by change and by turnover); then the saved names, the other gainers and earlier leaders, oldest book
first. Saved: every leader of the session's last SAVE_MIN minutes. After the end it reads on until DSE's book time (asOf) reaches the end, at
most POST_S. Files: polls_<day>.csv (a row per followed name per minute: price, turnover, best bid/offer),
reads_<day>.csv (the minutes read), depth_<day>.csv (every level). The log shows the live gainer table."""
from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import io
import json
import os
import re
import sys
import urllib.parse
from datetime import datetime, timedelta, timezone

import collector as C

KEEP_RET = 0.05
LEAD_RET, LEAD_VALUE = 10, 6      # leaders: by change, and by turnover among the gainers
SAVE_MIN = 60                        # leaders of this many last minutes are saved for the next session
EARLY_MIN, HELD_CAP = 30, 25         # after the open: this long, at most this many saved names are read first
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


def leaders(quotes: dict) -> list:
    """The gainers read every minute: the largest changes, then the largest turnovers."""
    up = [c for c, q in quotes.items() if ret(q) >= KEEP_RET - 1e-12]
    by_ret = sorted(up, key=lambda c: (-ret(quotes[c]), c))[:LEAD_RET]
    by_value = sorted(up, key=lambda c: (-quotes[c]["turnover"], c))[:LEAD_VALUE]
    return list(dict.fromkeys(by_ret + by_value))


def as_of_time(text: str):
    try:
        return datetime.strptime(text, "%b %d, %Y at %I:%M %p").replace(tzinfo=C.DHAKA)
    except ValueError:
        return None


def saved(reads: list) -> list:
    """reads [(minutes to the end, leaders)], oldest first -> every leader of the last SAVE_MIN minutes of the session
    (of the last read when the job stopped earlier), newest read first."""
    if not reads:
        return []
    limit = max(0.0, reads[-1][0]) + SAVE_MIN
    return list(dict.fromkeys(c for to_end, lead in reversed(reads) if to_end <= limit for c in lead))


def earlier_picks(folder: str, today: str) -> tuple:
    """(saved names of the newest session before today, names of all other sessions) from
    folder/<date>/<artifact id>/picks.json. All runs of a session are merged, the newest run's names first."""
    found = []
    for path in glob.glob(os.path.join(folder, "*", "*", "picks.json")):
        run_dir = os.path.dirname(path)
        day, aid = os.path.basename(os.path.dirname(run_dir)), os.path.basename(run_dir)
        if not (re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) and aid.isdigit()):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                found.append((day, int(aid), list(json.load(f))))
        except (OSError, ValueError, TypeError) as e:
            print(f"WARNING {path}: {e}")
    previous = max((d for d, _, _ in found if d < today), default="")
    held = dict.fromkeys(c for d, _, names in sorted(found, reverse=True) if d == previous for c in names)
    return list(held), {c for d, _, names in found if d != previous for c in names}


class Screen:
    def __init__(self, out: str, http, now=None, sleep=None, log=print, held=frozenset(), older=frozenset()):
        self.out, self.http, self.log, self.held, self.older = out, http, log, list(dict.fromkeys(held)), set(older)
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.sleep = sleep or C.time.sleep
        self.picks, self.skip, self.books, self.fails, self.day = set(), set(), {}, 0, ""   # picks: this read's leaders
        self.seen = []                                   # (minutes to the end, leaders) of every read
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
        lead = leaders(quotes)
        self.picks = set(lead)
        to_end = round((end - start).total_seconds() / 60, 6)
        self.seen.append((to_end, lead))
        early = start < open_at + timedelta(minutes=EARLY_MIN) and self.held
        first = [c for c in (self.held[:HELD_CAP] if early else lead) if c not in self.skip]
        more = self.older | set(self.held) | {c for c, q in quotes.items() if ret(q) >= KEEP_RET - 1e-12}
        rest = sorted((c for c in more if c not in first and c not in self.skip),
                      key=lambda c: (c in self.books, self.books.get(c, {}).get("at", start), c))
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
        self._append("reads", READ_COLS, [{"ts": ts, "to_end": to_end,
                                           "complete": int(all(c in done or c in self.skip for c in first)),
                                           "open": f"{open_at:%H:%M}"}])
        self.table(start, rows)
        return True

    def table(self, t: datetime, rows: list) -> None:
        if t.minute % SCREEN_EVERY:
            return
        self.log(f"--- {t:%H:%M} gainers ---")
        for r in sorted((r for r in rows if "last" in r), key=lambda r: -ret(r))[:15]:
            self.log(f"{r['code']:<12}{r['last']:>9.1f}{ret(r) * 100:>+7.2f}%"
                     f"  bid {r['bid']} x {r['bid_qty']}  ask {r['offer']} x {r['offer_qty']}")

    def complete(self, end: datetime) -> bool:
        """Every followed book (any book when none is followed) is stamped at the end or later."""
        need = self.picks - self.skip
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
                json.dump(dict(self.status, day=self.day, picks=saved(self.seen)), f)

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


def _whole_rows(path: str) -> list:
    """The CSV's newline-terminated rows (a killed write leaves a cut last line)."""
    with open(path, newline="", encoding="utf-8") as f:
        text = f.read()
    return list(csv.DictReader(io.StringIO(text[:text.rfind("\n") + 1], newline="")))


def picks_of(polls: str, reads: str) -> list:
    """The saved names from a session's polls and reads files (a killed job left no status.json)."""
    if not os.path.exists(reads):
        return []
    quotes = {}
    for r in _whole_rows(polls):
        last, prev = C._num(r.get("last")), C._num(r.get("prev_close"))
        if last > 0 and prev > 0:
            quotes.setdefault(r["ts"], {})[r["code"]] = {"last": last, "prev_close": prev,
                                                        "turnover": C._num(r.get("turnover"))}
    return saved([(C._num(r.get("to_end")), leaders(quotes.get(r["ts"], {}))) for r in _whole_rows(reads)])


def finalize(out_dir: str) -> str:
    """Manifest with the sha256 of every file, in out/<name>/; picks in out/picks/. -> the artifact name or ''."""
    try:
        with open(os.path.join(out_dir, "status.json"), encoding="utf-8") as f:
            st = json.load(f)
    except (OSError, ValueError):
        files = sorted(glob.glob(os.path.join(out_dir, "polls_*.csv")))
        if not files:
            return ""
        st = {"day": files[-1][-14:-4], "state": "killed", "picks": picks_of(files[-1], os.path.join(out_dir, f"reads_{files[-1][-14:-4]}.csv"))}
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
    held, older = earlier_picks("picks", datetime.now(C.DHAKA).date().isoformat())
    return Screen(a.out, C.Http(), held=held, older=older).run()


if __name__ == "__main__":
    sys.exit(main())
