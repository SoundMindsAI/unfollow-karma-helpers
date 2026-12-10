#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""Quick-unfollow check.

Usage: python3 quick_unfollow.py TODAY USER_ID [USER_ID ...] [--dir DIR]
Prints one JSON object per user id:
  {"id", "follow_back_date", "days", "quick_unfollow": "yes"|"no", "no_history": bool}

The follow-back date is the first date of the owner's most recent continuous run of
following that account, from the daily snapshots' "following" lists (YYYY-MM-DD.json
in DIR, dated on or before TODAY). If that run reaches back to the earliest snapshot
with a following list, counting starts from that snapshot and no_history is true.
A quick unfollow is one within 7 days of the follow-back date (day 7 counts).
If the owner never followed them in any snapshot, quick_unfollow is "no".

To avoid loading every snapshot, the history is kept in DIR/following-index.json:
{"version": 2, "dates": [...], "runs": {id: [run_start, run_end]}, "earliest": date,
 "skipped": [...], "fingerprints": {name: [size, mtime_ns]}}
covering the snapshots before TODAY ("skipped": names of files with no following list).
It is extended by one snapshot per day; it is rebuilt from all snapshots once if it is
missing, corrupt, older than version 2, has a gap, a snapshot date was inserted or removed,
or any indexed or skipped file changed (size or mtime, checked with os.stat, no read).
Limit: a file restored with the same size and mtime but different content is not noticed.
Only the daily run writes the index; this command line builds it in memory and writes nothing.
"""
import json, os, sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common
from common import DATE_RE, latest_snapshot, read_json, write_json

WINDOW_DAYS = 7
INDEX = "following-index.json"
VERSION = 2


def _ids(data):
    return {str(u["id"]) for u in data["following"]}


def _valid(data):
    return isinstance(data, dict) and isinstance(data.get("following"), list)


def _names(d, upto):
    out = []
    for f in os.listdir(d):
        n = f[:-5]
        if f.endswith(".json") and DATE_RE.fullmatch(n) and n <= upto:
            out.append(n)
    return sorted(out)


def _extend(runs, ids, prev_date, day):
    for i in ids:
        r = runs.get(i)
        if r and r[1] == prev_date:
            r[1] = day
        else:
            runs[i] = [day, day]


def _fp(d, n):
    """[size, mtime_ns] of snapshot `n` (one stat, no read), or None if it can't be stat'ed."""
    try:
        st = os.stat(os.path.join(d, n + ".json"))
    except OSError:
        return None
    return [st.st_size, st.st_mtime_ns]


def _read_index(d):
    try:
        idx = read_json(os.path.join(d, INDEX))
        dates, runs = idx["dates"], idx["runs"]
        if idx["version"] != VERSION or not isinstance(runs, dict) or not isinstance(dates, list) or not dates:
            return None
        if dates != sorted(set(dates)) or not all(isinstance(x, str) and DATE_RE.fullmatch(x) for x in dates):
            return None
        if idx["earliest"] != dates[0]:
            return None
        if not isinstance(idx["skipped"], list) or not isinstance(idx["fingerprints"], dict):
            return None
        for n in dates + idx["skipped"]:
            f = idx["fingerprints"][n]
            if not (isinstance(f, list) and len(f) == 2 and all(isinstance(x, int) for x in f)):
                return None
        return idx
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _save_index(d, idx, write=True):
    if not write:
        return
    try:
        write_json(os.path.join(d, INDEX), idx)
    except OSError:
        pass


def _rebuild(d, upto):
    dates, runs, skipped, fps = [], {}, [], {}
    for n in _names(d, upto):
        fp = _fp(d, n)                 # taken before the read, so a change during it is caught next time
        if fp is None:
            continue
        try:
            data = read_json(os.path.join(d, n + ".json"))
        except (OSError, ValueError):
            data = None
        fps[n] = fp
        if not _valid(data):
            skipped.append(n)
            continue
        _extend(runs, _ids(data), dates[-1] if dates else None, n)
        dates.append(n)
    return {"version": VERSION, "dates": dates, "runs": runs, "earliest": dates[0] if dates else None,
            "skipped": skipped, "fingerprints": fps}


def build_index(d, prior, write=True):
    """Index covering every following-bearing snapshot up to and including `prior`
    ((date, data) of the latest snapshot before the day being checked, or None).
    write=False builds it in memory only (the command line is read-only)."""
    if prior is None:
        return {"version": VERSION, "dates": [], "runs": {}, "earliest": None, "skipped": [], "fingerprints": {}}
    pdate = prior[0]
    idx = _read_index(d)
    if idx is not None and idx["dates"][-1] <= pdate:
        names = _names(d, pdate)
        end = idx["dates"][-1]
        fps = idx["fingerprints"]
        known = set(idx["dates"]) | set(idx["skipped"])
        # every indexed and skipped file must still be there, unchanged (stat only, no read)
        ok = set(idx["dates"]) <= set(names) and all(_fp(d, n) == fps[n] for n in known)
        changed = False
        for n in names:
            if not ok:
                break
            if n in known or n == pdate and n > end:
                continue
            fp = _fp(d, n)
            try:
                data = read_json(os.path.join(d, n + ".json"))
            except (OSError, ValueError):
                data = None
            if _valid(data) or fp is None:
                ok = False             # a snapshot was inserted
            else:
                idx["skipped"].append(n)
                fps[n] = fp
                changed = True
        if ok and end != pdate:
            fp = _fp(d, pdate)
            if fp is None:
                ok = False
            else:
                _extend(idx["runs"], _ids(prior[1]), end, pdate)
                idx["dates"].append(pdate)
                fps[pdate] = fp
                changed = True
        if ok:
            if changed:
                _save_index(d, idx, write)
            return idx
    idx = _rebuild(d, pdate)
    _save_index(d, idx, write)
    return idx


class IndexView:
    """What check() needs instead of the full list of snapshots."""
    def __init__(self, idx, today_ids, today):
        self.idx, self.today_ids, self.today = idx, today_ids, today

    def run_start(self, uid):
        dates, r = self.idx["dates"], self.idx["runs"].get(uid)
        if self.today_ids is not None and uid in self.today_ids:
            return r[0] if r and dates and r[1] == dates[-1] else self.today
        return r[0] if r else None

    def earliest(self):
        return self.idx["dates"][0] if self.idx["dates"] else self.today


def load_following_snaps(d, today):
    """v1.3 behaviour: [(date, set of following ids)] for every snapshot up to today."""
    return [(n, _ids(data)) for n, data in common.load_snapshots(d, "following", upto=today)]


def load_following(d, today, write=True):
    cur = latest_snapshot(d, "following", upto=today)
    today_ids = _ids(cur[1]) if cur and cur[0] == today else None
    prior = cur if cur and cur[0] != today else latest_snapshot(d, "following", before=today)
    return IndexView(build_index(d, prior, write), today_ids, today)


def check(uid, snaps, today):
    uid = str(uid)
    if isinstance(snaps, IndexView):
        fb = snaps.run_start(uid)
        if fb is None:
            return {"id": uid, "follow_back_date": None, "days": None,
                    "quick_unfollow": "no", "no_history": False}
        days = (date.fromisoformat(today) - date.fromisoformat(fb)).days
        return {"id": uid, "follow_back_date": fb, "days": days,
                "quick_unfollow": "yes" if days <= WINDOW_DAYS else "no",
                "no_history": fb == snaps.earliest()}
    start = None
    for i in range(len(snaps) - 1, -1, -1):
        if uid in snaps[i][1]:
            start = i          # extend the run backwards
        elif start is not None:
            break              # run ended; start is its first snapshot
    if start is None:
        return {"id": uid, "follow_back_date": None, "days": None,
                "quick_unfollow": "no", "no_history": False}
    fb = snaps[start][0]
    days = (date.fromisoformat(today) - date.fromisoformat(fb)).days
    return {"id": uid, "follow_back_date": fb, "days": days,
            "quick_unfollow": "yes" if days <= WINDOW_DAYS else "no",
            "no_history": start == 0}


if __name__ == "__main__":
    args = sys.argv[1:]
    d = os.path.dirname(os.path.abspath(__file__))
    if "--dir" in args:
        k = args.index("--dir"); d = args[k + 1]; del args[k:k + 2]
    if len(args) < 2:
        sys.exit("usage: quick_unfollow.py TODAY USER_ID... [--dir DIR]")
    today, ids = args[0], args[1:]
    snaps = load_following(d, today, write=False)      # read-only, like v1.3
    for uid in ids:
        print(json.dumps(check(uid, snaps, today)))
