#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""New-follow finder, ratio ranker and first-detected ledger.

find:   new_follows.py find TODAY [--dir DIR]
          {"baseline": date|null, "new_follows": [{"id","username"}]}
          Compares TODAY's following list with the newest earlier snapshot that has one.
rank:   new_follows.py rank METRICS.json
          Adds "ratio" and sorts. See rank() for the order.
record: new_follows.py record TODAY METRICS.json [--dir DIR] [--now ISO]
          Appends one row per new follow to new-follows.csv, with first_detected_at in ET.
          Existing rows are never changed, so the first-detected time survives later runs.
"""
import csv, json, os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import latest_snapshot, iso_et, now_et, fail

LEDGER = "new-follows.csv"
FIELDS = ["date", "id", "handle", "followers", "following", "ratio", "first_detected_at"]


def find(d, today):
    cur = latest_snapshot(d, "following", upto=today)
    if cur is None or cur[0] != today:
        return {"baseline": None, "new_follows": []}
    prev = latest_snapshot(d, "following", before=today)
    if prev is None:
        return {"baseline": None, "new_follows": []}
    prev_ids = {str(u["id"]) for u in prev[1]["following"]}
    new = [{"id": str(u["id"]), "username": u["username"]}
           for u in cur[1]["following"] if str(u["id"]) not in prev_ids]
    return {"baseline": prev[0], "new_follows": new}


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0 else None


def ratio(m):
    """followers / following. None when either count is unknown, or following is 0
    (never divides by zero)."""
    fo, fg = _num(m.get("followers")), _num(m.get("following"))
    if fo is None or fg is None or fg == 0:
        return None
    return fo / fg


def rank(metrics):
    """Returns new dicts with "ratio" (1 decimal, or null) and "ratio_note", sorted:
      1. following == 0 (follows nobody), most followers first
      2. numeric ratio, highest first (sorted on the exact ratio, then followers)
      3. unknown counts (suspended/unavailable), by handle
    """
    out = []
    for m in metrics:
        m = dict(m)
        r = ratio(m)
        m["ratio"] = None if r is None else round(r, 1)
        fo, fg = _num(m.get("followers")), _num(m.get("following"))
        if fo is None or fg is None:
            m["ratio_note"] = "unknown"
            m["_k"] = (2, 0, 0, str(m.get("username", "")).lower())
        elif fg == 0:
            m["ratio_note"] = "follows nobody"
            m["_k"] = (0, -fo, 0, str(m.get("username", "")).lower())
        else:
            m["ratio_note"] = "ok"
            m["_k"] = (1, -r, -fo, str(m.get("username", "")).lower())
        out.append(m)
    out.sort(key=lambda m: m["_k"])
    for m in out:
        del m["_k"]
    return out


def read_ledger(d):
    p = os.path.join(d, LEDGER)
    if not os.path.exists(p):
        return []
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def record(d, today, new_follows, metrics, now=None):
    """Append ledger rows for new follows not already recorded for (id, today).
    Returns {id: first_detected_at} for every new follow (old value if it exists)."""
    by_handle = {str(m.get("username", "")).lower(): m for m in metrics}
    rows = read_ledger(d)
    seen = {(r["id"], r["date"]): r["first_detected_at"] for r in rows}
    stamp = iso_et(now_et(now))
    todo = []
    for nf in new_follows:
        key = (nf["id"], today)
        if key in seen:
            continue
        m = by_handle.get(nf["username"].lower(), {})
        fo, fg = _num(m.get("followers")), _num(m.get("following"))
        r = ratio({"followers": fo, "following": fg})
        todo.append({"date": today, "id": nf["id"], "handle": nf["username"],
                     "followers": "" if fo is None else fo, "following": "" if fg is None else fg,
                     "ratio": "" if r is None else round(r, 1), "first_detected_at": stamp})
        seen[key] = stamp
    if todo:
        p = os.path.join(d, LEDGER)
        new_file = not os.path.exists(p) or os.path.getsize(p) == 0
        with open(p, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            if new_file:
                w.writeheader()
            w.writerows(todo)
    return {nf["id"]: seen[(nf["id"], today)] for nf in new_follows}


if __name__ == "__main__":
    a = sys.argv[1:]
    d = os.path.dirname(os.path.abspath(__file__))
    now = None
    for flag in ("--dir", "--now"):
        if flag in a:
            k = a.index(flag); v = a[k + 1]; del a[k:k + 2]
            if flag == "--dir": d = v
            else: now = v
    if not a or a[0] not in ("find", "rank", "record"):
        fail("usage: new_follows.py find|rank|record ...")
    if a[0] == "find":
        print(json.dumps(find(d, a[1])))
    elif a[0] == "rank":
        print(json.dumps(rank(json.load(open(a[1])))))
    else:
        nfs = find(d, a[1])["new_follows"]
        print(json.dumps(record(d, a[1], nfs, json.load(open(a[2])), now)))
