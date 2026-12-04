#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""Page-to-file list pulls with resume tokens and 429 backoff. No network.

State for one ET day and list kind lives in DIR/pages/<kind>-<DAY>/:
  checkpoint.json  {day, kind, started_at, pages, rows, next_token, done, finished_at, page_hashes[]}
  rows.jsonl       one {"id","username","name"} per line (ids as strings)

  pages.py start KIND TODAY [--dir D] [--now ISO]
        create or resume today's pull (kind: followers|following). An earlier day's partial is
        deleted. A following pull always restarts fresh. Prints {"resume","next_token","pages","rows","done"}.
  pages.py add KIND TODAY FILE [--dir D] [--now ISO]
        add one saved tool result (X API JSON, or an MCP content envelope around it). Re-adding
        the same page is a no-op ("skipped": true). Prints {"pages","rows","next_token","done","skipped"}.
  pages.py wait ATTEMPT [--reset EPOCH] [--now-epoch N]
        seconds to wait after a 429; "stop": true after attempt 3.
  pages.py status [--dir D] TODAY
  pages.py assemble TODAY [--dir D] [--now ISO]
        build DIR/TODAY.json (the daily.py snapshot) once both kinds are done, then clean up.
        If the followers pull was already assembled today and a later following pull is redone,
        the followers list in today's snapshot is kept.
"""
import hashlib, json, math, os, shutil, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import DATE_RE, fail, iso_et, now_et, read_json, write_json

KINDS = ("followers", "following")
CAP_SECONDS = 900
MAX_ATTEMPTS = 3
ORDER_ERROR = "the following list was pulled before the followers list; pull the following list fresh, right before the report"


class PagesError(Exception):
    pass


def _check_kind(kind):
    if kind not in KINDS:
        raise PagesError("kind must be followers or following")


def _check_day(day):
    if not DATE_RE.fullmatch(str(day)):
        raise PagesError("TODAY must be YYYY-MM-DD")


def folder(d, kind, day):
    return os.path.join(d, "pages", "%s-%s" % (kind, day))


def _cp_path(d, kind, day):
    return os.path.join(folder(d, kind, day), "checkpoint.json")


def _rows_path(d, kind, day):
    return os.path.join(folder(d, kind, day), "rows.jsonl")


def load_checkpoint(d, kind, day):
    try:
        cp = read_json(_cp_path(d, kind, day))
    except (OSError, ValueError):
        return None
    ok = isinstance(cp, dict) and all(k in cp for k in ("pages", "rows", "next_token", "done", "page_hashes"))
    return cp if ok else None


def _read_rows(d, kind, day):
    """Every row in rows.jsonl."""
    rows = []
    try:
        with open(_rows_path(d, kind, day), encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    rows.append(json.loads(line))
    except OSError:
        pass
    return rows


def _repair(d, kind, day, cp):
    """Drop rows.jsonl lines that the checkpoint doesn't know about."""
    p = _rows_path(d, kind, day)
    try:
        with open(p, encoding="utf-8") as f:
            lines = [ln for ln in f if ln.strip()]
    except OSError:
        lines = []
    if len(lines) != cp["rows"]:
        if len(lines) < cp["rows"]:
            raise PagesError("rows file is shorter than the checkpoint; start the pull again")
        with open(p, "w", encoding="utf-8") as f:
            f.writelines(lines[:cp["rows"]])


def _summary(cp):
    return {"pages": cp["pages"], "rows": cp["rows"], "next_token": cp["next_token"], "done": cp["done"]}


def start(d, kind, today, now=None):
    _check_kind(kind)
    _check_day(today)
    stamp = iso_et(now_et(now))
    root = os.path.join(d, "pages")
    if os.path.isdir(root):
        for n in os.listdir(root):
            k, _, day = n.partition("-")
            if k == kind and DATE_RE.fullmatch(day) and day < today:
                shutil.rmtree(os.path.join(root, n), ignore_errors=True)
    if kind == "following":
        shutil.rmtree(folder(d, kind, today), ignore_errors=True)
    cp = load_checkpoint(d, kind, today)
    discarded = None
    if cp is None and os.path.exists(_cp_path(d, kind, today)):
        discarded = "unreadable checkpoint"
    if cp is not None:
        try:
            _repair(d, kind, today, cp)
        except PagesError:
            cp = None
            discarded = "rows file did not match the checkpoint"
    if cp is None:
        shutil.rmtree(folder(d, kind, today), ignore_errors=True)
        os.makedirs(folder(d, kind, today))
        open(_rows_path(d, kind, today), "w").close()
        cp = {"day": today, "kind": kind, "started_at": stamp, "pages": 0, "rows": 0,
              "next_token": None, "done": False, "finished_at": None, "page_hashes": []}
        write_json(_cp_path(d, kind, today), cp)
        out = dict(_summary(cp), resume=False)
    else:
        out = dict(_summary(cp), resume=True)
        if cp["done"]:
            out["message"] = "today's %s pull is already done" % kind
    if discarded:
        out["discarded"] = discarded
    return {k: out[k] for k in ("resume", "next_token", "pages", "rows", "done") + tuple(
        x for x in ("message", "discarded") if x in out)}


def _unwrap(obj):
    """Find the X API page ({"data"?, "meta"?}) inside an MCP envelope or a list of content items."""
    if isinstance(obj, list):
        for item in obj:
            r = _unwrap(item)
            if r is not None:
                return r
        return None
    if not isinstance(obj, dict):
        return None
    if "data" in obj or "meta" in obj:
        return obj
    if obj.get("type") == "text" and isinstance(obj.get("text"), str):
        try:
            return _unwrap(json.loads(obj["text"]))
        except ValueError:
            return None
    if isinstance(obj.get("content"), list):
        return _unwrap(obj["content"])
    return None


def parse_page(obj):
    """-> (rows, next_token)"""
    page = _unwrap(obj)
    if page is None:
        raise PagesError("could not find a page of users in that file")
    data = page.get("data") or []
    if not isinstance(data, list):
        raise PagesError("page data is not a list")
    rows = []
    for u in data:
        if not isinstance(u, dict) or u.get("id") in (None, ""):
            raise PagesError("a user in the page has no id")
        rows.append({"id": str(u["id"]), "username": str(u.get("username") or ""),
                     "name": str(u.get("name") or "")})
    meta = page.get("meta")
    nt = meta.get("next_token") if isinstance(meta, dict) else None
    return rows, (str(nt) if nt else None)


def add(d, kind, today, path, now=None):
    _check_kind(kind)
    _check_day(today)
    cp = load_checkpoint(d, kind, today)
    if cp is None:
        raise PagesError("no %s pull started for today; run pages.py start first" % kind)
    try:
        with open(path, encoding="utf-8") as f:
            obj = json.load(f)
    except (OSError, ValueError):
        raise PagesError("could not read that page file as JSON")
    rows, nt = parse_page(obj)
    h = hashlib.sha256(json.dumps({"rows": rows, "next_token": nt}, sort_keys=True,
                                  separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()
    if h in cp["page_hashes"]:
        return dict(_summary(cp), skipped=True)
    if cp["done"]:
        raise PagesError("today's %s pull is already done" % kind)
    _repair(d, kind, today, cp)
    if rows:
        with open(_rows_path(d, kind, today), "a", encoding="utf-8") as f:
            f.write("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
            f.flush()
            os.fsync(f.fileno())
    cp["pages"] += 1
    cp["rows"] += len(rows)
    cp["next_token"] = nt
    cp["page_hashes"].append(h)
    if nt is None:
        cp["done"] = True
        cp["finished_at"] = iso_et(now_et(now))
    write_json(_cp_path(d, kind, today), cp)
    return dict(_summary(cp), skipped=False)


def wait(attempt, reset=None, now_epoch=None):
    if attempt < 1:
        raise PagesError("ATTEMPT starts at 1")
    if reset is not None:
        now = time.time() if now_epoch is None else now_epoch
        secs = min(CAP_SECONDS, int(math.ceil(max(reset - now, 1))) + 2)
    else:
        secs = min(CAP_SECONDS, 60 * 2 ** (attempt - 1))
    out = {"wait_seconds": secs, "stop": attempt > MAX_ATTEMPTS}
    if out["stop"]:
        out["message"] = "X asked to slow down too many times; stop now and resume next run today"
    return out


def status(d, today):
    _check_day(today)
    return {k: load_checkpoint(d, k, today) for k in KINDS}


def _kept_followers(d, today):
    """The followers list and pulled-at time in today's existing snapshot, if it is whole."""
    try:
        s = read_json(os.path.join(d, today + ".json"))
        ok = (s["date"] == today and isinstance(s["followers"], list) and len(s["followers"]) == s["follower_count"]
              and isinstance(s["followers_pulled_at"], str))
        if ok:
            now_et(s["followers_pulled_at"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return s if ok else None


def assemble(d, today, now=None):
    _check_day(today)
    cps = {}
    kept = None          # today's followers list from an earlier assemble, if its checkpoint is gone
    for k in KINDS:
        cp = load_checkpoint(d, k, today)
        if cp is None and k == "followers":
            kept = _kept_followers(d, today)
            if kept is not None:
                continue
        if cp is None or not cp["done"]:
            raise PagesError("the %s pull is not finished for today" % k)
        cps[k] = cp
    followers_at = kept["followers_pulled_at"] if kept else cps["followers"]["finished_at"]
    fa, ga = now_et(followers_at), now_et(cps["following"]["finished_at"])
    if ga < fa:
        raise PagesError(ORDER_ERROR)
    lists = {}
    for k in KINDS:
        if k == "followers" and kept:
            lists[k] = kept["followers"]
            continue
        rows = _read_rows(d, k, today)
        if len(rows) < cps[k]["rows"]:
            raise PagesError("the rows file is shorter than the checkpoint; start the pull again")
        if len(rows) > cps[k]["rows"]:
            raise PagesError("the rows file is longer than the checkpoint; start the pull again")
        seen, out = set(), []
        for r in rows:
            if r["id"] not in seen:
                seen.add(r["id"])
                out.append(r)
        lists[k] = out
    snap = {"date": today, "fetched_at": cps["following"]["finished_at"],
            "followers_pulled_at": followers_at,
            "following_pulled_at": cps["following"]["finished_at"],
            "follower_count": len(lists["followers"]), "following_count": len(lists["following"]),
            "followers": lists["followers"], "following": lists["following"]}
    write_json(os.path.join(d, today + ".json"), snap)
    for k in KINDS:
        shutil.rmtree(folder(d, k, today), ignore_errors=True)
    root = os.path.join(d, "pages")
    if os.path.isdir(root) and not os.listdir(root):
        os.rmdir(root)
    return {"date": today, "follower_count": snap["follower_count"], "following_count": snap["following_count"]}


if __name__ == "__main__":
    a = sys.argv[1:]
    opts = {}
    for flag in ("--dir", "--now", "--reset", "--now-epoch"):
        if flag in a:
            k = a.index(flag); opts[flag] = a[k + 1]; del a[k:k + 2]
    d = opts.get("--dir", os.path.dirname(os.path.abspath(__file__)))
    now = opts.get("--now")
    if not a:
        fail("usage: pages.py start|add|wait|status|assemble ...")
    try:
        cmd = a[0]
        if cmd == "start":
            out = start(d, a[1], a[2], now)
        elif cmd == "add":
            out = add(d, a[1], a[2], a[3], now)
        elif cmd == "wait":
            out = wait(int(a[1]), float(opts["--reset"]) if "--reset" in opts else None,
                       float(opts["--now-epoch"]) if "--now-epoch" in opts else None)
        elif cmd == "status":
            out = status(d, a[1])
        elif cmd == "assemble":
            out = assemble(d, a[1], now)
        else:
            fail("unknown command")
        print(json.dumps(out, ensure_ascii=False))
    except (PagesError, ValueError, IndexError) as ex:
        fail(str(ex))
