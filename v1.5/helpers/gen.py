#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""Multi-day generations for big accounts: one full pull spread over several runs. No network.

State lives in DIR/gen/ (created only in multi-day mode):
  state.json    {mode: single|multi, current: gen_id|null, consecutive_rejections, resume_failures,
                first_multi_pending}
  probe.json    optional, never written here: {force_multi, page_budget, page_size}
  reported-unfollowers.json   written by daily.py report
  last-sent.json  {date, at}, written by gen.py sent; single-mode skip needs TODAY.json and this date == TODAY
  pending-report.json  {date, gen_id, attempts}, written by gen.py assemble before the snapshot, removed by
                gen.py sent DATE; a finished check whose message has not been sent yet
  history/      final meta.json of each finished or abandoned generation; pending-dropped.json (list)
  <gen_id>/     meta.json, LOCK, followers|following .rows.jsonl (one {"p","rows"} per page),
                followers|following .cursor.json {pages_done, rows_done, next_token, done, done_at,
                last_page_at, page_hashes}

  gen.py mode TODAY --followers N --following M     single or multi, skip, first_multi, pending_report/_dropped
  gen.py begin TODAY --followers N --following M    start or resume the generation, take the LOCK
                                                    (next: done_today when a small account is already done today)
  gen.py add LIST FILE                              save one page of a list (followers|following)
  gen.py rejected LIST                              X refused the stored token: start the check over
  gen.py failed LIST [--note TEXT]                  the first call on a resumed list failed for another reason
  gen.py end                                        close this run, release the LOCK
  gen.py assemble TODAY                             build DIR/TODAY.json once both lists are done
  gen.py sent DATE                                  note that DATE's message was sent (or skipped on a quiet day)
  gen.py told                                       the one-time second-check line was sent
  gen.py status

All commands accept --dir D and --now ISO, and print one JSON object.
"""
import hashlib, json, math, os, re, shutil, sys
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import DATE_RE, fail, iso_et, now_et, read_json, write_json
from pages import ORDER_ERROR, PagesError, _unwrap, parse_page

SINGLE_MAX_TOTAL_PAGES = 180
HYSTERESIS = 0.9
PAGE_BUDGET = 180
PAGE_SIZE = 1000
FRESH_FOLLOWS_MAX_PAGES = 50
FRESH_RESERVE = 5
LOCK_STALE_MINUTES = 45
STALE_EXTRA_DAYS = 3
PENDING_MAX_ATTEMPTS = 2
NOTE_MAX = 120
HISTORY_KEEP = 20
LISTS = ("followers", "following")
PENDING = "pending-report.json"
PENDING_DROPPED = "pending-dropped.json"

MSG_REJECTED_ONCE = "I had to start your full check over, so the next results will take a little longer."
MSG_REJECTED_TWICE = ("I couldn't carry your full check over from one run to the next twice in a row, so I started "
                      "it over again. Your account may be too big to finish this way. Running the check more often "
                      "each day would help.")
MSG_FAILED_ONCE = "I couldn't continue your full check this time. I'll try again on the next run."


class GenError(Exception):
    pass


# ---- paths and small helpers ----

def root(d):
    return os.path.join(d, "gen")


def gdir(d, gid):
    return os.path.join(root(d), gid)


def _check_day(day):
    if not DATE_RE.fullmatch(str(day)):
        raise GenError("TODAY must be YYYY-MM-DD")


def _check_list(lst):
    if lst not in LISTS:
        raise GenError("LIST must be followers or following")


def _count(v, name):
    try:
        n = int(v)
    except (TypeError, ValueError):
        raise GenError("--%s must be a whole number" % name)
    if n < 0:
        raise GenError("--%s must not be negative" % name)
    return n


def pages_for(n, size=PAGE_SIZE):
    return int(math.ceil(n / float(size))) if n > 0 else 0


def load_state(d):
    try:
        st = read_json(os.path.join(root(d), "state.json"))
    except (OSError, ValueError):
        st = None
    if not isinstance(st, dict):
        st = {}
    try:
        rej = int(st.get("consecutive_rejections") or 0)
    except (TypeError, ValueError):
        rej = 0
    try:
        fails = int(st.get("resume_failures") or 0)
    except (TypeError, ValueError):
        fails = 0
    return {"mode": "multi" if st.get("mode") == "multi" else "single", "current": st.get("current") or None,
            "consecutive_rejections": rej, "resume_failures": fails,
            "first_multi_pending": st.get("first_multi_pending") is True}


def save_state(d, st):
    os.makedirs(root(d), exist_ok=True)
    write_json(os.path.join(root(d), "state.json"), st)


def read_probe(d):
    try:
        p = read_json(os.path.join(root(d), "probe.json"))
    except (OSError, ValueError):
        return {}
    return p if isinstance(p, dict) else {}


def _pos_int(v, default):
    return v if isinstance(v, int) and not isinstance(v, bool) and v >= 1 else default


def load_meta(d, gid):
    try:
        m = read_json(os.path.join(gdir(d, gid), "meta.json"))
    except (OSError, ValueError):
        return None
    ok = isinstance(m, dict) and all(k in m for k in ("gen_id", "started_at", "page_budget", "page_size",
                                                      "size_at_start", "runs", "status"))
    return m if ok else None


def save_meta(d, meta):
    write_json(os.path.join(gdir(d, meta["gen_id"]), "meta.json"), meta)


def _cursor_path(d, gid, lst):
    return os.path.join(gdir(d, gid), lst + ".cursor.json")


def _rows_path(d, gid, lst):
    return os.path.join(gdir(d, gid), lst + ".rows.jsonl")


def new_cursor():
    return {"pages_done": 0, "rows_done": 0, "next_token": None, "done": False, "done_at": None,
            "last_page_at": None, "page_hashes": []}


def load_cursor(d, gid, lst):
    try:
        c = read_json(_cursor_path(d, gid, lst))
    except (OSError, ValueError):
        return None
    ok = isinstance(c, dict) and all(k in c for k in new_cursor())
    return c if ok else None


def _load_cursors(d, gid):
    cs = {k: load_cursor(d, gid, k) for k in LISTS}
    if any(v is None for v in cs.values()):
        raise GenError("the generation's cursor files are missing or unreadable; run gen.py begin")
    return cs


def _lock_path(d, gid):
    return os.path.join(gdir(d, gid), "LOCK")


def _release_lock(d, gid):
    try:
        os.unlink(_lock_path(d, gid))
    except OSError:
        pass


def _lock_is_fresh(d, gid, now):
    try:
        with open(_lock_path(d, gid), encoding="utf-8") as f:
            started = now_et(f.read().strip())
    except (OSError, ValueError):
        return False
    return now - started < timedelta(minutes=LOCK_STALE_MINUTES)


def _save_history(d, gid):
    """Keep the generation's final meta.json under gen/history/ (newest 20 files)."""
    try:
        m = read_json(os.path.join(gdir(d, gid), "meta.json"))
    except (OSError, ValueError):
        return
    if not isinstance(m, dict):
        return
    h = os.path.join(root(d), "history")
    os.makedirs(h, exist_ok=True)
    write_json(os.path.join(h, gid + ".json"), m)
    files = sorted((os.path.getmtime(os.path.join(h, n)), n) for n in os.listdir(h)
                   if n.endswith(".json") and n != PENDING_DROPPED)
    for _, n in files[:-HISTORY_KEEP]:
        try:
            os.unlink(os.path.join(h, n))
        except OSError:
            pass


def _discard(d, gid):
    _save_history(d, gid)
    shutil.rmtree(gdir(d, gid), ignore_errors=True)


def _abandon(d, gid, reason):
    """Mark the generation abandoned (when its meta can be read), then discard it."""
    meta = load_meta(d, gid)
    if meta is not None:
        meta["status"], meta["abandon_reason"] = "abandoned", reason
        save_meta(d, meta)
    _discard(d, gid)


def expected_pages(meta):
    ps = meta["page_size"]
    s = meta["size_at_start"]
    return pages_for(s["followers"], ps) + pages_for(s["following"], ps)


def _too_old(meta, now):
    days = int(math.ceil(expected_pages(meta) / float(meta["page_budget"]))) + 1     # one run a day
    return now - now_et(meta["started_at"]) > timedelta(days=days + STALE_EXTRA_DAYS)


def _inflight(d, st):
    meta = load_meta(d, st["current"]) if st["current"] else None
    return meta is not None and meta["status"] == "in_progress"


def _current(d, st):
    """(meta, cursors) of the current generation, or an error."""
    meta = load_meta(d, st["current"]) if st["current"] else None
    if meta is None or meta["status"] != "in_progress":
        raise GenError("no generation is in progress; run gen.py begin first")
    return meta, _load_cursors(d, meta["gen_id"])


# ---- sent / mode ----

def _sent_on(d):
    """The date in gen/last-sent.json, or None when it is missing or unreadable."""
    try:
        s = read_json(os.path.join(root(d), "last-sent.json"))
    except (OSError, ValueError):
        return None
    return s.get("date") if isinstance(s, dict) else None


def _pending_path(d):
    return os.path.join(root(d), PENDING)


def _read_pending(d):
    """The pending report marker {date, gen_id, attempts}, or None. A marker that cannot be read, or whose
    snapshot was never written (assemble died before it), is removed: nothing is waiting to be sent."""
    try:
        pr = read_json(_pending_path(d))
    except (OSError, ValueError):
        pr = None
    ok = isinstance(pr, dict) and DATE_RE.fullmatch(str(pr.get("date"))) and \
        os.path.exists(os.path.join(d, pr["date"] + ".json"))
    if not ok:
        try:
            os.unlink(_pending_path(d))
        except OSError:
            pass
        return None
    return pr


def _clear_pending(d):
    try:
        os.unlink(_pending_path(d))
    except OSError:
        pass


def _record_dropped(d, pr, stamp):
    h = os.path.join(root(d), "history")
    os.makedirs(h, exist_ok=True)
    p = os.path.join(h, PENDING_DROPPED)
    try:
        rows = read_json(p)
    except (OSError, ValueError):
        rows = []
    rows = rows if isinstance(rows, list) else []
    rows.append({"date": pr["date"], "gen_id": pr.get("gen_id"), "dropped_at": iso_et(stamp)})
    write_json(p, rows)


def sent(d, today, now=None):
    _check_day(today)
    os.makedirs(root(d), exist_ok=True)
    write_json(os.path.join(root(d), "last-sent.json"), {"date": today, "at": iso_et(now_et(now))})
    try:
        pr = read_json(_pending_path(d))
    except (OSError, ValueError):
        pr = None
    if isinstance(pr, dict) and pr.get("date") == today:
        _clear_pending(d)
    return {"date": today}


def told(d):
    st = load_state(d)
    if st["first_multi_pending"]:
        st["first_multi_pending"] = False
        save_state(d, st)
    return {"told": True}


def _has_dated_snapshot(d):
    try:
        names = os.listdir(d)
    except OSError:
        return False
    return any(n.endswith(".json") and DATE_RE.fullmatch(n[:-5]) for n in names)


def mode(d, today, followers, following, now=None):
    _check_day(today)
    stamp = now_et(now)
    st = load_state(d)
    fp = pages_for(following)
    tp = pages_for(followers) + fp
    over = tp > SINGLE_MAX_TOTAL_PAGES
    if _inflight(d, st) or read_probe(d).get("force_multi") is True or over:
        m = "multi"
    elif st["mode"] == "multi":
        m = "single" if tp < HYSTERESIS * SINGLE_MAX_TOTAL_PAGES else "multi"
    else:
        m = "single"
    if m != st["mode"]:
        # only an account that grew into multi mode is offered the second daily check
        st["first_multi_pending"] = m == "multi" and _has_dated_snapshot(d)
        st["mode"] = m
        save_state(d, st)
    first_multi = m == "multi" and st["first_multi_pending"]
    pending, dropped = None, None
    pr = _read_pending(d)
    if pr is not None:
        attempts = _count_attempts(pr) + 1
        if attempts > PENDING_MAX_ATTEMPTS:
            _record_dropped(d, pr, stamp)
            _clear_pending(d)
            dropped = pr["date"]
        else:
            write_json(_pending_path(d), dict(pr, attempts=attempts))
            pending = pr["date"]
    skip = m == "single" and pending is None and os.path.exists(os.path.join(d, today + ".json")) \
        and _sent_on(d) == today
    return {"mode": m, "total_pages": tp, "following_pages": fp, "skip": skip, "first_multi": first_multi,
            "pending_report": pending, "pending_dropped": dropped}


def _count_attempts(pr):
    n = pr.get("attempts")
    return n if isinstance(n, int) and not isinstance(n, bool) and n >= 0 else 0


# ---- begin ----

def _repair_rows(d, gid, lst, cur):
    """Cut rows.jsonl back to pages_done. False when the file does not match the cursor."""
    p = _rows_path(d, gid, lst)
    pages = rows = offset = 0
    try:
        with open(p, "rb") as f:
            for line in f:
                try:
                    o = json.loads(line)
                    n = len(o["rows"])
                    page = o["p"]
                except (ValueError, KeyError, TypeError):
                    break
                if not line.endswith(b"\n") or page != pages + 1 or page > cur["pages_done"]:
                    break
                pages, rows, offset = page, rows + n, offset + len(line)
        size = os.path.getsize(p)
    except OSError:
        size = 0
    if pages != cur["pages_done"] or rows != cur["rows_done"]:
        return False
    if size > offset:
        with open(p, "r+b") as f:
            f.truncate(offset)
    return True


def _new_generation(d, today, stamp, followers, following, probe):
    gid = "%s-%s" % (today, os.urandom(2).hex())
    os.makedirs(gdir(d, gid))
    meta = {"gen_id": gid, "started_at": iso_et(stamp),
            "page_budget": _pos_int(probe.get("page_budget"), PAGE_BUDGET),
            "page_size": _pos_int(probe.get("page_size"), PAGE_SIZE),
            "size_at_start": {"followers": followers, "following": following},
            "runs": [], "status": "in_progress", "abandon_reason": None, "cursor_evidence": [],
            "completed_at": None}
    save_meta(d, meta)
    for k in LISTS:
        write_json(_cursor_path(d, gid, k), new_cursor())
    return meta


def _next_list(cursors):
    for k in LISTS:
        if not cursors[k]["done"]:
            return k
    return "assemble"


def _done_today(d, st, today, followers, following):
    """{"next": "done_today", ...} when today's multi snapshot is already there, nothing is in progress and the
    account now fits in one run (the hysteresis band): a second run the same day has nothing left to do."""
    if _inflight(d, st):
        return None
    try:
        snap = read_json(os.path.join(d, today + ".json"))
    except (OSError, ValueError):
        return None
    if not isinstance(snap, dict) or not isinstance(snap.get("gen"), dict):
        return None
    probe = read_probe(d)
    budget, size = _pos_int(probe.get("page_budget"), PAGE_BUDGET), _pos_int(probe.get("page_size"), PAGE_SIZE)
    if pages_for(followers, size) + pages_for(following, size) > budget:
        return None
    return {"gen_id": None, "next": "done_today", "next_token": None, "budget_left": budget, "page_size": size,
            "resumed": False, "list_pages_done": 0}


def begin(d, today, followers, following, now=None):
    _check_day(today)
    stamp = now_et(now)
    st = load_state(d)
    if st["mode"] != "multi":
        raise GenError("this account is not in multi-day mode; run gen.py mode first")
    pr = _read_pending(d)
    if pr is not None:
        raise GenError("a finished check still has to be reported first: %s" % pr["date"])
    cur = st["current"]
    done = _done_today(d, st, today, followers, following)
    if done is not None:
        return done
    if cur and _lock_is_fresh(d, cur, stamp):
        raise GenError("another run is still working")
    shutil.rmtree(os.path.join(d, "pages"), ignore_errors=True)
    os.makedirs(root(d), exist_ok=True)
    for n in os.listdir(root(d)):
        p = os.path.join(root(d), n)
        if os.path.isdir(p) and n not in (cur, "history"):
            shutil.rmtree(p, ignore_errors=True)
    meta = None
    if cur:
        meta = load_meta(d, cur)
        cursors = {k: load_cursor(d, cur, k) for k in LISTS}
        reason = None
        if meta is None or meta["status"] != "in_progress" or any(v is None for v in cursors.values()):
            reason = "generation files missing or unreadable"
        elif _too_old(meta, stamp):
            reason = "too_old"
        elif not all(_repair_rows(d, cur, k, cursors[k]) for k in LISTS):
            reason = "rows file did not match"
        if reason:
            meta = None
            _abandon(d, cur, reason)
            st["current"] = None
    if meta is None:
        meta = _new_generation(d, today, stamp, followers, following, read_probe(d))
        st["current"] = meta["gen_id"]
        st["resume_failures"] = 0
    meta["size_latest"] = {"followers": followers, "following": following}
    gid = meta["gen_id"]
    cursors = _load_cursors(d, gid)
    with open(_lock_path(d, gid), "w", encoding="utf-8") as f:
        f.write(iso_et(stamp))
    meta["runs"].append({"start": iso_et(stamp), "end": None, "pages": 0})
    save_meta(d, meta)
    save_state(d, st)
    nxt = _next_list(cursors)
    lc = cursors["following" if nxt == "assemble" else nxt]
    return {"gen_id": gid, "next": nxt, "next_token": lc["next_token"], "budget_left": meta["page_budget"],
            "page_size": meta["page_size"], "resumed": lc["pages_done"] > 0 and lc["next_token"] is not None,
            "list_pages_done": lc["pages_done"]}


# ---- add ----

def _following_rows(obj):
    rows, nt = parse_page(obj)
    for r, u in zip(rows, _unwrap(obj).get("data") or []):
        cs = u.get("connection_status")
        r["followed_by"] = ("followed_by" in cs) if isinstance(cs, list) else None
    return rows, nt


def _decide(meta, cursors, run, finished):
    """-> (next, reason, budget_left)"""
    left = meta["page_budget"] - run["pages"]
    if cursors["following"]["done"]:
        return "assemble", None, left
    if left <= 0:
        return "stop", "budget", left
    if cursors["followers"]["done"]:
        if finished == "followers":
            exp = pages_for(meta["size_at_start"]["following"], meta["page_size"])
            if exp <= FRESH_FOLLOWS_MAX_PAGES and left < exp + FRESH_RESERVE:
                return "stop", "fresh_follows_next_run", left
            return "following", None, left
        return "following", None, left
    return "followers", None, left


def _add_out(lst, c, nxt, reason, left, skipped):
    return {"list": lst, "pages": c["pages_done"], "rows": c["rows_done"], "next_token": c["next_token"],
            "done": c["done"], "budget_left": left, "next": nxt, "reason": reason, "skipped": skipped}


def add(d, lst, path, now=None):
    _check_list(lst)
    stamp = now_et(now)
    st = load_state(d)
    meta, cursors = _current(d, st)
    gid = meta["gen_id"]
    expect = _next_list(cursors)
    if lst != expect:
        raise GenError("%s is not the next list to pull (next is %s)" % (lst, expect))
    if not meta["runs"]:
        raise GenError("no run is open; run gen.py begin first")
    run = meta["runs"][-1]
    if run["pages"] >= meta["page_budget"]:
        raise GenError("this run already read its %d pages; run gen.py end" % run["pages"])
    try:
        with open(path, encoding="utf-8") as f:
            obj = json.load(f)
    except (OSError, ValueError):
        raise GenError("could not read that page file as JSON")
    rows, nt = _following_rows(obj) if lst == "following" else parse_page(obj)
    h = hashlib.sha256(json.dumps({"rows": rows, "next_token": nt}, sort_keys=True, separators=(",", ":"),
                                  ensure_ascii=False).encode("utf-8")).hexdigest()
    c = cursors[lst]
    if h in c["page_hashes"]:
        nxt, reason, left = _decide(meta, cursors, run, None)
        return _add_out(lst, c, nxt, reason, left, True)
    if run["pages"] == 0 and c["pages_done"] > 0 and c["next_token"] is not None:
        age = None
        if c["last_page_at"]:
            age = round((stamp - now_et(c["last_page_at"])).total_seconds() / 3600.0, 2)
        meta["cursor_evidence"].append({"list": lst, "token_age_hours": age, "accepted": True})
        if st["resume_failures"]:
            st["resume_failures"] = 0
            save_state(d, st)
    with open(_rows_path(d, gid, lst), "a", encoding="utf-8") as f:
        f.write(json.dumps({"p": c["pages_done"] + 1, "rows": rows}, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    c["pages_done"] += 1
    c["rows_done"] += len(rows)
    c["next_token"] = nt
    c["page_hashes"].append(h)
    c["last_page_at"] = iso_et(stamp)
    if nt is None:
        c["done"] = True
        c["done_at"] = iso_et(stamp)
    write_json(_cursor_path(d, gid, lst), c)
    run["pages"] += 1
    save_meta(d, meta)
    nxt, reason, left = _decide(meta, cursors, run, lst if c["done"] else None)
    return _add_out(lst, c, nxt, reason, left, False)


# ---- rejected / end ----

def _token_age(d, meta, lst, stamp):
    c = load_cursor(d, meta["gen_id"], lst)
    if c and c["last_page_at"]:
        return round((stamp - now_et(c["last_page_at"])).total_seconds() / 3600.0, 2)
    return None


def rejected(d, lst, now=None):
    _check_list(lst)
    stamp = now_et(now)
    st = load_state(d)
    meta = load_meta(d, st["current"]) if st["current"] else None
    if meta is None:
        raise GenError("no generation is in progress")
    meta["cursor_evidence"].append({"list": lst, "token_age_hours": _token_age(d, meta, lst, stamp),
                                    "accepted": False})
    meta["status"] = "abandoned"
    meta["abandon_reason"] = "cursor_rejected"
    save_meta(d, meta)
    _release_lock(d, meta["gen_id"])
    _discard(d, meta["gen_id"])
    st["current"] = None
    st["consecutive_rejections"] += 1
    st["resume_failures"] = 0
    save_state(d, st)
    n = st["consecutive_rejections"]
    return {"abandoned": True, "consecutive_rejections": n,
            "message": MSG_REJECTED_TWICE if n >= 2 else MSG_REJECTED_ONCE}


def _clean_note(text):
    """First 120 characters of the error text, with anything that looks like a token or key hidden.
    The text is split on whitespace, and every character outside letters and digits is dropped from each word,
    so a token split by +, /, =, - or _ stays one word. A word is then replaced by "[redacted]" if it has 16 or
    more characters, mixes letters and digits, or has an uppercase letter after a lowercase one. Plain words,
    ALL-CAPS words and pure numbers stay. Repeated "[redacted]" words are folded into one."""
    words = []
    for w in (re.sub(r"[^A-Za-z0-9]", "", x) for x in str(text or "").split()):
        if not w:
            continue
        if (len(w) >= 16 or (re.search(r"[A-Za-z]", w) and re.search(r"[0-9]", w))
                or re.search(r"[a-z][A-Z]", w)):
            w = "[redacted]"
        if not (w == "[redacted]" and words and words[-1] == w):
            words.append(w)
    return " ".join(words).strip()[:NOTE_MAX]


def failed(d, lst, note=None, now=None):
    """The first call of this run on a resumed list failed, but not clearly because the stored token is bad.
    The second failure in a row is treated like a refused token."""
    _check_list(lst)
    stamp = now_et(now)
    st = load_state(d)
    meta = load_meta(d, st["current"]) if st["current"] else None
    if meta is None:
        raise GenError("no generation is in progress")
    meta["cursor_evidence"].append({"list": lst, "token_age_hours": _token_age(d, meta, lst, stamp),
                                    "accepted": None, "note": _clean_note(note)})
    st["resume_failures"] += 1
    n = st["resume_failures"]
    if n >= 2:
        save_meta(d, meta)
        out = rejected(d, lst, now)
        return {"resume_failures": n, "rejected": True, "message": out["message"]}
    if meta["runs"] and meta["runs"][-1]["end"] is None:
        meta["runs"][-1]["end"] = iso_et(stamp)
    save_meta(d, meta)
    _release_lock(d, meta["gen_id"])
    save_state(d, st)
    return {"resume_failures": n, "rejected": False, "message": MSG_FAILED_ONCE}


def end(d, now=None):
    stamp = now_et(now)
    st = load_state(d)
    meta = load_meta(d, st["current"]) if st["current"] else None
    if meta is None:
        return {"gen_id": None}
    gid = meta["gen_id"]
    if meta["runs"] and meta["runs"][-1]["end"] is None:
        meta["runs"][-1]["end"] = iso_et(stamp)
    save_meta(d, meta)
    _release_lock(d, gid)
    cs = {k: load_cursor(d, gid, k) or new_cursor() for k in LISTS}
    done = cs["followers"]["pages_done"] + cs["following"]["pages_done"]
    total = expected_pages(meta)
    return {"gen_id": gid, "followers_pages_done": cs["followers"]["pages_done"],
            "following_pages_done": cs["following"]["pages_done"], "expected_pages": total,
            "runs": len(meta["runs"]),
            "progress_message": "Still working on your full check: about %d of about %d pages read over %d run%s. "
                                "I'll send the results when it's done."
                                % (done, total, len(meta["runs"]), "" if len(meta["runs"]) == 1 else "s")}


# ---- assemble ----

def _read_list(d, gid, lst):
    """De-duplicated rows of one list, read line by line (first occurrence wins)."""
    seen, out = set(), []
    with open(_rows_path(d, gid, lst), encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            for r in json.loads(line)["rows"]:
                if r["id"] not in seen:
                    seen.add(r["id"])
                    out.append(r)
    return out


def assemble(d, today, now=None):
    _check_day(today)
    stamp = now_et(now)
    st = load_state(d)
    meta, cursors = _current(d, st)
    gid = meta["gen_id"]
    for k in LISTS:
        if not cursors[k]["done"]:
            raise GenError("the %s list is not finished yet" % k)
    fa, ga = now_et(cursors["followers"]["done_at"]), now_et(cursors["following"]["done_at"])
    if ga < fa:
        raise GenError(ORDER_ERROR)
    snap_path = os.path.join(d, today + ".json")
    if os.path.exists(snap_path):
        return {"deferred": True}
    followers = _read_list(d, gid, "followers")
    following = _read_list(d, gid, "following")
    started = now_et(meta["started_at"])
    latest = meta.get("size_latest") or meta["size_at_start"]
    count_check = {"public_followers": latest["followers"], "follower_rows": len(followers),
                   "diff": len(followers) - latest["followers"]}
    snap = {"date": today, "fetched_at": cursors["following"]["done_at"],
            "followers_pulled_at": cursors["followers"]["done_at"],
            "following_pulled_at": cursors["following"]["done_at"],
            "follower_count": len(followers), "following_count": len(following),
            "followers": followers, "following": following,
            "gen": {"id": gid, "started_at": meta["started_at"], "completed_at": iso_et(stamp),
                    "runs": len(meta["runs"]), "days": (stamp.date() - started.date()).days + 1,
                    "following_as_of": ga.date().isoformat(), "count_check": count_check}}
    # the marker goes first: if this run dies before the message is sent, the next run reports this snapshot
    write_json(_pending_path(d), {"date": today, "gen_id": gid, "attempts": 0})
    write_json(snap_path, snap)
    out = {"date": today, "follower_count": len(followers), "following_count": len(following), "deferred": False,
           "count_check": count_check}
    del followers, following, snap
    meta["status"] = "complete"
    meta["completed_at"] = iso_et(stamp)
    meta["count_check"] = count_check
    save_meta(d, meta)
    _release_lock(d, gid)
    _discard(d, gid)
    st["current"] = None
    st["consecutive_rejections"] = 0
    st["resume_failures"] = 0
    save_state(d, st)
    return out


def status(d):
    st = load_state(d)
    out = {"mode": st["mode"], "current": st["current"], "consecutive_rejections": st["consecutive_rejections"],
           "resume_failures": st["resume_failures"]}
    meta = load_meta(d, st["current"]) if st["current"] else None
    if meta is not None:
        out["meta"] = meta
        out["cursors"] = {k: {x: v for x, v in (load_cursor(d, meta["gen_id"], k) or {}).items()
                              if x != "page_hashes"} for k in LISTS}
        out["locked"] = os.path.exists(_lock_path(d, meta["gen_id"]))
    return out


if __name__ == "__main__":
    a = sys.argv[1:]
    opts = {}
    for flag in ("--dir", "--now", "--followers", "--following", "--note"):
        if flag in a:
            k = a.index(flag)
            if k + 1 >= len(a):
                fail(flag + " needs a value")
            opts[flag] = a[k + 1]; del a[k:k + 2]
    d = opts.get("--dir", os.path.dirname(os.path.abspath(__file__)))
    now = opts.get("--now")
    if not a:
        fail("usage: gen.py mode|begin|add|rejected|failed|end|assemble|sent|told|status ...")
    try:
        cmd = a[0]
        if cmd in ("mode", "begin"):
            if "--followers" not in opts or "--following" not in opts:
                fail("--followers and --following are required")
            n, m = _count(opts["--followers"], "followers"), _count(opts["--following"], "following")
            out = (mode if cmd == "mode" else begin)(d, a[1], n, m, now)
        elif cmd == "sent":
            out = sent(d, a[1], now)
        elif cmd == "add":
            out = add(d, a[1], a[2], now)
        elif cmd == "rejected":
            out = rejected(d, a[1], now)
        elif cmd == "failed":
            out = failed(d, a[1], opts.get("--note"), now)
        elif cmd == "told":
            out = told(d)
        elif cmd == "end":
            out = end(d, now)
        elif cmd == "assemble":
            out = assemble(d, a[1], now)
        elif cmd == "status":
            out = status(d)
        else:
            fail("unknown command")
        print(json.dumps(out, ensure_ascii=False))
    except (GenError, PagesError, ValueError, IndexError) as ex:
        fail(str(ex))
