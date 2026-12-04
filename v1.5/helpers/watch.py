#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""Per-owner watch list (watch.json in the owner's own state folder).

Only that owner's bot reads it and only the owner sees events, in their own daily message.
The file carries an "owner" handle. Every command needs --owner and refuses to touch a
file that belongs to someone else, so one user's list can't leak into another's run.

  watch.py init   --owner H [--dir D]        create an empty list for H
  watch.py add    --owner H HANDLE [--note T] [--today YYYY-MM-DD]
  watch.py remove --owner H HANDLE
  watch.py list   --owner H
An entry reports the day the watched account follows the owner (followed_owner_on), then
the day it unfollows after that (unfollowed_owner_on). Both dates set = done, no more checks.
Detection times (ET) are stored next to each date as *_at.
"""
import os, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import norm_handle, read_json, write_json, now_et, iso_et, fail
from datetime import date

FILE = "watch.json"
LEGACY = {"followed_eric_on": "followed_owner_on", "unfollowed_eric_on": "unfollowed_owner_on"}
ABOUT = ("Your personal watch list. Add or remove handles by asking Unfollow Karma in chat. "
         "For each entry, the daily check reports the day they follow you, then the day they "
         "unfollow after that.")


class WatchError(Exception):
    pass


def path(d):
    return os.path.join(d, FILE)


def load(d, owner):
    owner = norm_handle(owner)
    p = path(d)
    if not os.path.exists(p):
        raise WatchError("no watch list yet; run watch.py init --owner")
    w = read_json(p)
    if not str(w.get("owner") or "").strip():
        # the template ships blank; an empty list is claimed by the first owner to use it
        if w.get("watched"):
            raise WatchError("watch list has entries but no owner; refusing to read it")
        w["owner"] = owner
        save(d, w)
    if norm_handle(w.get("owner")) != owner:
        raise WatchError("this watch list belongs to a different owner; refusing to read it")
    for e in w.get("watched", []):
        for old, new in LEGACY.items():
            if old in e:
                e.setdefault(new, e.pop(old))
                e.pop(old, None)
    return w


def save(d, w):
    write_json(path(d), w)


def init(d, owner):
    owner = norm_handle(owner)
    if os.path.exists(path(d)):
        load(d, owner)   # claims a blank template file; refuses anyone else's
        return
    save(d, {"about": ABOUT, "owner": owner, "watched": []})


def add(d, owner, handle, note="", today=None):
    w = load(d, owner)
    h = norm_handle(handle)
    if h == norm_handle(owner):
        raise WatchError("can't watch the owner's own account")
    if any(norm_handle(e["handle"]) == h for e in w["watched"]):
        raise WatchError("already on the list")
    w["watched"].append({"handle": h, "added": today or date.today().isoformat(), "note": note,
                         "followed_owner_on": None, "followed_owner_at": None,
                         "unfollowed_owner_on": None, "unfollowed_owner_at": None})
    save(d, w)


def remove(d, owner, handle):
    w = load(d, owner)
    h = norm_handle(handle)
    n = len(w["watched"])
    w["watched"] = [e for e in w["watched"] if norm_handle(e["handle"]) != h]
    if len(w["watched"]) == n:
        raise WatchError("not on the list")
    save(d, w)


def update(d, owner, followers, today, now=None):
    """Apply today's followers list [{id, username}] to the owner's watch list.
    Returns events [{"handle","event":"followed"|"unfollowed","day","at","days_after"}].
    Dates and times are only set once; later runs never overwrite them."""
    w = load(d, owner)
    stamp = iso_et(now_et(now))
    by_id = {str(u["id"]): str(u["username"]).lower() for u in followers}
    names = set(by_id.values())
    events = []
    changed = False
    for e in w["watched"]:
        if e.get("followed_owner_on") and e.get("unfollowed_owner_on"):
            continue
        present = (norm_handle(e["handle"]) in names) or (e.get("id") is not None and str(e["id"]) in by_id)
        if not e.get("followed_owner_on"):
            if present:
                e["followed_owner_on"], e["followed_owner_at"] = today, stamp
                for uid, name in by_id.items():
                    if name == norm_handle(e["handle"]):
                        e["id"] = uid
                events.append({"handle": e["handle"], "event": "followed", "day": today, "at": stamp})
                changed = True
        elif not present:
            e["unfollowed_owner_on"], e["unfollowed_owner_at"] = today, stamp
            days = (date.fromisoformat(today) - date.fromisoformat(e["followed_owner_on"])).days
            events.append({"handle": e["handle"], "event": "unfollowed", "day": today, "at": stamp,
                           "days_after": days})
            changed = True
    if changed:
        save(d, w)
    return events


if __name__ == "__main__":
    a = sys.argv[1:]
    opts = {}
    for flag in ("--owner", "--dir", "--note", "--today"):
        if flag in a:
            k = a.index(flag); opts[flag] = a[k + 1]; del a[k:k + 2]
    d = opts.get("--dir", os.path.dirname(os.path.abspath(__file__)))
    if not a or "--owner" not in opts:
        fail("usage: watch.py init|add|remove|list --owner HANDLE ...")
    try:
        cmd, o = a[0], opts["--owner"]
        if cmd == "init":
            init(d, o)
        elif cmd == "add":
            add(d, o, a[1], opts.get("--note", ""), opts.get("--today"))
        elif cmd == "remove":
            remove(d, o, a[1])
        elif cmd == "list":
            import json
            print(json.dumps(load(d, o), indent=2))
            sys.exit(0)
        else:
            fail("unknown command")
        print('{"ok": true}')
    except (WatchError, ValueError, IndexError) as ex:
        fail(str(ex))
