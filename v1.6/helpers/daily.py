#!/usr/bin/env python3
# Unfollow Karma helpers v1.5
"""Daily run helper: validates the pulls, works out the changes, writes the logs, builds the message.

The agent pulls the lists (X tools) and saves today's snapshot. These commands do the rest:

  daily.py now                       print the current time in ET (ISO), for the *_pulled_at fields
  daily.py prepare TODAY [--recheck R.json]   validate + print JSON: unfollowers, new follows, handles needing counts
  daily.py report  TODAY --owner H [--metrics M.json] [--recheck R.json]
                                     validate again, write logs, print {"quiet": bool, "message": str}

Common flags: --dir DIR (state folder, default: this file's folder), --fallback-dir DIR (older
followers-only snapshots), --now ISO (tests only), --max-age MINUTES (default 60).

Snapshot (DIR/TODAY.json): {date, fetched_at, followers_pulled_at, following_pulled_at,
  follower_count, following_count, followers[{id,username,name}], following[{id,username,name}]}
Ordering rule enforced here: the followers pull comes first and the FULL following list is pulled
fresh afterwards, on the same ET day, and no more than --max-age minutes before this command runs.
M.json: [{"username","followers","following"}] public counts for new follows and for unfollowers.
R.json (multi-day snapshots only, else ignored): [{"id","username"?,"followed_by": true|false|null}], a fresh
look at the accounts prepare listed in recheck_needed. The helpers never call X; the routine writes it.
A snapshot with a "gen" dict comes from gen.py (big accounts, several runs). For those the
following-pulled-today and --max-age checks are skipped, and prepare/report use the follows-you
flag (followed_by) on the following rows; see SPEC-v1.5.md.
"""
import csv, json, os, sys, tempfile
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common, new_follows, quick_unfollow, watch
from common import fmt_detection, fmt_day, handle_link, now_et, iso_et, read_json, fail

MAX_NEW_FOLLOWS = 50          # more than this at once looks like an incomplete earlier pull
TOP_NEW_FOLLOWS = 5           # show this many new follows in the daily message; the rest stay in the CSV
MAX_UNFOLLOWER_LINES = 20     # more unfollower lines than this go to unfollowers-TODAY.csv
MAX_TAP_LINKS = 20            # same cap for the tap-link section
SKEW = timedelta(minutes=5)
RATIOS = "unfollower-ratios.csv"
LIST_FIELDS = ["date", "handle", "still_follows", "quick_unfollow", "days_after_follow_back", "link"]
DROPPED = "dropped-unfollowers.csv"
DROPPED_FIELDS = ["date", "handle", "reason"]
DROPPED_REASON = "still follows you on the follows list"
DROPPED_REASON_FRESH = "still follows you on a fresh check"
REPORTED = os.path.join("gen", "reported-unfollowers.json")
CARRIED = os.path.join("gen", "carried-followers.json")
MAX_BACK_LINES = 20
MULTI_MAX_UNFOLLOWER_LOOKUPS = 100     # multi mode: at most this many unfollowers get a counts lookup
NOT_CONFIRMED = " (not yet confirmed)"
SUSPENDED_NOTE = " (X suspended this account, so it didn't necessarily unfollow you)"
RATIO_FIELDS = ["date", "handle", "followers", "following", "quick_unfollow"]


class RunError(Exception):
    pass


def is_multi(snap):
    return isinstance(snap.get("gen"), dict)


def check_snapshot(state, today, now, max_age=60):
    p = os.path.join(state, today + ".json")
    if not os.path.exists(p):
        raise RunError("today's snapshot is missing; pull followers and the fresh following list first")
    s = read_json(p)
    for k in ("followers", "following", "follower_count", "following_count",
              "followers_pulled_at", "following_pulled_at"):
        if k not in s:
            raise RunError("snapshot is missing %s" % k)
    if s.get("date") != today:
        raise RunError("snapshot date does not match today")
    if len(s["followers"]) != s["follower_count"] or len(s["following"]) != s["following_count"]:
        raise RunError("a list looks incomplete (count does not match the list length); pull it again")
    fa, ga = now_et(s["followers_pulled_at"]), now_et(s["following_pulled_at"])
    multi = is_multi(s)
    if ga < fa:
        raise RunError("the following list was pulled before the followers list; pull the following list fresh, right before the report")
    if not multi and ga.date().isoformat() != today:
        raise RunError("the following list was not pulled today (ET); pull it again")
    if ga > now + SKEW:
        raise RunError("following_pulled_at is in the future")
    if not multi and now - ga > timedelta(minutes=max_age):
        raise RunError("the following list is older than %d minutes; pull it fresh right before the report" % max_age)
    return s


def previous_followers(state, today, fallback=None):
    s = common.latest_snapshot(state, "followers", before=today)
    if s is None and fallback:
        s = common.latest_snapshot(fallback, "followers", before=today)
    return s if s else (None, None)


def recheck_map(recheck):
    """{id: True | False | None} from a re-check list of {"id", "username"?, "followed_by"}. Ids are compared as
    strings. Anything that is not exactly true or false counts as no answer and is ignored when another row for
    the same id has an answer. If one id has both a true and a false row, the answer is None (not confirmed,
    not dropped)."""
    if recheck is None:
        return {}
    if recheck is BAD_RECHECK:
        raise ValueError("the re-check file is missing or not valid JSON")
    if not isinstance(recheck, list) or not all(isinstance(r, dict) and "id" in r for r in recheck):
        raise ValueError("the re-check file must be a list of {id, followed_by} rows")
    seen = {}
    for r in recheck:
        v = r.get("followed_by")
        seen.setdefault(str(r["id"]), set())
        if isinstance(v, bool):
            seen[str(r["id"])].add(v)
    return {k: (next(iter(v)) if len(v) == 1 else None) for k, v in seen.items()}


BAD_RECHECK = object()     # the CLI could not read the re-check file
RECHECK_WARNING = ("I couldn't use the fresh follows-you check this time, so anyone I couldn't confirm is "
                   "marked not yet confirmed.")


CARRIED_WRITE_WARNING = "carried file ignored: cannot write"
CARRIED_WRITE_NOTE = ("I couldn't save the list of people I left off because they still follow you, so a later "
                      "check might miss someone who leaves after this.")
CARRIED_NOTE = ("I couldn't use the saved list of people I had already left off because they still follow you, "
                "so this check might have missed someone who left after that.")


def load_recheck(path):
    """The re-check rows from a file the flag named. A missing file, bad JSON or JSON that is not a list (null
    included) is BAD_RECHECK; None is only for a flag that was not given (the CLI does not call this then)."""
    try:
        r = read_json(path)
    except (OSError, ValueError):
        return BAD_RECHECK
    return r if isinstance(r, list) else BAD_RECHECK


def _carried_rows(r):
    """Validated [{id, username}] from a list of carried items; ValueError if the shape is wrong."""
    if not isinstance(r, list):
        raise ValueError("carried is not a list")
    out = []
    for x in r:
        if not isinstance(x, dict) or "id" not in x:
            raise ValueError("bad carried item")
        name = x.get("username", x.get("handle"))
        if name is None:
            raise ValueError("bad carried item")
        out.append({"id": str(x["id"]), "username": str(name)})
    return out


def carry_input(state, today, prev_date, prev_gen=None, today_gen=None):
    """(rows, warning): the people the last run dropped, to put back into the previous snapshot's followers. The
    file counts only if it belongs to the baseline being compared: written on `prev_date` (its `carried`), or
    written today by a run being repeated (its `previous`). A string `gen_id` must also equal the gen id of the
    snapshot it was written from (prev_gen, or today_gen for a repeat) when that snapshot has one. A missing file is no warning; an unreadable,
    malformed or non-matching one is not applied and gives a warning."""
    try:
        r = read_json(os.path.join(state, CARRIED))
    except FileNotFoundError:
        return [], None
    except (OSError, ValueError):
        return [], "carried file ignored: unreadable"
    try:
        if not isinstance(r, dict) or not isinstance(r.get("date"), str):
            raise ValueError("bad file")
        rows = _carried_rows(r["carried"])
        prev_rows = _carried_rows(r["previous"]) if r["date"] == today else []
        base = r.get("baseline", r["date"])
        if not isinstance(base, str):
            raise ValueError("bad baseline")
        gid = r.get("gen_id")
        if gid is not None and not isinstance(gid, str):
            raise ValueError("bad gen_id")
    except (KeyError, ValueError, TypeError, AttributeError):
        return [], "carried file ignored: malformed"
    if r["date"] == today and base == today:
        if gid is None or today_gen is None or gid == today_gen:
            rw = r.get("read_warning")      # a bad file an earlier prepare today replaced: still tell the owner
            return prev_rows, rw if isinstance(rw, str) and rw else None
    elif r["date"] == prev_date and base == prev_date:
        if gid is None or prev_gen is None or gid == prev_gen:
            return rows, None
    return [], ("carried file ignored: does not match the baseline" if rows or prev_rows else None)



def _has_today_file(state, today):
    """True when the carry file is already dated today (an incomplete write must leave it alone)."""
    try:
        r = read_json(os.path.join(state, CARRIED))
    except (OSError, ValueError):
        return False
    return isinstance(r, dict) and r.get("date") == today


def write_carried(state, today, dropped, previous, gen_id=None, read_warning=None):
    """Replace gen/carried-followers.json with this run's dropped set (the next baseline gets them back).
    `previous` is the set this run read as input; a repeated same-day run keeps it. Returns a warning when the
    file cannot be written (a directory in the way, an unwritable folder), else None; never raises.
    `read_warning` is kept on the file so a later call today (report) can still say the saved list could not
    be read."""
    seen, carried = set(), []
    for x in dropped:
        if x["id"] not in seen:
            seen.add(x["id"])
            carried.append({"id": x["id"], "username": x["handle"]})
    try:
        os.makedirs(os.path.join(state, "gen"), exist_ok=True)
        common.write_json(os.path.join(state, CARRIED),
                          {"date": today, "baseline": today, "gen_id": gen_id, "carried": carried,
                           "previous": previous, **({"read_warning": read_warning} if read_warning else {})})
    except OSError:
        return CARRIED_WRITE_WARNING
    return None


def _warn(msg):
    sys.stderr.write(msg + "\n")


def prepare(state, today, now, fallback=None, max_age=60, recheck=None, force_carry=False):
    """force_carry (report): write snapshot-True drops even without a re-check list, but never shrink today's file."""
    snap = check_snapshot(state, today, now, max_age)
    prev_date, prev = previous_followers(state, today, fallback)
    multi = is_multi(snap)
    carry_in, carried_warning, recheck_warning = [], None, None
    if multi:
        try:
            recheck_map(recheck)
        except ValueError:      # a bad re-check file: carry on as if there were none, and say so
            recheck, recheck_warning = None, RECHECK_WARNING
            _warn(recheck_warning)
        if prev is not None:
            carry_in, carried_warning = carry_input(state, today, prev_date, (prev.get("gen") or {}).get("id"),
                                                    snap["gen"].get("id"))
            if carried_warning:
                _warn(carried_warning)
    if multi and prev is not None:      # people the last run dropped still count as followers for this comparison
        have = {str(u["id"]) for u in prev["followers"]}
        extra = [c for c in carry_in if c["id"] not in have]
        prev = dict(prev, followers=list(prev["followers"]) + extra)
    following_ids = {str(u["id"]) for u in snap["following"]}
    followed_by = {str(u["id"]): u.get("followed_by") for u in snap["following"]} if multi else {}
    qsnaps = quick_unfollow.load_following(state, today)
    unfollowers, dropped = [], []
    fresh = recheck_map(recheck) if multi else {}
    false_flag = set()
    today_ids = {str(u["id"]) for u in snap["followers"]}
    if prev is not None:
        for u in prev["followers"]:
            if str(u["id"]) not in today_ids:
                uid = str(u["id"])
                confirmed = None
                if multi:
                    if uid in followed_by and followed_by[uid] is True:
                        dropped.append({"id": uid, "handle": u["username"]})
                        continue
                    if uid in followed_by and followed_by[uid] is False:
                        false_flag.add(uid)     # one saved read says they left: not confirmed until a fresh read agrees
                    confirmed = False
                q = quick_unfollow.check(u["id"], qsnaps, today)
                entry = {"id": uid, "handle": u["username"],
                         "still_follows": uid in following_ids,
                         "quick_unfollow": q["quick_unfollow"], "days": q["days"],
                         "follow_back_date": q["follow_back_date"], "no_history": q["no_history"]}
                if multi:
                    entry["confirmed"] = confirmed
                unfollowers.append(entry)
    recheck_needed = []
    if multi:
        recheck_needed = _recheck_needed(unfollowers, false_flag)
        asked = {u["id"] for u in recheck_needed}
        if isinstance(recheck, list) and not recheck and recheck_needed:
            recheck, recheck_warning = None, RECHECK_WARNING     # an empty file answers nothing: a bad file
            _warn(recheck_warning)
        kept = []
        for u in unfollowers:
            answer = fresh.get(u["id"]) if u["id"] in asked else None
            if answer is True:
                dropped.append({"id": u["id"], "handle": u["handle"], "reason": DROPPED_REASON_FRESH})
                continue
            if answer is False:
                u["confirmed"] = True
            kept.append(u)
        unfollowers = kept
    nf = new_follows.find(state, today)
    max_new = MAX_NEW_FOLLOWS * max(1, int(snap["gen"].get("days") or 1)) if multi else MAX_NEW_FOLLOWS
    too_many = len(nf["new_follows"]) > max_new
    looked_up = _lookup_unfollowers(unfollowers) if multi else unfollowers
    handles = [u["handle"] for u in looked_up] + ([] if too_many else [n["username"] for n in nf["new_follows"]])
    out = {"today": today, "follower_count": snap["follower_count"], "baseline": prev_date,
           "unfollowers": unfollowers, "new_follow_baseline": nf["baseline"],
           "new_follows": nf["new_follows"], "too_many_new_follows": too_many,
           "metrics_needed": handles}
    if multi:
        out["multi"] = True
        out["gen"] = snap["gen"]
        out["dropped"] = dropped
        # a complete list (re-check given, or nothing to re-check) always replaces the file.
        # report may also write snapshot-True drops, but must not shrink a same-day file that already
        # has fresh-True drops from prepare --recheck (a bad-recheck fallback would otherwise wipe them).
        # A first prepare without the list (step 4) forwards the carry instead: yesterday's people plus the
        # snapshot-True drops, dated today, so a later day still matches even if report never runs.
        gid, previous = snap["gen"].get("id"), carry_in if prev is not None else []
        write_warning = None
        # a complete list (re-check given, or nothing to re-check) replaces the file; an incomplete write
        # (report without a list, or a first prepare that forwards the carry) never overwrites a file already
        # dated today, so a confirmed leaver a complete report left out is not put back.
        if recheck is not None or not recheck_needed:
            write_warning = write_carried(state, today, dropped, previous, gid, carried_warning)
        elif not _has_today_file(state, today):
            rows = dropped
            if not force_carry:
                rows = [x for x in (
                    [{"id": c["id"], "handle": c["username"]} for c in previous] + dropped
                ) if x["id"] not in today_ids]
            write_warning = write_carried(state, today, rows, previous, gid, carried_warning)
        if write_warning:
            _warn(write_warning)
            carried_warning = write_warning     # the ongoing cause: tomorrow's check is at risk
        if force_carry and recheck is None and recheck_needed and recheck_warning is None:
            recheck_warning = RECHECK_WARNING       # report fell back without a re-check list: say so
            _warn(recheck_warning)
        out["recheck_needed"] = recheck_needed
        if carried_warning:
            out["carried_warning"] = carried_warning
        if recheck_warning:
            out["recheck_warning"] = recheck_warning
        out["back"] = [r for r in reported_unfollowers(state, today) if r["id"] in today_ids]
    return out


def _rows(r):
    return [{"id": str(x["id"]), "handle": str(x["handle"])} for x in r["unfollowers"]]


def read_reported(state):
    """The whole gen/reported-unfollowers.json ({date, unfollowers, previous}), or None."""
    try:
        r = read_json(os.path.join(state, REPORTED))
        _rows(r)
        return r if isinstance(r.get("date"), str) else None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def reported_unfollowers(state, today=None):
    """[{id, handle}] reported before the check for `today`; empty if there is none. If the file is for
    `today` itself (a report that is being run again), the report before it is used instead."""
    r = read_reported(state)
    if r is not None and today is not None and r["date"] >= today:
        r = r.get("previous")
        try:
            _rows(r)
        except (KeyError, TypeError):
            return []
    return _rows(r) if r is not None else []


def _lookup_unfollowers(unfollowers):
    """The unfollowers to look counts up for, in message order when over the cap: every one shown as a line or
    as a tap link first, then the rest, MULTI_MAX_UNFOLLOWER_LOOKUPS in all."""
    if len(unfollowers) <= MULTI_MAX_UNFOLLOWER_LOOKUPS:
        return unfollowers
    unf = sorted(unfollowers, key=_unf_sort)
    keep = {u["id"] for u in unf[:MAX_UNFOLLOWER_LINES]}
    keep |= {u["id"] for u in [x for x in unf if x["still_follows"]][:MAX_TAP_LINKS]}
    for u in unf:
        if len(keep) >= MULTI_MAX_UNFOLLOWER_LOOKUPS:
            break
        keep.add(u["id"])
    return [u for u in unf if u["id"] in keep]


def _recheck_needed(unfollowers, false_flag):
    """[{id, handle}] for the unfollowers whose saved follows-you flag is false, in message order: every one shown
    as a line or a tap link first, then the rest, MULTI_MAX_UNFOLLOWER_LOOKUPS in all."""
    unf = sorted(unfollowers, key=_unf_sort)
    shown = {u["id"] for u in unf[:MAX_UNFOLLOWER_LINES]}
    shown |= {u["id"] for u in [x for x in unf if x["still_follows"]][:MAX_TAP_LINKS]}
    cand = [u for u in unf if u["id"] in false_flag]
    first = [u for u in cand if u["id"] in shown]
    rest = [u for u in cand if u["id"] not in shown]
    keep = {u["id"] for u in (first + rest)[:max(MULTI_MAX_UNFOLLOWER_LOOKUPS, len(first))]}
    return [{"id": u["id"], "handle": u["handle"]} for u in cand if u["id"] in keep]


def list_name(today):
    return "unfollowers-%s.csv" % today


def write_unfollower_list(state, today, unf, multi=False):
    """Full unfollower list, written only when a message cap is hit. Atomic, one file per day.
    Multi-day snapshots add a last column, confirmed (yes/no)."""
    p = os.path.join(state, list_name(today))
    fd, tmp = tempfile.mkstemp(dir=os.path.abspath(state), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=LIST_FIELDS + (["confirmed"] if multi else []))
            w.writeheader()
            for u in unf:
                row = {"date": today, "handle": u["handle"],
                       "still_follows": "yes" if u["still_follows"] else "no",
                       "quick_unfollow": u["quick_unfollow"],
                       "days_after_follow_back": "" if u["days"] is None else u["days"],
                       "link": "https://x.com/%s" % u["handle"]}
                if multi:
                    row["confirmed"] = "yes" if u["confirmed"] else "no"
                w.writerow(row)
        os.replace(tmp, p)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def _unf_sort(u):
    return (0 if u["quick_unfollow"] == "yes" else 1, u["days"] if u["days"] is not None else 10 ** 6, u["handle"].lower())


def _dayword(n):
    return "1 day" if n == 1 else "%d days" % n


def _runword(n):
    return "1 run" if n == 1 else "%d runs" % n


def _span_line(gen):
    start, end = now_et(gen["started_at"]).date().isoformat(), now_et(gen["completed_at"]).date().isoformat()
    runs = gen["runs"] if isinstance(gen["runs"], int) else len(gen["runs"])
    if start == end:
        return "This full check ran on %s over %s." % (fmt_day(start), _runword(runs))
    return "This full check ran from %s to %s over %s." % (fmt_day(start), fmt_day(end), _runword(runs))


def build_message(prep, suspects, watch_events, now, suspended=()):
    unf = sorted(prep["unfollowers"], key=_unf_sort)
    still = [u for u in unf if u["still_follows"]]
    unsure = [u for u in still if u.get("confirmed") is False]
    sure = len(still) - len(unsure)
    if still and not unsure:
        takeaway = "%d to unfollow: tap the links below." % sure
    elif still and not sure:
        takeaway = "%d to review (not yet confirmed): tap the links below." % len(unsure)
    elif still:
        takeaway = "%d to unfollow, and %d not yet confirmed: tap the links below." % (sure, len(unsure))
    else:
        takeaway = "Nothing to unfollow today."
    L = [takeaway,
         "Unfollow Karma daily check, %s" % fmt_day(prep["today"]),
         "Followers today: %d" % prep["follower_count"]]
    multi = bool(prep.get("multi"))
    if multi:
        L.append(_span_line(prep["gen"]))
    L.append("")
    if multi and prep["back"]:
        L.append("Following you again since my last full check (they followed back, or my last check missed them):")
        L += ["- %s" % handle_link(b["handle"]) for b in prep["back"][:MAX_BACK_LINES]]
        if len(prep["back"]) > MAX_BACK_LINES:
            L.append("...and %d more." % (len(prep["back"]) - MAX_BACK_LINES))
        L.append("")
    if prep["baseline"] is None:
        L.append("First run: I saved a baseline, so there's nothing to compare yet.")
    elif not unf:
        L.append("Nobody left.")
    else:
        L.append("Who left (%d), quick unfollows first:" % len(unf))
        for u in unf[:MAX_UNFOLLOWER_LINES]:
            if u["follow_back_date"] is None:
                how = "you didn't follow them"
            elif u["quick_unfollow"] == "yes":
                if u["days"] == 0:
                    how = "Quick unfollow: unfollowed you the same day you followed back"
                else:
                    how = "Quick unfollow, %s after you followed back" % _dayword(u["days"])
            else:
                if u["days"] == 0:
                    how = "left the same day you followed back"
                else:
                    how = "left %s after you followed back" % _dayword(u["days"])
            if u["no_history"] and u["follow_back_date"]:
                how += " (counting from %s, the first day I have following history)" % fmt_day(u["follow_back_date"])
            if multi and not u["confirmed"]:
                how += NOT_CONFIRMED
            if u["handle"].lower() in suspended and (not multi or u["confirmed"] or not u["still_follows"]):
                how += SUSPENDED_NOTE
            L.append("- %s: %s" % (handle_link(u["handle"]), how))
        if len(unf) > MAX_UNFOLLOWER_LINES:
            L.append("...and %d more who left. The full list is in %s in my files." % (
                len(unf) - MAX_UNFOLLOWER_LINES, list_name(prep["today"])))
        links = [u for u in unf if u["still_follows"]]
        L.append("")
        if links:
            if multi:
                L.append("You still follow these (as of %s), tap to review:" % fmt_day(prep["gen"]["following_as_of"]))
                L += [handle_link(u["handle"]) + ("" if u["confirmed"] else NOT_CONFIRMED) for u in links[:MAX_TAP_LINKS]]
            else:
                L.append("You still follow these, tap to review:")
                L += [handle_link(u["handle"]) for u in links[:MAX_TAP_LINKS]]
            if len(links) > MAX_TAP_LINKS:
                L.append("...and %d more you still follow are in that file." % (len(links) - MAX_TAP_LINKS))
        else:
            L.append("You don't follow any of them.")
    if prep["new_follow_baseline"] is None:
        pass
    elif prep["too_many_new_follows"]:
        L += ["", "%d new follows at once. That looks like an incomplete earlier pull, so I skipped the ratio lookups." % len(prep["new_follows"])]
    elif suspects:
        times = [fmt_detection(s["first_detected_at"]) for s in suspects]
        per_line = len(set(times)) > 1
        if per_line:
            header = "New follows, ranked by followers-to-following ratio (highest first):"
        else:
            header = "New follows (first noticed %s), ranked by followers-to-following ratio, highest first:" % times[0]
        L += ["", header]
        shown = suspects[:TOP_NEW_FOLLOWS]
        for i, s in enumerate(shown, 1):
            if s["ratio_note"] == "unknown":
                stats = "counts unavailable"
            elif s["ratio_note"] == "follows nobody":
                stats = "follows nobody, %d followers" % s["followers"]
            else:
                stats = "ratio %.1f (%d followers / %d following)" % (s["ratio"], s["followers"], s["following"])
            if per_line:
                L.append("%d. %s: %s. I first noticed this at %s" % (i, handle_link(s["username"]), stats, fmt_detection(s["first_detected_at"])))
            else:
                L.append("%d. %s: %s" % (i, handle_link(s["username"]), stats))
        hidden = len(suspects) - len(shown)
        if hidden:
            L.append("…and %d more new follows (all logged in new-follows.csv)." % hidden)
    if watch_events:
        L += ["", "Watch list:"]
        for e in watch_events:
            if e["event"] == "followed":
                L.append("- %s followed you today. I first noticed this at %s" % (handle_link(e["handle"]), fmt_detection(e["at"])))
            else:
                if e["days_after"] == 0:
                    L.append("- %s unfollowed you the same day they followed. I first noticed this at %s" % (handle_link(e["handle"]), fmt_detection(e["at"])))
                else:
                    L.append("- %s unfollowed you, %s after they followed. I first noticed this at %s" % (handle_link(e["handle"]), _dayword(e["days_after"]), fmt_detection(e["at"])))
    if prep.get("carried_warning"):
        L += ["", CARRIED_WRITE_NOTE if prep["carried_warning"] == CARRIED_WRITE_WARNING else CARRIED_NOTE]
    if prep.get("recheck_warning"):
        L += ["", prep["recheck_warning"]]
    return "\n".join(L).rstrip() + "\n"


def append_unfollower_rows(state, today, unfollowers, metrics):
    by = {str(m.get("username", "")).lower(): m for m in metrics}
    p = os.path.join(state, RATIOS)
    existing = set()
    new_file = not os.path.exists(p) or os.path.getsize(p) == 0
    if not new_file:
        with open(p, newline="", encoding="utf-8") as f:
            existing = {(r["date"], r["handle"].lower()) for r in csv.DictReader(f)}
    rows = []
    for u in unfollowers:
        if (today, u["handle"].lower()) in existing:
            continue
        m = by.get(u["handle"].lower(), {})
        fo, fg = new_follows._num(m.get("followers")), new_follows._num(m.get("following"))
        rows.append({"date": today, "handle": u["handle"], "followers": "" if fo is None else fo,
                     "following": "" if fg is None else fg, "quick_unfollow": u["quick_unfollow"]})
    if rows:
        with open(p, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=RATIO_FIELDS)
            if new_file:
                w.writeheader()
            w.writerows(rows)


def report(state, today, owner, now, metrics=None, fallback=None, max_age=60, recheck=None):
    """Validates freshness again, writes ledger/CSV/watch updates, returns {"quiet", "message"}."""
    metrics = metrics or []
    prep = prepare(state, today, now, fallback, max_age, recheck, force_carry=True)       # raises if the following pull is stale
    snap = read_json(os.path.join(state, today + ".json"))
    watch_events = []
    if os.path.exists(watch.path(state)):
        seen = snap["followers"]
        if prep.get("multi"):       # the follows-you flag shows these still follow: not unfollowers
            seen = seen + [{"id": x["id"], "username": x["handle"]} for x in prep["dropped"]]
        watch_events = watch.update(state, owner, seen, today, now)
    suspects = []
    if prep["new_follow_baseline"] is not None and not prep["too_many_new_follows"] and prep["new_follows"]:
        stamps = new_follows.record(state, today, prep["new_follows"], metrics, now)
        ledger = {(r["id"], r["date"]): r for r in new_follows.read_ledger(state)}
        by = {str(m.get("username", "")).lower(): m for m in metrics}
        rows = []
        for nf in prep["new_follows"]:
            m = by.get(nf["username"].lower(), {})
            r = ledger[(nf["id"], today)]
            # prefer counts logged at first detection over later lookups
            fo = r["followers"] if r["followers"] != "" else None
            fg = r["following"] if r["following"] != "" else None
            rows.append({"username": nf["username"],
                         "followers": None if fo is None else int(float(fo)),
                         "following": None if fg is None else int(float(fg)),
                         "first_detected_at": r["first_detected_at"]})
        suspects = new_follows.rank(rows)
    if prep["baseline"] is not None:
        append_unfollower_rows(state, today, prep["unfollowers"], metrics)
    quiet = prep["baseline"] is not None and not prep["unfollowers"] and not suspects and not watch_events \
        and not prep["too_many_new_follows"]
    if prep["baseline"] is None:
        quiet = False
    multi = bool(prep.get("multi"))
    if multi and prep["back"]:
        quiet = False
    if len(prep["unfollowers"]) > MAX_UNFOLLOWER_LINES or \
            sum(1 for u in prep["unfollowers"] if u["still_follows"]) > MAX_TAP_LINKS:
        write_unfollower_list(state, today, sorted(prep["unfollowers"], key=_unf_sort), multi)
    else:
        stale = os.path.join(state, list_name(today))     # left by an earlier same-day run
        if os.path.exists(stale):
            os.unlink(stale)
    suspended = {str(m.get("username", "")).lstrip("@").lower()
                 for m in metrics if isinstance(m, dict) and m.get("suspended") is True}
    message = build_message(prep, suspects, watch_events, now, suspended)
    if multi:
        os.makedirs(os.path.join(state, "gen"), exist_ok=True)
        old = read_reported(state)
        if old is not None and old["date"] == today:       # the same report again: keep what it replaced
            previous = old.get("previous")
        elif old is not None and old["date"] < today:
            previous = {"date": old["date"], "unfollowers": old["unfollowers"]}
        else:
            previous = None
        common.write_json(os.path.join(state, REPORTED), {
            "date": today, "unfollowers": [{"id": u["id"], "handle": u["handle"]} for u in prep["unfollowers"]],
            "previous": previous})
        append_dropped(state, today, prep["dropped"])
    out = {"quiet": quiet, "message": message}
    for k in ("recheck_warning", "carried_warning"):
        if prep.get(k):
            out[k] = prep[k]
    return out


def append_dropped(state, today, dropped):
    """Log accounts the follows-you flag showed still follow the owner. Header on first write."""
    p = os.path.join(state, DROPPED)
    new_file = not os.path.exists(p) or os.path.getsize(p) == 0
    existing = set()
    if not new_file:
        with open(p, newline="", encoding="utf-8") as f:
            existing = {(r["date"], r["handle"].lower()) for r in csv.DictReader(f)}
    rows = [{"date": today, "handle": x["handle"], "reason": x.get("reason", DROPPED_REASON)} for x in dropped
            if (today, x["handle"].lower()) not in existing]
    if rows:
        with open(p, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=DROPPED_FIELDS)
            if new_file:
                w.writeheader()
            w.writerows(rows)


def run(state, today, owner, fetch_followers, fetch_following, fetch_metrics, now_fn, fallback=None):
    """Reference pipeline (used by the tests to prove ordering). Mirrors ROUTINE.md:
    followers, then a fresh following pull, snapshot, prepare, counts, report."""
    followers = fetch_followers()
    t_followers = now_fn()
    following = fetch_following()
    t_following = now_fn()
    snap = {"date": today, "fetched_at": iso_et(t_following),
            "followers_pulled_at": iso_et(t_followers), "following_pulled_at": iso_et(t_following),
            "follower_count": len(followers), "following_count": len(following),
            "followers": followers, "following": following}
    common.write_json(os.path.join(state, today + ".json"), snap)
    prep = prepare(state, today, now_fn(), fallback)
    metrics = fetch_metrics(prep["metrics_needed"])
    return report(state, today, owner, now_fn(), metrics, fallback)


if __name__ == "__main__":
    a = sys.argv[1:]
    opts = {}
    for flag in ("--owner", "--dir", "--fallback-dir", "--now", "--max-age", "--metrics", "--recheck"):
        if flag in a:
            k = a.index(flag); opts[flag] = a[k + 1]; del a[k:k + 2]
    state = opts.get("--dir", os.path.dirname(os.path.abspath(__file__)))
    now = now_et(opts.get("--now"))
    if not a:
        fail("usage: daily.py now|prepare|report ...")
    try:
        if a[0] == "now":
            print(iso_et(now))
        elif a[0] in ("prepare", "report"):
            today = a[1]
            maxage = int(opts.get("--max-age", 60))
            fb = opts.get("--fallback-dir")
            if a[0] == "prepare":
                rc = load_recheck(opts["--recheck"]) if "--recheck" in opts else None
                print(json.dumps(prepare(state, today, now, fb, maxage, rc)))
            else:
                if "--owner" not in opts:
                    fail("--owner is required")
                m = read_json(opts["--metrics"]) if "--metrics" in opts else []
                rc = load_recheck(opts["--recheck"]) if "--recheck" in opts else None
                print(json.dumps(report(state, today, opts["--owner"], now, m, fb, maxage, rc), ensure_ascii=False))
        else:
            fail("unknown command")
    except (RunError, watch.WatchError, ValueError, OSError) as ex:
        fail(str(ex))
