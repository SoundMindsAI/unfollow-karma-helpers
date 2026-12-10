#!/usr/bin/env python3
# Unfollow Karma helpers v1.6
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
  pages.py wait ATTEMPT [--reset EPOCH] [--now-epoch N] [--retry-after S] [--reset-24h EPOCH]
        [--date HTTP_DATE|EPOCH] [--limit-window 1s|15m|24h] [--limit-24h-remaining N]
        [--error-file FILE] [--dir D]
        seconds to wait after a 429 ("wait_seconds","stop","source"). Order: retry-after, then a reset
        (epoch, anchored to the response Date when given), then the guessed 60/120/240. +3 s skew buffer
        on X values. "stop": true after attempt 3, and (with resume_after, resume_after_et, reason,
        new_hold; the hold is saved to DIR/rate-limit-hold.json) for a 24h limit or a raw wait over 900 s.
        Timing values are checked first: a millisecond or microsecond reset is converted, an ISO reset or
        an HTTP-date retry-after is parsed, a Date that can't be read is replaced by the local clock, and a readable Date more than a day from the local clock is the anchor only if it fits
        the absolute reset times better than the local clock, else the local clock is used (N-R3-1), and prose, inf, NaN or a value more than 25 h away is ignored (guessed backoff).
        A hold ends at the reset + the 3 s skew buffer and is never longer than 24 h + 3 s. --error-file older than 2 hours is ignored (N-R2-5). wait and hold
        always print JSON and exit 0 on bad timing input.
  pages.py hold [--dir D] [--now-epoch N] [--run-mode scheduled|manual|retry]
        {"hold": true, "resume_after", "resume_after_et", "seconds_left", "new_hold": false} while a saved
        hold is active (make no X call, not even get_users_me), else {"hold": false}. It reads DIR/rate-limit-hold.json and the /tmp fallback hold
        (/tmp/unfollow-karma-rate-limit-hold-<id>.json), which `wait` writes when the state folder cannot be written. new_hold is true only
        in the `wait` output of the run where a hold starts.
        With --run-mode the JSON also has a "retry" key (one follow-up run after the hold, Eric Dec 9 2026):
        scheduled run in a hold -> marker DIR/retry-after-hold.json (one per hold), "retry": {"needed": true,
        "retry_at", "retry_at_et", ...} until `retry-scheduled`; a normal run with no hold supersedes a pending
        follow-up; a retry run claims it once (DIR/retry-after-hold.claim, O_EXCL) and gets "retry": {"run": true}
        from 2 minutes after the hold ends until 6 hours after, else {"run": false, "reason": ...}.
  pages.py retry-scheduled [--dir D] [--now-epoch N]
        marker pending -> scheduled; {"ok": true, "state": S}, or {"ok": false, "state": S-or-null}.
        Every marker read-modify-write runs under an exclusive flock (DIR/retry-after-hold.lock); if the lock cannot be
        taken the run is not told needed true and retry-scheduled prints ok false (R8). When the state folder cannot be
        written the marker, claim and lock use /tmp/unfollow-karma-retry-after-hold-<key>.{json,claim,lock} (R8).
        A flag without a value prints {"error": "<flag> needs a value"} and exits 2.
  pages.py save-raw FILE
        save the raw 429 error text read from stdin to FILE with mode 0600 (replaces an older file or symlink).
  pages.py capture FILE [--dir D] [--now ISO]
        save the redacted raw 429 error text to DIR/429-capture-YYYY-MM-DD.txt (ET date).
  pages.py status [--dir D] TODAY
  pages.py assemble TODAY [--dir D] [--now ISO]
        build DIR/TODAY.json (the daily.py snapshot) once both kinds are done, then clean up.
        If the followers pull was already assembled today and a later following pull is redone,
        the followers list in today's snapshot is kept.
"""
import hashlib, json, math, os, re, shutil, stat as _stat, sys, tempfile, time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import DATE_RE, ET, fail, iso_et, now_et, read_json, write_json

KINDS = ("followers", "following")
CAP_SECONDS = 900
MAX_ATTEMPTS = 3
SKEW_SECONDS = 3
DAY_SECONDS = 86400
HOLD_FILE = "rate-limit-hold.json"
RETRY_MARKER_FILE = "retry-after-hold.json"
RETRY_CLAIM_FILE = "retry-after-hold.claim"
RETRY_LOCK_FILE = "retry-after-hold.lock"
FALLBACK_RETRY_PREFIX = "unfollow-karma-retry-after-hold-"
LOCK_WAIT_SECONDS = 5              # N-R7-1: a busy lock is retried (non-blocking) for up to 5 s, then "cannot lock"
RETRY_DELAY_SECONDS = 120          # the follow-up is due 2 minutes after the hold ends
RETRY_WINDOW_SECONDS = 6 * 3600    # a follow-up that fires later than 6 hours after the hold ended is expired
RETRY_OFFER_LEASE_SECONDS = 600    # once retry.needed is true, a second skipped run within 10 minutes is told false (one follow-up per hold)
RUN_MODES = ("scheduled", "manual", "retry")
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


_Q = r"""["']?"""
_SEP = _Q + r"\s*[:=]\s*"
# a key is at a boundary unless a letter, digit, "_" or "-" comes right before it (after unescaping)
_KB = r"(?<![A-Za-z0-9_-])"
_VAL_END = r"""(?=$|[\s"',;&}\\)\]])"""
_HTTP_DATE = r"[A-Za-z]{3},\s+\d{1,2}\s+[A-Za-z]{3}\s+\d{4}\s+\d{1,2}:\d\d(?::\d\d)?(?:\s+[^\s\"',;}]+)?"
_ISO_DATE = r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d(?::\d\d(?:\.\d+)?)?(?:Z|[+-]\d\d:?\d\d)?"
_DATE_VAL = "(" + _HTTP_DATE + "|" + _ISO_DATE + r"|\d{9,13}(?:\.\d+)?)"
_NUM_OR_DATE = "(" + _HTTP_DATE + "|" + _ISO_DATE + r"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?(?!\d)(?!\s*(?:minutes?|mins?|seconds?|secs?|hours?|hrs?|days?|ms)\b)|-?inf(?:inity)?|nan)"

MAX_HOLD_SECONDS = 24 * 3600 + SKEW_SECONDS   # Boss 12:52 PM: a hold lasts until the reset + skew buffer, at most 24 h + buffer
MAX_VALID_WAIT = 25 * 3600          # M-1: a timing value farther away than this is treated as invalid
MAX_DATE_SKEW = 86400               # a Date this far from the local clock is stale or wrong: use local
EPOCH_MIN = 946684800               # 2000-01-01; earlier epoch values are not a plausible reset
EPOCH_MAX_S = 1e11                  # seconds; 1e11..1e14 is read as milliseconds, 1e14..1e17 as microseconds
RAW_ERROR_NAME = "429-error-raw.txt"
RAW_MAX_AGE = 2 * 3600              # N-R2-5: an error file older than 2 h is from an earlier run: ignored.
                                    # 2 h, not 900 s: one run can sleep up to 900 s per retry before the next 429


def _finite(x):
    try:
        return math.isfinite(float(x))
    except (TypeError, ValueError, OverflowError):
        return False


def _num_or_none(v):
    """float(v) when v is a finite number, else None."""
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError, OverflowError):
        return None
    return f if math.isfinite(f) else None


def _epoch_s(v):
    """An epoch value -> seconds. Milliseconds (13 digits) and microseconds (16 digits) are converted.
    None when it is not a finite number or is before the year 2000."""
    f = _num_or_none(v)
    if f is None:
        return None
    for scale in (1, 1000, 1000000):
        s = f / scale
        if EPOCH_MIN <= s < EPOCH_MAX_S:
            return s
    return None


def _parse_datetime_text(s):
    """HTTP date (RFC 1123) or ISO 8601 -> epoch seconds, or None."""
    s = str(s).strip().strip("\"'")
    dt = None
    if re.fullmatch(_ISO_DATE, s):
        t = s.replace("Z", "+00:00").replace("z", "+00:00")
        try:
            dt = datetime.fromisoformat(t)
        except ValueError:
            return None
    else:
        try:
            dt = parsedate_to_datetime(s)
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        return dt.timestamp()
    except (OverflowError, OSError, ValueError):
        return None


def _time_value(v, anchor=None):
    """A reset-like value (epoch s/ms/us, HTTP date or ISO) -> epoch seconds, or None if invalid."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return _epoch_s(v)
    s = str(v).strip().strip("\"'")
    if not s:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", s):
        return _epoch_s(s)
    return _parse_datetime_text(s)


def _is_number_text(v):
    return isinstance(v, (int, float)) or re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|-?inf(?:inity)?|nan",
                                                        str(v).strip(), re.I) is not None


def _delta_value(v, anchor):
    """A retry-after value (delta seconds, or an HTTP date / ISO time) -> seconds >= 0, or None."""
    if v is None:
        return None
    if isinstance(v, (int, float)) or re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|-?inf(?:inity)?|nan", str(v).strip(), re.I):
        f = _num_or_none(v)
        if f is None:
            return None
        return max(f, 0.0)
    t = _parse_datetime_text(v)
    if t is None or anchor is None:
        return None
    return max(t - anchor, 0.0)


def _date_epoch(value, local_now=None):
    """Response Date (HTTP date, ISO or epoch) -> epoch seconds, or None when it can't be read or is stale."""
    if value is None:
        return None
    e = _time_value(value)
    if e is None:
        return None
    if local_now is not None and _finite(local_now) and abs(e - local_now) > MAX_DATE_SKEW:
        return None
    return e


def _unicode_unescape(text):
    """Turn JSON unicode escapes for quotes and backslash (\u0022, \u0027, \u005c) into the characters."""
    if "\\u00" not in text:
        return text
    return (text.replace("\\u0022", '"').replace("\\u0027", "'").replace("\\u005c", "\\")
                .replace("\\u000a", "\n").replace("\\u000A", "\n"))


def _unescape(text):
    """Turn literal backslash escapes (\\n, \\r, \\t, \\", \\\\) from JSON/MCP envelopes into real characters."""
    if "\\" not in text:
        return text
    return (text.replace("\\r\\n", "\n").replace("\\n", "\n").replace("\\r", "\n")
                .replace("\\t", "\t").replace('\\"', '"').replace("\\/", "/"))


def _envelope_texts(obj, out):
    if isinstance(obj, list):
        for x in obj:
            if isinstance(x, str):
                out.append(x)          # e.g. headers: ["retry-after: 33", ...] or content: ["..."]
            else:
                _envelope_texts(x, out)
    elif isinstance(obj, dict):
        for k in ("text", "message", "detail", "error", "body"):
            v = obj.get(k)
            if isinstance(v, str):
                out.append(v)
            elif isinstance(v, (dict, list)):
                _envelope_texts(v, out)
        for k in ("content", "headers", "errors"):
            if k in obj:
                v = obj[k]
                if k == "headers" and isinstance(v, dict):
                    for hk, hv in v.items():
                        if isinstance(hv, list):
                            hv = hv[0] if hv else ""
                        out.append("%s: %s" % (hk, hv))
                else:
                    _envelope_texts(v, out)
        for k, v in obj.items():
            if k not in ("text", "message", "detail", "error", "body", "content", "headers", "errors") \
                    and isinstance(v, (dict, list)):
                _envelope_texts(v, out)    # e.g. "response": {"headers": {"retry-after": "33"}}


def normalize_error_text(raw, drop_envelope=False):
    """Raw connector error text -> plain text with real newlines, envelopes unwrapped.
    drop_envelope (capture): when the text is an MCP envelope, keep only the unwrapped parts, so the
    capture file does not store the same error twice (N-R2-4)."""
    text = raw
    s = raw.strip()
    if s[:1] in ("{", "[", '"'):
        try:
            obj = json.loads(s)
        except ValueError:
            obj = None
        if obj is not None:
            parts = []
            if isinstance(obj, str):
                parts.append(obj)
            else:
                _envelope_texts(obj, parts)
            if parts:
                text = "\n".join(parts) if drop_envelope else raw + "\n" + "\n".join(parts)
    return _unescape(_unicode_unescape(text))


def parse_error_text(text):
    """Pull 429 timing fields out of raw connector error text (headers and/or JSON body)."""
    text = normalize_error_text(text)

    def values(key_pat):
        pat = _KB + key_pat + _SEP + r"(?![A-Za-z])\[?\s*" + _Q + _NUM_OR_DATE + _Q
        return [m.group(1) for m in re.finditer(pat, text, re.I)]

    out = {}
    v = values(r"retry[-_]after")
    if v:
        out["retry_after"] = v[0]
    v = values(r"x-rate-limit-reset")
    if v:
        out["reset"] = v[0]
    v = values(r"x-(?:app|user)-limit-24hour-reset")
    if v:
        out["reset_24h_all"] = v
        out["reset_24h"] = v[0]
    # N-R2-3: pair each 24-hour reset with the remaining count of the same scope (app or user)
    pairs = []
    for scope in ("app", "user"):
        rem_s = values(r"x-%s-limit-24hour-remaining" % scope)
        res_s = values(r"x-%s-limit-24hour-reset" % scope)
        for i, rv in enumerate(res_s):
            rem_v = rem_s[i] if i < len(rem_s) else (rem_s[-1] if rem_s else None)
            pairs.append({"scope": scope, "remaining": _num_or_none(rem_v), "reset": rv})
    if pairs:
        out["reset_24h_pairs"] = pairs
    v = values(r"reset")
    if v:
        out["body_reset"] = v[0]
    rem = []
    for x in re.findall(r"x-(?:app|user)-limit-24hour-remaining" + _SEP + r"\[?\s*" + _Q + r"(-?\d+(?:\.\d+)?)", text, re.I):
        f = _num_or_none(x)
        if f is not None:
            rem.append(f)
    if rem:
        out["remaining_24h"] = min(rem)
    m = re.search(_KB + r"date" + _SEP + _Q + _DATE_VAL, text, re.I)
    if m:
        out["date"] = m.group(1)
    m = re.search(r"limit[_-]window" + _SEP + _Q + r"(1s|15m|24h)", text, re.I)
    if m:
        out["limit_window"] = m.group(1).lower()
    return out


def _et_epoch(epoch):
    try:
        return iso_et(datetime.fromtimestamp(epoch, ET))
    except (OverflowError, OSError, ValueError):
        return None


def _hold_path(d):
    return os.path.join(d, HOLD_FILE)


FALLBACK_HOLD_PREFIX = "unfollow-karma-rate-limit-hold-"


def _fallback_hold_path(d):
    """Boss 12:08 PM decision 4: when DIR/rate-limit-hold.json cannot be written, the hold is saved in /tmp
    under a name tied to the absolute state folder, so the next run (same --dir) still finds it."""
    import hashlib
    key = hashlib.sha256(os.path.realpath(d).encode("utf-8")).hexdigest()[:16]
    # the real /tmp, not TMPDIR, so every run looks in the same place
    return os.path.join("/tmp", FALLBACK_HOLD_PREFIX + key + ".json")


def _untrusted_fallback(p):
    """Claude R4 review: in shared /tmp, only a regular file (not a symlink) owned by this user counts."""
    try:
        st = os.lstat(p)
    except OSError:
        return False          # missing: nothing to distrust
    return (not _stat.S_ISREG(st.st_mode)) or st.st_uid != os.geteuid()


_CORRUPT = object()


def _read_hold_file(p):
    """-> hold dict, None (missing / not a file), or _CORRUPT (unreadable or invalid content)."""
    try:
        if not os.path.exists(p):
            return None
        if not os.path.isfile(p) or os.path.getsize(p) > 65536:
            return _CORRUPT
        h = read_json(p)
    except (OSError, ValueError):
        return _CORRUPT
    if not isinstance(h, dict):
        return _CORRUPT
    ra = h.get("resume_after")
    if isinstance(ra, bool):
        return _CORRUPT
    f = _num_or_none(ra)
    if f is None or f <= 0:
        return _CORRUPT
    h = dict(h)
    # N-R2-10: whole seconds are printed as integers, as in R1
    h["resume_after"] = int(f) if f == int(f) else f
    return h


def _read_hold(d):
    """-> dict with finite numeric resume_after, or None (missing, corrupt, directory, inf, NaN).
    Reads DIR/rate-limit-hold.json and the /tmp fallback hold (decision 4); the later active one wins."""
    found = []
    fb = _fallback_hold_path(d)
    for p in (_hold_path(d), fb):
        if p == fb and _untrusted_fallback(p):
            continue          # a planted or foreign /tmp fallback hold is ignored
        h = _read_hold_file(p)
        if isinstance(h, dict):
            h["_path"] = p
            found.append(h)
    if not found:
        return None
    return max(found, key=lambda h: float(h["resume_after"]))


def _delete_hold(d):
    fb = _fallback_hold_path(d)
    for p in (_hold_path(d), fb):
        if p == fb and _untrusted_fallback(p):
            continue          # never delete a /tmp file that is not ours
        try:
            if os.path.isfile(p) or os.path.islink(p):
                os.unlink(p)
        except OSError:
            pass


def _rewrite_in_place(p, obj, now):
    """N-R7-3 (a): rewrite an existing hold file in place (works when only the folder is read-only). Never follows a
    symlink; only a regular file owned by this user. -> True when written."""
    try:
        st = os.lstat(p)
        if not _stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid():
            return False
        fd = os.open(p, os.O_RDWR | getattr(os, "O_NOFOLLOW", 0))
        try:
            data = (json.dumps(obj, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
            os.lseek(fd, 0, os.SEEK_SET)
            old = b""
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                old += chunk
            try:
                # Claude run 8, #2: overwrite from the start and cut the tail afterwards, so a failed write never
                # leaves the file empty; if the write fails midway the old bytes are put back
                os.lseek(fd, 0, os.SEEK_SET)
                n = 0
                while n < len(data):
                    n += os.write(fd, data[n:])
                if len(old) > len(data):
                    os.ftruncate(fd, len(data))
            except OSError:
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    k = 0
                    while k < len(old):
                        k += os.write(fd, old[k:])
                    os.ftruncate(fd, len(old))
                except OSError:
                    pass
                raise
            try:
                os.utime(fd, (now, now))          # a known mtime (= now) as the base; best effort
            except OSError:
                pass
        finally:
            os.close(fd)
        back = _read_hold_file(p)
        return isinstance(back, dict)
    except (OSError, ValueError, TypeError):
        return False


def _touch_mtime(p, now):
    """N-R7-3 (b): set the file's mtime to now (owner only, no symlink) so it is a usable clamp base. -> True when set."""
    try:
        st = os.lstat(p)
        if not _stat.S_ISREG(st.st_mode):
            return False
        os.utime(p, (now, now), follow_symlinks=False)
        return abs(os.lstat(p).st_mtime - now) < 1
    except (OSError, NotImplementedError, ValueError, OverflowError):
        return False


def _hold_state(d, now):
    """-> (active_hold_dict or None). An expired hold is deleted. A hold more than MAX_HOLD_SECONDS away
    is clamped to now + MAX_HOLD_SECONDS (and rewritten), so a damaged file can't switch the check off for days."""
    h = _read_hold(d)
    if h is None:
        fb = _fallback_hold_path(d)
        for p in (_hold_path(d), fb):
            if p == fb and _untrusted_fallback(p):
                continue      # never touch a /tmp file that is not ours
            if os.path.isfile(p):
                try:
                    os.unlink(p)
                except OSError:
                    pass
        return None
    ra = h["resume_after"]
    if now >= ra:
        _delete_hold(d)
        return None
    if ra - now > MAX_HOLD_SECONDS:
        # Claude R4 review: clamp from set_at when it is known, so a hold file that cannot be rewritten
        # (for example a read-only /tmp fallback) still expires at most 24 h + 3 s after it was set, instead of
        # being re-clamped to now + 24 h + 3 s on every run.
        base = now
        set_at = _time_value(h.get("set_at")) if h.get("set_at") is not None else None
        try:
            mtime = os.stat(h.get("_path") or _hold_path(d)).st_mtime
        except OSError:
            mtime = None
        # N-R4-4 / N-R5-1: the time the hold was set is the earliest of set_at and the file's mtime. A set_at in
        # the future is ignored, and it stays ignored after the clock passes it, so an expired hold never comes back.
        # N-R6-5b (kept on purpose): the base is the EARLIEST of set_at and mtime. A far-future hold with
        # set_at = now and an old mtime (a restored / copied file) is therefore dropped at once. It cannot be told
        # apart from the N-R5-1 case (set_at later than mtime, damaged file), and failing open (the check runs) is
        # the safe side. Only far-future holds are clamped; a normal hold is never touched.
        cands = [t for t in (set_at, mtime) if t is not None and _finite(t) and t <= now]
        if cands:
            base = min(cands)
        ra = int(math.ceil(base + MAX_HOLD_SECONDS))
        h["clamped"] = True
        if ra <= now:
            _delete_hold(d)
            return None
        h["resume_after"] = ra
        h["resume_after_et"] = _et_epoch(ra)
        if not cands:
            # N-R6-5a: no usable time at all (no set_at, future mtime). Clamp from now and stamp set_at = now, so
            # the hold expires 24 h + 3 s from now and never comes back. If the file cannot be rewritten, the clamp
            # would repeat on every run, so the hold is treated as expired (fail open).
            # N-R7-3: when the atomic rewrite fails (read-only folder), try (a) an in-place rewrite of the file, then
            # (b) setting the file's mtime to now (a usable base from then on). Only if both fail is the hold
            # dropped: that last case is FAIL OPEN and the hold can return later, once the clock passes a future mtime.
            h["set_at"] = _et_epoch(now)
            p = h.get("_path") or _hold_path(d)
            if p == _fallback_hold_path(d) and _untrusted_fallback(p):
                return None
            clean = {k: v for k, v in h.items() if not k.startswith("_")}
            try:
                write_json(p, clean)
                return h
            except OSError:
                pass
            if _rewrite_in_place(p, clean, now) or _touch_mtime(p, now):
                return h
            return None
        try:
            p = h.get("_path") or _hold_path(d)
            if not (p == _fallback_hold_path(d) and _untrusted_fallback(p)):
                write_json(p, {k: v for k, v in h.items() if not k.startswith("_")})
        except OSError:
            pass
    return h


def _hold_out(h, now, new_hold):
    ra = h["resume_after"]
    et = h.get("resume_after_et") if isinstance(h.get("resume_after_et"), str) else None
    return {"hold": True, "resume_after": ra, "resume_after_et": et or _et_epoch(ra),
            "seconds_left": int(math.ceil(ra - now)), "new_hold": bool(new_hold)}


def _marker_path(d):
    return os.path.join(d, RETRY_MARKER_FILE)


def _claim_path(d):
    return os.path.join(d, RETRY_CLAIM_FILE)


# N-R7-2: the retry marker, its claim and its lock get the same /tmp fallback the hold file has, used only when the
# state folder cannot be written. Same key as the fallback hold (realpath of the state folder, real /tmp).
def _fb_key(d):
    return hashlib.sha256(os.path.realpath(d).encode("utf-8")).hexdigest()[:16]


def _fb_retry_path(d, ext):
    return os.path.join("/tmp", FALLBACK_RETRY_PREFIX + _fb_key(d) + ext)


def _fb_marker_path(d):
    return _fb_retry_path(d, ".json")


def _fb_claim_path(d):
    return _fb_retry_path(d, ".claim")


def _fb_lock_path(d):
    return _fb_retry_path(d, ".lock")


def _tmp_unsafe():
    """A world-writable /tmp without the sticky bit is not safe for the fallback files."""
    try:
        st = os.lstat("/tmp")
    except OSError:
        return True
    return bool(st.st_mode & _stat.S_IWOTH and not st.st_mode & _stat.S_ISVTX)


class _CannotLock(Exception):
    pass


class _RetryLock:
    """Exclusive flock around every marker read-modify-write (N-R7-1). Lock file DIR/retry-after-hold.lock (0600,
    O_NOFOLLOW; a symlink or a non-regular file means "cannot lock"), or the /tmp fallback lock when the state folder
    cannot take a file. Non-blocking tries for up to LOCK_WAIT_SECONDS, then _CannotLock (fail safe, never blocks
    forever). The lock file is kept (it is empty and never grows)."""

    def __init__(self, d):
        self.d = d
        self.fd = None

    def _open(self, p, fallback):
        if fallback:
            if _tmp_unsafe() or (os.path.lexists(p) and _untrusted_fallback(p)):
                raise _CannotLock()
        fd = os.open(p, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            st = os.fstat(fd)
            if not _stat.S_ISREG(st.st_mode) or (fallback and st.st_uid != os.geteuid()):
                raise _CannotLock()
        except BaseException:
            os.close(fd)
            raise
        return fd

    def __enter__(self):
        try:
            import fcntl
        except ImportError:
            raise _CannotLock()
        try:
            os.makedirs(self.d, exist_ok=True)
        except OSError:
            pass
        p = os.path.join(self.d, RETRY_LOCK_FILE)
        try:
            fd = self._open(p, False)
        except _CannotLock:
            raise
        except OSError:
            if os.path.lexists(p):
                raise _CannotLock()          # symlink, folder or unopenable file in the state folder
            try:
                fd = self._open(_fb_lock_path(self.d), True)
            except OSError:
                raise _CannotLock()
        deadline = time.monotonic() + LOCK_WAIT_SECONDS
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except (BlockingIOError, InterruptedError):
                if time.monotonic() >= deadline:
                    os.close(fd)
                    raise _CannotLock()
                time.sleep(0.002)
            except OSError:
                os.close(fd)
                raise _CannotLock()
        self.fd = fd
        return self

    def __exit__(self, *exc):
        if self.fd is not None:
            try:
                os.close(self.fd)          # closing the descriptor releases the flock
            except OSError:
                pass
            self.fd = None
        return False


def _read_marker_file(p):
    """-> marker dict (int resume_after, known state) or None (missing / unreadable / invalid / over 64 KiB)."""
    try:
        if not os.path.isfile(p) or os.path.getsize(p) > 65536:
            return None
        m = read_json(p)
    except (OSError, ValueError):
        return None
    if not isinstance(m, dict) or isinstance(m.get("resume_after"), bool) \
            or m.get("state") not in ("pending", "scheduled", "superseded", "claimed", "expired"):
        return None
    f = _num_or_none(m.get("resume_after"))
    if f is None or f <= 0:
        return None
    m["resume_after"] = int(math.ceil(f))
    return m


def _read_marker(d):
    """-> marker dict or None. Reads DIR/retry-after-hold.json and the /tmp fallback marker (trusted only when a
    regular file owned by this user); the newer file wins (Claude run 8, #3: a leftover copy with a later
    resume_after must not beat a marker written after it), then the later resume_after."""
    found = []
    fb = _fb_marker_path(d)
    for p in (_marker_path(d), fb):
        if p == fb and _untrusted_fallback(p):
            continue
        m = _read_marker_file(p)
        if m is not None:
            try:
                mt = os.stat(p).st_mtime
            except OSError:
                mt = 0
            m["_where"] = "fallback" if p == fb else "state"
            found.append((m["resume_after"], mt, m))
    if not found:
        return None
    return max(found, key=lambda t: (t[1], t[0]))[2]


def _write_marker(d, m, now):
    """Write the marker (mode 0600, atomic) to the state folder; if that fails, to the /tmp fallback (N-R7-2).
    -> True when it is on disk."""
    m = {k: v for k, v in m.items() if not k.startswith("_")}
    m["updated_at"] = _et_epoch(now)
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        pass
    try:
        write_json(_marker_path(d), m)
        os.chmod(_marker_path(d), 0o600)
        back = _read_marker_file(_marker_path(d))
        if back is not None and back["state"] == m["state"] and back["resume_after"] == m["resume_after"]:
            fb = _fb_marker_path(d)
            try:
                if os.path.lexists(fb) and not _untrusted_fallback(fb):
                    os.unlink(fb)          # the state folder works again: a stale fallback marker must not outlive it
            except OSError:
                pass
            return True
    except (OSError, ValueError, TypeError):
        pass
    fb = _fb_marker_path(d)
    try:
        if _tmp_unsafe() or (os.path.lexists(fb) and _untrusted_fallback(fb)):
            return False
        write_json(fb, m)
        os.chmod(fb, 0o600)
        back = _read_marker_file(fb)
        return back is not None and back["state"] == m["state"] and back["resume_after"] == m["resume_after"]
    except (OSError, ValueError, TypeError):
        return False


def _remove_claim(d):
    fb = _fb_claim_path(d)
    for p in (_claim_path(d), fb):
        if p == fb and _untrusted_fallback(p):
            continue
        try:
            os.unlink(p)
        except OSError:
            pass


def _claim_once(d, ra):
    """O_EXCL claim, in the state folder, or in the /tmp fallback when the state folder cannot take it.
    -> "ok", "claimed" (already taken) or "error"."""
    fb = _fb_claim_path(d)
    places = [p for p in (_claim_path(d), fb) if not (p == fb and (_tmp_unsafe() or _untrusted_fallback(p)))]
    for p in places:
        if not os.path.lexists(p):
            continue
        # a claim left over from an older hold is stale (a new marker removes it, but be safe)
        try:
            with open(p, encoding="utf-8") as f:
                old = json.load(f)
            stale = isinstance(old, dict) and old.get("resume_after") != ra
        except (OSError, ValueError):
            stale = False
        if not stale:
            return "claimed"
        try:
            os.unlink(p)
        except OSError:
            return "claimed"
    for p in places:
        try:
            fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
        except FileExistsError:
            return "claimed"
        except OSError:
            continue
        try:
            os.write(fd, json.dumps({"resume_after": ra}).encode("utf-8"))
        except OSError:
            pass
        finally:
            os.close(fd)
        return "ok"
    return "error"


def _retry_hold_active(d, h, mode, now):
    """The "retry" part of the hold output while a hold is active."""
    if mode == "manual":
        return {"needed": False}          # a run started by hand is not a skipped scheduled run
    if mode == "retry":
        return {"run": False, "reason": "hold still active"}      # a retry run never creates a marker (no loops)
    ra = int(math.ceil(h["resume_after"]))
    try:
        # N-R7-1: read, decide and write the marker under one exclusive lock, so racing runs get one needed true
        with _RetryLock(d):
            return _retry_active_locked(d, ra, now)
    except _CannotLock:
        return {"needed": False, "marker_saved": False}      # fail safe: no follow-up; the next scheduled run resumes the check


def _retry_active_locked(d, ra, now):
    m = _read_marker(d)
    if m is None or m["resume_after"] != ra:
        # one marker per hold: a new hold (different resume_after) replaces the old marker and its claim
        m = {"resume_after": ra, "retry_at": ra + RETRY_DELAY_SECONDS, "state": "pending",
             "created_at": _et_epoch(now), "offered_at": int(now)}
        _remove_claim(d)
        if not _write_marker(d, m, now):
            return {"needed": False, "marker_saved": False}
    elif m["state"] == "pending":
        # R7 review (Claude run 7, #4): the first run that is told needed true holds a 10-minute lease, so a second
        # skipped run that starts at the same moment does not create a second follow-up routine. If the first run
        # dies before `retry-scheduled`, a later skipped run offers it again after the lease.
        off = _num_or_none(m.get("offered_at"))
        if off is not None and 0 <= now - off < RETRY_OFFER_LEASE_SECONDS:
            return {"needed": False, "state": "pending", "offered": True, "marker_saved": True}
        m["offered_at"] = int(now)
        if not _write_marker(d, m, now):
            return {"needed": False, "marker_saved": False}
    if m["state"] != "pending":
        return {"needed": False, "state": m["state"]}
    rt = m["resume_after"] + RETRY_DELAY_SECONDS
    return {"needed": True, "retry_at": rt, "retry_at_et": _et_epoch(rt), "state": "pending", "marker_saved": True}


def _retry_hold_over(d, mode, now):
    """The "retry" part of the hold output when no hold is active (None = no key)."""
    m = _read_marker(d)
    if mode in ("scheduled", "manual"):
        # a normal run happened first: the pending follow-up is cancelled
        if m is not None and m["state"] in ("pending", "scheduled"):
            try:
                with _RetryLock(d):
                    m = _read_marker(d)          # re-read under the lock
                    if m is None or m["state"] not in ("pending", "scheduled"):
                        return None
                    m["state"] = "superseded"
                    if _write_marker(d, m, now):
                        return {"superseded": True}
                    return {"superseded": False, "marker_saved": False}
            except _CannotLock:
                return {"superseded": False, "marker_saved": False}
        return None
    reasons = {"claimed": "already claimed", "superseded": "superseded", "expired": "expired"}
    if m is None:
        return {"run": False, "reason": "no retry pending"}
    if m["state"] in reasons:
        return {"run": False, "reason": reasons[m["state"]]}
    ra = m["resume_after"]
    # The follow-up is due ra + RETRY_DELAY_SECONDS, but a claim is allowed from ra (hold end + 3 s) on: the 2
    # minutes are a margin for a scheduler clock that runs behind this box. If it still fires before ra it is
    # told run false and is not consumed (the marker stays); the next scheduled run then supersedes the marker
    # and resumes the check.
    if now < ra:
        return {"run": False, "reason": "no retry pending"}
    try:
        with _RetryLock(d):
            m = _read_marker(d)          # re-read under the lock
            if m is None:
                return {"run": False, "reason": "no retry pending"}
            if m["state"] in reasons:
                return {"run": False, "reason": reasons[m["state"]]}
            ra = m["resume_after"]
            if now > ra + RETRY_WINDOW_SECONDS:
                m["state"] = "expired"
                _write_marker(d, m, now)
                return {"run": False, "reason": "expired"}
            res = _claim_once(d, ra)
            if res == "claimed":
                return {"run": False, "reason": "already claimed"}
            if res != "ok":
                return {"run": False, "reason": "could not claim"}
            m["state"] = "claimed"
            _write_marker(d, m, now)
            return {"run": True}
    except _CannotLock:
        return {"run": False, "reason": "could not claim"}


def hold(d, now_epoch=None, run_mode=None):
    """Report an active hold. `wait` reports new_hold true in the run where a hold starts (the routine then
    sends its one message); `hold`, run at the start of later runs, reports new_hold false.
    With run_mode (scheduled | manual | retry) the output also has a "retry" key: the one follow-up run
    after a hold that made a scheduled run skip (Eric, Dec 9 2026). Without run_mode the marker is not touched."""
    now = time.time() if now_epoch is None else now_epoch
    if not _finite(now):
        now = time.time()
    h = _hold_state(d, now)
    if h is None:
        out = {"hold": False}
        if run_mode:
            r = _safe_retry(_retry_hold_over, run_mode, d, run_mode, now)
            if r is not None:
                out["retry"] = r
        return out
    # the run where the hold started already got new_hold true from `wait`; later runs see false
    out = _hold_out(h, now, False)
    if run_mode:
        out["retry"] = _safe_retry(_retry_hold_active, run_mode, d, h, run_mode, now)
    return out


def _safe_retry(fn, mode, *args):
    """R7 review (Claude run 7, #1): an unexpected error in the marker / claim code must never turn an active hold
    into hold false. The hold part of the output stays; the retry part says no follow-up and no retry run."""
    try:
        return fn(*args)
    except Exception:
        if mode == "retry":
            return {"run": False, "reason": "error"}
        return {"needed": False, "error": True}


def retry_scheduled(d, now_epoch=None):
    """The bot created the one-time follow-up: marker pending -> scheduled."""
    now = time.time() if now_epoch is None else now_epoch
    if not _finite(now):
        now = time.time()
    try:
        with _RetryLock(d):          # N-R7-1: pending -> scheduled is atomic, only one caller gets ok true
            m = _read_marker(d)
            if m is None:
                return {"ok": False, "state": None}
            if m["state"] != "pending":
                return {"ok": False, "state": m["state"]}
            m["state"] = "scheduled"
            if not _write_marker(d, m, now):
                return {"ok": False, "state": "pending"}
            return {"ok": True, "state": "scheduled"}
    except _CannotLock:
        return {"ok": False, "state": None}      # fail safe: no follow-up; the next scheduled run resumes the check


def _write_hold_file(p, h, fallback=False):
    """Write hold h to p (moving a folder at p aside) and confirm by reading it back.
    For the /tmp fallback (fallback=True): a symlink or foreign file at p is never replaced, an existing
    file is tightened to mode 0600, and the file is created with mode 0600 (mkstemp), so other local users
    in shared /tmp cannot read or swap it."""
    try:
        if fallback:
            if os.path.lexists(p) and _untrusted_fallback(p):
                return False
            st = os.lstat("/tmp")
            if st.st_mode & _stat.S_IWOTH and not st.st_mode & _stat.S_ISVTX:
                return False      # a world-writable /tmp without the sticky bit is not safe for the fallback
            try:
                os.chmod(p, 0o600)
            except OSError:
                pass
        if os.path.isdir(p) and not os.path.islink(p):
            # a folder sits where the hold file goes: move it aside instead of losing the hold
            os.rename(p, p + ".not-a-file-%d" % int(time.time()))
        write_json(p, {k: v for k, v in h.items() if not k.startswith("_")})
        back = _read_hold_file(p)          # N-R2-7: confirm the hold is really on disk
        return isinstance(back, dict) and float(back["resume_after"]) >= float(h["resume_after"]) - 1
    except (OSError, ValueError, TypeError):
        return False


def _save_hold(d, resume_after, reason, source, now):
    old = _read_hold(d)
    if old is not None and now < float(old["resume_after"]) and float(old["resume_after"]) > resume_after:
        old = dict(old)
        old["_saved"] = True
        old["_where"] = "fallback" if old.get("_path") == _fallback_hold_path(d) else "state"
        return old
    h = {"resume_after": resume_after, "resume_after_et": _et_epoch(resume_after),
         "reason": reason, "source": source, "set_at": _et_epoch(now)}
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        pass
    ok = _write_hold_file(_hold_path(d), h)
    where = "state"
    if ok:
        # the primary hold is saved: drop an older fallback so it cannot outlive it
        fb = _fallback_hold_path(d)
        try:
            if os.path.isfile(fb) and not _untrusted_fallback(fb):
                os.unlink(fb)
        except OSError:
            pass
    else:
        # Boss 12:08 PM decision 4: primary hold not saved -> save it in the /tmp fallback
        ok = _write_hold_file(_fallback_hold_path(d), h, fallback=True)
        where = "fallback" if ok else "none"
    h = dict(h)
    h["_saved"] = ok
    h["_where"] = where
    return h


def _fresh_error_file(path, local_now):
    """Read the raw error text unless the file is missing, a directory, or older than RAW_MAX_AGE."""
    try:
        st = os.stat(path)
        if not os.path.isfile(path):
            return None, "error file is not a file"
        # compare with the real clock: --now-epoch is a test clock and may be far from the file time
        if time.time() - st.st_mtime > RAW_MAX_AGE:
            return None, "error file is older than %d s; ignored" % RAW_MAX_AGE
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read(), None
    except OSError:
        return None, "could not read the error file"


def wait(attempt, reset=None, now_epoch=None, retry_after=None, reset_24h=None, date=None,
         limit_window=None, remaining_24h=None, error_file=None, d=None, body_reset=None):
    if attempt < 1:
        raise PagesError("ATTEMPT starts at 1")
    # a huge attempt count must not overflow (the reported wait is capped at 900 s)
    attempt = min(attempt, 5)   # past 5 the guessed value is the same 900 s as attempt 5, as in v1.5
    d = d or os.path.dirname(os.path.abspath(__file__))
    local_now = time.time() if now_epoch is None else now_epoch
    if not _finite(local_now):
        local_now = time.time()
    notes = []
    reset_24h_all = []
    reset_24h_pairs = []
    if error_file:
        raw, why = _fresh_error_file(error_file, local_now)
        if raw is None:
            notes.append(why)
        else:
            p = parse_error_text(raw)
            # explicit values win over parsed ones
            retry_after = p.get("retry_after") if retry_after is None else retry_after
            reset = p.get("reset") if reset is None else reset
            reset_24h = p.get("reset_24h") if reset_24h is None else reset_24h
            reset_24h_all = p.get("reset_24h_all", [])
            reset_24h_pairs = p.get("reset_24h_pairs", [])
            body_reset = p.get("body_reset") if body_reset is None else body_reset
            remaining_24h = p.get("remaining_24h") if remaining_24h is None else remaining_24h
            date = p.get("date") if date is None else date
            limit_window = p.get("limit_window") if limit_window is None else limit_window
    if limit_window is not None and str(limit_window).lower() not in ("1s", "15m", "24h"):
        notes.append("limit window not recognised; ignored")
        limit_window = None
    if limit_window is not None:
        limit_window = str(limit_window).lower()

    h = _hold_state(d, local_now)
    if h is not None:
        out = {"wait_seconds": 0, "stop": True, "source": h.get("source") if h.get("source") in ("retry-after", "reset", "guessed") else "guessed",
               "resume_after": h["resume_after"], "resume_after_et": _hold_out(h, local_now, False)["resume_after_et"],
               "new_hold": False,
               "reason": "a rate-limit hold is active; make no X calls until resume_after"}
        if notes:
            out["notes"] = notes
        return out

    window_24h = limit_window == "24h"
    rem = _num_or_none(remaining_24h)
    exhausted_24h = rem is not None and rem == 0
    is_24h = window_24h or exhausted_24h

    date_epoch = _date_epoch(date)          # readable Date, however far from the box clock
    anchor = local_now if date_epoch is None else date_epoch
    if date is not None and date_epoch is None:
        notes.append("Date could not be used; local clock used")
    elif date_epoch is not None and _finite(local_now) and abs(date_epoch - local_now) > MAX_DATE_SKEW:
        # N-R3-1: a Date more than a day from the box clock is used only if it explains the absolute reset
        # times better than the box clock. Otherwise the Date is distrusted and the box clock is the anchor.
        abs_times = []
        # N-R4-3: vote only with the reset values this wait can actually use. On a 24-hour limit those are
        # the 24-hour resets (plus an HTTP-date retry-after); otherwise the 15-minute reset and body reset.
        vote_vals = [retry_after] if retry_after is not None and not _is_number_text(retry_after) else []
        if is_24h:
            vote_vals += [reset_24h] + list(reset_24h_all) + [pr.get("reset") for pr in reset_24h_pairs]
        else:
            vote_vals += [reset, body_reset]
        for v in vote_vals:
            e = _time_value(v) if v is not None else None
            if e is not None and e > 1e9:          # epoch-style absolute times only
                abs_times.append(e)

        def fits(a):
            return sum(1 for e in abs_times if -60 <= e - a <= MAX_VALID_WAIT)

        if abs_times and fits(date_epoch) > fits(local_now):
            notes.append("Date is more than a day from the local clock but fits the reset times better; Date used as the anchor")
        else:
            anchor = local_now
            notes.append("Date is more than a day from the local clock and does not fit the reset times better; local clock used")
    # retry-after first (delta seconds, or an HTTP date), validated
    raw_wait = None
    source = None
    ra_delta = None
    if retry_after is not None:
        ra = _delta_value(retry_after, anchor)
        if ra is None or ra > MAX_VALID_WAIT:
            notes.append("retry-after value not usable; ignored")
        else:
            ra_delta = ra
            raw_wait, source = ra, "retry-after"
    reset24_delta = None
    if is_24h:
        # Boss 12:08 PM decision 1 + N-R3-2: on a 24-hour limit, pick the 24-hour reset as follows.
        #  - If some scope is exhausted (remaining 0), use the later 24-hour reset among scopes whose own
        #    remaining is 0 or unknown (N-R2-3). If none of those scopes has a reset, use the later of all
        #    24-hour resets instead of guessing 24 h.
        #  - If no scope is exhausted (limit_window 24h only), use the later of all 24-hour resets.
        # Then hold until the LATER of retry-after and that 24-hour reset.
        pairs = list(reset_24h_pairs)
        known = {id(pr) for pr in pairs}
        for v in list(reset_24h_all) + [reset_24h]:
            if v is not None and not any(str(pr.get("reset")) == str(v) for pr in pairs):
                pairs.append({"scope": None, "remaining": None, "reset": v})
        any_exhausted = any(pr.get("remaining") == 0 for pr in pairs) or exhausted_24h
        pref = [pr for pr in pairs if pr.get("remaining") is None or pr.get("remaining") == 0] if any_exhausted else pairs
        cands = [e for e in (_time_value(pr.get("reset")) for pr in pref) if e is not None]
        if not cands:
            cands = [e for e in (_time_value(pr.get("reset")) for pr in pairs) if e is not None]
        valid = []
        for e in cands:
            delta = e - anchor
            if delta > MAX_VALID_WAIT:
                notes.append("reset value more than 25 hours away; ignored")
                continue
            valid.append(max(delta, 1.0))
        if valid:
            reset24_delta = max(valid)
        opts = []
        if ra_delta is not None:
            opts.append((ra_delta, "retry-after"))
        if reset24_delta is not None:
            opts.append((reset24_delta, "reset"))
        if opts:
            raw_wait, source = max(opts, key=lambda x: x[0])
        else:
            raw_wait, source = None, None
    elif raw_wait is None:
        order = [_time_value(v) for v in (reset, reset_24h, body_reset)]
        for e in order:
            if e is None:
                continue
            delta = e - anchor
            if delta > MAX_VALID_WAIT:
                notes.append("reset value more than 25 hours away; ignored")
                continue
            raw_wait, source = max(delta, 1.0), "reset"
            break

    if is_24h or (raw_wait is not None and raw_wait > CAP_SECONDS):
        if raw_wait is None:
            hold_len = MAX_HOLD_SECONDS if is_24h else 60 * 2 ** (attempt - 1)
            source = "guessed"
        else:
            hold_len = int(math.ceil(raw_wait)) + SKEW_SECONDS
        hold_len = min(hold_len, MAX_HOLD_SECONDS)
        if window_24h:
            reason = "24-hour limit window"
        elif exhausted_24h:
            reason = "24-hour limit exhausted (remaining 0)"
        else:
            reason = "wait of %d s is longer than %d s" % (int(math.ceil(raw_wait)), CAP_SECONDS)
        resume = int(math.ceil(local_now + hold_len))
        saved = _save_hold(d, resume, reason, source, local_now)
        ra_saved = saved["resume_after"]
        hold_saved = saved.get("_saved", True)
        out = {"wait_seconds": 0, "stop": True, "source": source, "resume_after": ra_saved,
               "resume_after_et": _et_epoch(ra_saved), "new_hold": hold_saved,   # the active-hold check above returned already
               "reason": reason, "hold_saved": hold_saved,
               "hold_saved_in": saved.get("_where", "state")}
        if saved.get("_where") == "fallback":
            notes.append("the hold file in the state folder could not be saved; saved in the /tmp fallback hold instead")
        elif not hold_saved:
            notes.append("the hold could not be saved anywhere; next run will not see it")
        if notes:
            out["notes"] = notes
        return out

    if raw_wait is None:
        secs, source = min(CAP_SECONDS, 60 * 2 ** (attempt - 1)), "guessed"   # 900 s cap, as in v1.5/r1
    else:
        secs = min(CAP_SECONDS, int(math.ceil(raw_wait)) + SKEW_SECONDS)
    out = {"wait_seconds": secs, "stop": attempt > MAX_ATTEMPTS, "source": source}
    if out["stop"]:
        out["message"] = "X asked to slow down too many times; stop now and resume next run today"
    if notes:
        out["notes"] = notes
    return out


# ---- capture ----

_KEEP_IDS = r"(x-request-id|x-transaction-id)\s*[:=]\s*[\"']?([A-Za-z0-9-]{1,80})"
_SENSITIVE_HDR = (r"(?:proxy-)?authorization|(?:set-)?cookie|x-csrf-token|csrf[-_]?token|x-api-key|api[-_ ]?key|"
                  r"x-auth-token|bearer[-_]?token")
_SENSITIVE_KEYS = (r"access[-_]?token(?:[-_]?secret)?|refresh[-_]?token|id[-_]?token|oauth[-_]?(?:token|token[-_]?secret|"
                   r"consumer[-_]?(?:key|secret)|signature|nonce)|api[-_]?key|client[-_]?secret|consumer[-_]?secret|"
                   r"bearer[-_]?token|pagination[-_]?token|next[-_]?token|previous[-_]?token|csrf[-_]?token|"
                   r"x-csrf-token|password|passwd|secret|token|pin|session(?:[-_]?id)?|auth[-_]?token|guest[-_]?id|"
                   r"ct0|kdt|twid|personalization_id|jwt(?:[-_]?token)?")


def _open_stack(text):
    """Nesting state of text: list of open brackets, and the open quote char (or None)."""
    stack, instr = [], None
    for ch in text:
        if instr:
            if ch == instr:
                instr = None
        elif ch in ('"', "'"):
            instr = ch
        elif ch in ('{', '['):
            stack.append(ch)
        elif ch == '}' and stack and stack[-1] == '{' and instr is None:
            stack.pop()
        elif ch == ']' and stack and stack[-1] == '[' and instr is None:
            stack.pop()
    return stack, instr


def _hdr_line_repl(m):
    """Sensitive header to the end of its line -> redacted (N-R2-4: also when the header follows other text).
    Closing quotes/brackets at the end of the line are kept only when they close a string/bracket that was
    opened on this line before the header, e.g. {"cookie":"a=1"} or ["Cookie: a=1"]."""
    rest = m.group(3)
    body = rest.rstrip(" \t")
    trail_ws = rest[len(body):]
    k = len(body)
    while k > 0 and body[k - 1] in "\"'}],":
        k -= 1
    value, tail = body[:k], body[k:]
    line_start = m.string.rfind("\n", 0, m.start(2)) + 1
    stack, instr = _open_stack(m.string[line_start:m.start(3)])
    keep_from = len(tail)
    for j in range(len(tail) - 1, -1, -1):
        c = tail[j]
        if c == ',':
            keep_from = j; continue   # JSON separator before the closers, e.g. {"cookie": "a=1",\n "x": 2}
        if instr is not None:
            if c == instr:
                instr = None; keep_from = j; continue
            continue          # a bracket inside an open string is literal text, not a closer
        if stack and ((c == '}' and stack[-1] == '{') or (c == ']' and stack[-1] == '[')):
            stack.pop(); keep_from = j; continue
        break
    return m.group(1) + m.group(2) + "[redacted]" + tail[keep_from:] + trail_ws


def redact(text):
    """Remove credentials from raw error text. Timing headers, x-request-id and ordinary ids are kept."""
    kept = []

    def keep(m):
        kept.append(m.group(0))
        return "\x00KEEP%d\x00" % (len(kept) - 1)

    text = re.sub(_KEEP_IDS, keep, text, flags=re.I)
    # whole-line / whole-value headers: authorization (any scheme), cookie, api key, csrf
    text = re.sub(r"(?im)(^|[\s,;{(\[:\"'])([\"']?(?:" + _SENSITIVE_HDR + r")[\"']?[ \t]*[:=][ \t]*)(.*)$", _hdr_line_repl, text)
    def quoted_hdr(m):
        if m.string[m.start(2):].startswith("[redacted]"):
            return m.group(0)          # already redacted by the whole-line rule; don't eat its "]"
        return m.group(1) + "[redacted]"

    text = re.sub(r"([\"'](?:" + _SENSITIVE_HDR + r")[\"']\s*:\s*)(\"(?:[^\"\\]|\\.)*\"|'(?:[^'\\]|\\.)*'|[^,}\]\n]+)",
                  quoted_hdr, text, flags=re.I)
    text = re.sub(r"(?i)\b(bearer|basic|token)\s+[^\s\"',;}&]+", r"\1 [redacted]", text)
    text = re.sub(r"(?is)<(token|secret|password|api[-_]?key|access[-_]?token)>(.*?)</\1>", r"<\1>[redacted]</\1>", text)
    text = re.sub(r"(?i)\b(oauth_[a-z_]+)\s*=\s*(\"[^\"]*\"|'[^']*'|[^,\s&]+)", r"\1=[redacted]", text)
    # sensitive key/value pairs in headers, JSON, query strings
    text = re.sub(r"(?i)(?<![A-Za-z0-9_-])((?:" + _SENSITIVE_KEYS + r")[\"']?\s*[:=]\s*)(\"(?:[^\"\\]|\\.)*\"|'(?:[^'\\]|\\.)*'|[^\s\"',;}&]+)",
                  r"\1[redacted]", text)
    # credentials inside URLs: scheme://user:pass@host
    text = re.sub(r"(://)[^/\s:@\"']+:[^/\s@\"']+@", r"\1[redacted]@", text)
    # stray long tokens (Boss 12:08 PM decision 2, middle ground): an unlabeled token-like string of 20+
    # characters in base64, base64url, hex or JWT shape is redacted. Host names, x-request-id,
    # x-transaction-id, media types, hyphenated words and short or numeric ids stay readable.
    def _is_host(core):
        labels = core.split(".")
        if len(labels) < 2 or not re.fullmatch(r"[A-Za-z]{2,24}", labels[-1]):
            return False
        for lab in labels:
            if not re.fullmatch(r"[A-Za-z0-9-]+", lab) or len(lab) > 63:
                return False
            # a long label that mixes letters and digits at random is a token, not a host label
            if len(lab) >= 20 and re.search(r"\d", lab) and re.search(r"[A-Za-z]", lab) \
                    and not re.fullmatch(r"[a-z]+\d*|[A-Z]+\d*|\d+[a-z]+|\d+[A-Z]+", lab.replace("-", "")):
                return False
            if re.search(r"\d", lab) and len(lab) >= 8 \
                    and not all(re.fullmatch(r"[A-Za-z]+\d{0,2}|\d{1,3}", x) for x in lab.split("-")):
                return False      # ip-10-0-12-34, ec2-54-123-45-67, compute-1 style labels are hosts (N-R4-2)
        return True

    FILE_EXTS = {"json", "txt", "csv", "md", "py", "log", "bak", "html", "yaml", "yml", "jsonl", "tsv", "sh"}

    def _is_filename(core):
        """A dotted name whose last part is a known file extension and whose other labels are words,
        dates or short numbers (followers-2026-12-08.json) is a file name, not a token."""
        labels = core.split(".")
        if len(labels) < 2 or labels[-1].lower() not in FILE_EXTS:
            return False
        for lab in labels[:-1]:
            parts = [x for x in lab.split("-") if x]
            if not parts or not all(re.fullmatch(r"[A-Za-z]+|\d{1,8}|[A-Za-z]+\d{1,4}|\d{1,4}[A-Za-z]+", x)
                                    for x in parts):
                return False
        return True

    PATH_WORDS = {"users", "user", "followers", "following", "by", "username", "account", "accounts", "tweets",
                  "lists", "spaces", "likes", "timeline", "search", "oauth", "oauth2", "token", "api", "me",
                  "tmp", "var", "usr", "local", "lib", "bin", "etc", "home", "opt", "srv", "mnt", "workspace",
                  "state", "unfollow-karma", "unfollow", "karma", "gen", "pages", "site-packages", "blocked",
                  "muting", "dm_events", "media", "lookup", "recent", "all", "ids", "id", "v1", "v2"}

    EXTRA_ORDINARY_WORDS = {"status", "downloads", "report", "final", "uploads", "upload", "files", "file", "docs",
                            "documents", "data", "logs", "log", "src", "lib", "cache", "config", "static", "assets",
                            "images", "img", "public", "private", "projects", "project", "work", "backup", "archive",
                            "reports", "output", "input", "results", "scratch", "release", "releases",
                            "staging", "prod", "dev", "test", "tests", "build"}
    ORDINARY_PATH_WORDS = PATH_WORDS | EXTRA_ORDINARY_WORDS

    def _letters_token(cx):
        """N-R6-2: an all-letter mixed-case segment of 12+ chars whose case pieces are short on average
        (AbCdEfGhIjKl..., wJalrXUtnFEMI, bPxRfiCYEXAMPLEKEY). CamelCase names have longer pieces."""
        if len(cx) < 12 or not re.fullmatch(r"[A-Za-z]+(?:[-_][A-Za-z]+)*", cx) \
                or not re.search(r"[a-z]", cx) or not re.search(r"[A-Z]", cx):
            return False
        pieces = [m for q in re.split(r"[-_]", cx) for m in re.findall(r"[A-Z][a-z]*|[a-z]+", q)]
        return bool(pieces) and sum(len(m) for m in pieces) / len(pieces) < 3.0

    _SEQ_ROWS = ("qwertyuiop", "asdfghjkl", "zxcvbnm", "abcdefghijklmnopqrstuvwxyz")
    _SEQ_RUNS = {r[i:i + 5] for r in _SEQ_ROWS + tuple(x[::-1] for x in _SEQ_ROWS) for i in range(len(r) - 4)}

    def _seq_run(letters):
        """N-R7-4a: 5 or more consecutive characters of a keyboard row or the alphabet (either direction)."""
        return any(letters[i:i + 5] in _SEQ_RUNS for i in range(len(letters) - 4))

    def _word_like(q):
        """N-R6-3a: a short lower-case word (vowel ratio >= 0.3, no run of 4+ consonants, no 3-letter alphabet run
        such as abc / klm), as opposed to a chunk of a random token (klmnopqr, bcdefghij, abcdef, xyzqrstu)."""
        if not re.fullmatch(r"[a-z]{1,14}", q):
            return False
        if sum(1 for c in q if c in "aeiou") / len(q) < 0.3 or re.search(r"[^aeiou]{4,}", q):
            return False
        return not any(ord(q[i + 1]) - ord(q[i]) == 1 and ord(q[i + 2]) - ord(q[i + 1]) == 1 for i in range(len(q) - 2))

    def _known_path_word(x):
        xl = x.lower()
        if xl in PATH_WORDS or _is_filename(x):
            return True
        if re.fullmatch(r"\d+(?:\.\d+)*", xl) or re.fullmatch(r"[A-Za-z][a-z]{0,7}\d{1,2}(?:\.\d+)*", x):
            return True          # api versions and short numbers: 2, 1.1, python3.12 (N-R6-1: short words only)
        return any(part in PATH_WORDS for part in re.split(r"[-_]", xl)) and \
            all(part in PATH_WORDS or part.isdigit() for part in re.split(r"[-_]", xl) if part)

    def _dashed_name(core):
        """Hyphen-separated words, dates or short numbers (followers-2026-12-08, max-age-100000).
        A base64url token with a stray hyphen has mixed-case / letter-digit parts and fails this."""
        if not re.fullmatch(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)+", core):
            return False
        if _letters_token(core):
            return False          # N-R7-4b: hyphen-separated all-letter mixed-case token (aBcDeFgHiJkLmN-xYzAbC), not a name
        parts = core.split("-")
        if not any(re.search(r"[A-Za-z]{3,}", x) for x in parts):
            return False
        return all(re.fullmatch(r"[A-Za-z]+|\d{1,8}|[A-Za-z]+\d{1,4}|\d{1,4}[A-Za-z]+", x) for x in parts)

    def _token_like(core):
        if len(core) < 20:
            return False
        if not (re.search(r"[A-Za-z]", core) and re.search(r"\d", core)):
            return False          # pure words or pure digits (ids) are not token-like
        if core.startswith("eyJ"):
            return True           # JWT / base64url JSON header
        if "." in core:
            segs = [x for x in core.split(".") if x]
            if len(segs) >= 2 and all(len(x) >= 8 for x in segs) and \
                    all(re.search(r"\d", x) or (re.search(r"[a-z]", x) and re.search(r"[A-Z]", x)) for x in segs):
                return True       # dotted token (JWT without eyJ, dotted base64url)
            return False
        return True

    def stray(m):
        s = m.group(0)
        core = s.rstrip(".")
        trail = s[len(core):]
        if s.isdigit():
            return s
        if re.fullmatch(r"(?:application|text|image|audio|video|multipart)/[A-Za-z0-9.+-]+", s):
            return s          # media types such as application/problem+json are not secrets
        if "." in core and (_is_host(core) or _is_filename(core)):
            return s
        if "/" in s:
            parts = [x for x in s.split("/") if x]
            harmless = lambda x: (x.isdigit() or
                                  (bool(re.search(r"[A-Za-z]{3,}", x)) and not re.search(r"\d", x)
                                   and not re.search(r"[+=%]", x) and not _letters_token(x)) or
                                  _dashed_name(x))
            if all(harmless(x) for x in parts):
                return s
            if "+" in s or "=" in s or "%" in s:
                return "[redacted]"
            # N-R4-1: a slash-split base64 token can start with "/", and it can sit in a URL path after the host.
            # The URL scheme/host prefix ("https://host", "//host") is kept; the rest is judged on its own.
            pre = s[:len(s) - len(s.lstrip("/"))] if s.startswith("//") else ""
            rest = s[len(pre):]
            um = re.match(r"([A-Za-z0-9.-]+\.[A-Za-z]{2,24})(?=/|$)", rest)
            if um and (_is_host(um.group(1))) and (len(pre) >= 2 or "/" in rest[len(um.group(1)):]):
                # also a bare host followed by a path, e.g. ec2-...amazonaws.com/some/path (Claude R5 review)
                pre, rest = pre + um.group(1) + "/", rest[len(um.group(1)) + 1:]
            rparts = [x for x in rest.split("/") if x]
            if all(harmless(x) for x in rparts):
                return s
            def _seg_token(x):
                """A path segment that looks like part of a base64 token: 8+ chars with letters and digits and
                no word-like lower-case part, or 12+ chars with mixed upper/lower case runs and no
                CamelCase word structure."""
                cx = x.rstrip(".")
                if not re.fullmatch(r"[A-Za-z0-9_.+=%-]+", cx) or _is_filename(cx) or _known_path_word(cx):
                    return False
                dotted = [q for q in cx.split(".") if q]
                if len(dotted) >= 2 and cx.startswith("eyJ"):
                    return True               # JWT in a path (Claude R5 review)
                if len(dotted) >= 2 and all(len(q) >= 8 and re.search(r"[A-Za-z]", q) and re.search(r"\d", q) for q in dotted):
                    return True               # dotted base64url token in a path
                parts = [q for q in re.split(r"[-_]", cx) if q]
                if any(q.lower() in PATH_WORDS for q in parts):
                    return False
                # N-R7-4b: checked before the name-part rule, so a hyphen token of short case pieces is not exempted as a
                # name. Underscore-separated parts that are each a capitalised word (Jo_Li_Wu_Zhao) are a user name and are
                # left to the name-part rule below (Claude run 8, #4).
                if _letters_token(cx) and not ("_" in cx and all(re.fullmatch(r"[A-Z][a-z]+", q)
                                                                  for q in re.split(r"_", cx))):
                    return True
                # N-R7-4a: a single lower-case letters+digits segment of 10+ chars whose letters hold a run of 5 keyboard-row
                # or alphabet characters (abcdefgh12345, qwertyuiop12345) is a token; user12345, ericstarr99 are not
                if len(parts) == 1 and len(cx) >= 10 and re.fullmatch(r"[a-z]+\d+", cx) \
                        and _seq_run(re.match(r"[a-z]+", cx).group(0)):
                    return True
                # N-R6-3b: underscore / hyphen user names made of short name-like parts (Sound_Minds_AI, X9_alpha_beta)
                name_part = lambda q: len(q) <= 12 and (
                    re.fullmatch(r"[a-z]+\d{0,4}|[A-Z][a-z]*\d{0,4}|[A-Z]{1,5}\d{0,4}|[A-Za-z]\d{1,4}", q) is not None)
                # R7 review (Claude run 7, #6): at most one part may carry digits (X9_alpha_beta yes, AB12-CD34-EF56 no)
                if len(parts) >= 2 and all(name_part(q) for q in parts) \
                        and sum(1 for q in parts if re.search(r"\d", q)) <= 1:
                    return False
                # N-R6-2: all-letter mixed-case token whose case pieces are short (AbCdEfGhIjKl..., wJalrXUtnFEMI)
                if _letters_token(cx):
                    return True
                # N-R6-1: a long single lower-case letters+digits word is a token, not a user name (max 15 chars)
                if len(parts) == 1 and len(cx) >= 16 and re.fullmatch(r"[a-z]+\d+", cx):
                    return True
                if len(cx) >= 8 and re.search(r"[A-Za-z]", cx) and re.search(r"\d", cx) \
                        and not all(re.fullmatch(r"[a-z]+|\d+|[a-z]+\d+", q) for q in parts) \
                        and not re.fullmatch(r"(?:[A-Z][a-z]+)+\d{0,4}", cx) \
                        and not re.fullmatch(r"(?:[A-Z][a-z]*|[a-z]+)(?:_(?:[A-Z][a-z]*|[a-z]+))*\d{0,4}", cx):
                    return True
                runs = re.findall(r"[a-z]+|[A-Z]+", cx)
                # R7: a CamelCase name may end in a 2-3 letter acronym (SoundMindsAI) when the run before it is a
                # short lower-case chunk without a 4-consonant run; a long non-word chunk before the capitals still counts as a token
                run_ok = lambda i, q: (len(q) == 1 or q.islower() or (q[0].isupper() and q[1:].islower())
                                       or (i == len(runs) - 1 and i > 0 and q.isupper() and len(q) <= 3
                                           and len(cx) <= 24 and runs[i - 1].islower() and len(runs[i - 1]) <= 8
                                           and not re.search(r"[^aeiou]{4,}", runs[i - 1])))
                if len(cx) >= 12 and re.search(r"[a-z]", cx) and re.search(r"[A-Z]", cx) \
                        and not all(run_ok(i, q) for i, q in enumerate(runs)):
                    return True
                return False

            def _path_like_here():
                if len(pre) >= 2:
                    return True               # URL path after //host
                if s.startswith("/") and len(rparts) >= 3 \
                        and sum(1 for x in rparts if _known_path_word(x)) >= 2 \
                        and not any(_seg_token(x) for x in rparts):
                    return True               # absolute file path such as /usr/local/lib/...
                if any(_known_path_word(x) for x in rparts):
                    return True
                return False

            if _path_like_here():
                lead = "/" if s.startswith("/") and not pre else ""
                segs = rest.lstrip("/").split("/")
                flags = [_seg_token(x) for x in segs]
                # neighbouring segments around a token segment belong to the same slash-split token when they
                # are base64-alphabet pieces of 6+ chars that are not known path words or plain numbers
                def _piece_base(x):
                    return not (len(x) < 6 or re.fullmatch(r"[A-Za-z0-9_+-]+", x) is None
                                or _known_path_word(x) or x.isdigit())

                def _ordinary(x):
                    """N-R5-3 / N-R6-3a: an ordinary word (extended allow-list, or a short word-like lower-case word;
                    hyphen-joined: ALL parts must be) next to a token-looking segment stays readable."""
                    if x.lower() in ORDINARY_PATH_WORDS:
                        return True
                    parts = [q for q in re.split(r"[-_]", x) if q]
                    if bool(parts) and all(q in ORDINARY_PATH_WORDS or _word_like(q) for q in parts):
                        return True
                    # N-R7-4e: real directory names (qa-pr527, kb-indexer, wt-staging-1209, tpl-pages): 2+ parts, every part
                    # an ordinary / word-like word, a 2-3 letter lower-case abbreviation, a 1-4 letter prefix + 1-6 digits,
                    # or digits. At most one part carries digits, and at least one part is "strong" (a word, or a digit part),
                    # so ab12-cd34 and ab-cd stay token chunks.
                    if len(parts) < 2 or len(parts) != len([q for q in re.split(r"[-_]", x)]):
                        return False
                    strong = digits = 0
                    for q in parts:
                        if q in ORDINARY_PATH_WORDS or (len(q) >= 4 and _word_like(q)):
                            strong += 1
                        elif re.fullmatch(r"[a-z]{1,4}\d{2,6}|\d{2,6}", q):   # 2+ digits (Claude run 8, #4: ab-cd3 is a chunk)
                            strong += 1
                            digits += 1
                        elif not re.fullmatch(r"[a-z]{2,3}", q):
                            return False
                    return strong >= 1 and digits <= 1

                def _piece(x):
                    # a lower-case chunk that is not word-like is still treated as part of a slash-split
                    # token (Claude R6 review)
                    return _piece_base(x) and not _ordinary(x)
                # R7 review (Claude run 7, #2): a work list, so a long run of piece-like segments is expanded in
                # linear time (the old repeated full passes were quadratic when the token sat at the far end).
                # Each newly flagged segment makes its two neighbours worth another look.
                work = [i for i, f in enumerate(flags) if f]
                while work:
                    j = work.pop()
                    for i in (j - 1, j + 1):
                        if i < 0 or i >= len(segs) or flags[i]:
                            continue
                        left = i > 0 and flags[i - 1]
                        right = i + 1 < len(segs) and flags[i + 1]
                        # N-R6-3c: an ordinary (non-core) word sandwiched between two token segments is part of it
                        # N-R7-4c: a short (3-5 char) segment sandwiched between two token segments is flagged too, unless it
                        # is a known path word, digits, or an ordinary / word-like word
                        short_mid = (left and right and 3 <= len(segs[i]) <= 5
                                     and re.fullmatch(r"[A-Za-z0-9_+-]+", segs[i]) is not None
                                     and not _known_path_word(segs[i]) and not segs[i].isdigit()
                                     and not _ordinary(segs[i]))
                        if ((left or right) and _piece(segs[i])) or (left and right and _piece_base(segs[i])) or short_mid:
                            flags[i] = True
                            work.append(i)
                return pre + lead + "/".join("[redacted]" if f else x for x, f in zip(segs, flags)) + trail
            return pre + "[redacted]" + trail   # base64 token split by slashes (Claude R4 review, N-R4-1)
        if _dashed_name(core) and not core.startswith("eyJ"):
            return s          # hyphenated words such as followers-2026-12-08
        if _token_like(core):
            return "[redacted]" + trail
        if "=" in s and "+" not in s and "/" not in s:
            k, _, v = s.partition("=")
            word = lambda x: re.fullmatch(r"[A-Za-z0-9_.\-]*", x) is not None and not re.search(r"\d{6,}", x)
            if word(k) and word(v) and re.search(r"[A-Za-z]{3,}", s):
                return s
        return "[redacted]"
    text = re.sub(r"\bsk-[A-Za-z0-9_\-]{16,}", "[redacted]", text)
    text = re.sub(r"[A-Za-z0-9_\-+/=%.]{20,}", stray, text)
    for i, k in enumerate(kept):
        text = text.replace("\x00KEEP%d\x00" % i, k)
    return text


_CAP_SEP = re.compile(r"^--- capture (\S+) sha256=([0-9a-f]{64}) ---\s*$")


def capture(d, path, now=None):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            raw = f.read()
    except OSError:
        raise PagesError("could not read the error file")
    t = now_et(now)
    p = parse_error_text(raw)
    yn = lambda b: "yes" if b else "no"
    norm = normalize_error_text(raw)
    found = {"retry_after": "retry_after" in p,
             "x_rate_limit": bool(re.search(r"x-rate-limit-", norm, re.I)),
             "header_24hour": bool(re.search(r"x-(?:app|user)-limit-24hour", norm, re.I)),
             "date": "date" in p,
             "limit_window": p.get("limit_window", "unknown")}
    line = ("retry-after present: %s; x-rate-limit-* present: %s; 24-hour header present: %s; "
            "Date present: %s; limit_window: %s" % (yn(found["retry_after"]), yn(found["x_rate_limit"]),
                                                    yn(found["header_24hour"]), yn(found["date"]),
                                                    found["limit_window"]))
    body = redact(normalize_error_text(raw, drop_envelope=True)).rstrip("\n") + "\n" + line + "\n"
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    out_path = os.path.join(d, "429-capture-%s.txt" % t.strftime("%Y-%m-%d"))
    blocks = []
    if os.path.isfile(out_path):
        with open(out_path, encoding="utf-8", errors="replace") as f:
            prev = f.read()
        cur = None
        for ln in prev.split("\n"):
            m = _CAP_SEP.match(ln)
            if m:
                cur = []
                blocks.append((m.group(2), cur))
            elif cur is not None:
                cur.append(ln)
        if blocks and blocks[-1][0] == digest:
            return {"saved": out_path, "found": found, "duplicate": True}
        if not blocks and prev.strip():
            # a v1.6 (first revision) capture file without block markers
            blocks = [("legacy", prev.split("\n"))]
    os.makedirs(d, exist_ok=True)
    sep = "--- capture %s sha256=%s ---\n" % (iso_et(t), digest)
    with open(out_path, "a", encoding="utf-8") as f:
        if blocks and blocks[0][0] == "legacy":
            f.write("\n")
        elif blocks:
            f.write("\n")
        f.write(sep + body)
    return {"saved": out_path, "found": found}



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


def save_raw(path):
    """Boss 12:08 PM decision 3: save the raw connector 429 error text (stdin) to PATH with mode 0600,
    so other local users cannot read it. Any existing file at PATH, or a symlink planted there, is removed
    first, and the file is created exclusively with mode 0600."""
    data = sys.stdin.buffer.read()
    path = os.path.abspath(path)
    try:
        if os.path.lexists(path):
            if os.path.isdir(path) and not os.path.islink(path):
                raise PagesError("the raw error path is a folder")
            os.unlink(path)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            os.write(fd, data)
        finally:
            os.close(fd)
        os.chmod(path, 0o600)
    except OSError as ex:
        raise PagesError("could not save the raw error file (%s)" % type(ex).__name__)
    return {"saved": path, "mode": oct(os.stat(path).st_mode & 0o777), "bytes": len(data)}


if __name__ == "__main__":
    a = sys.argv[1:]
    opts = {}
    KNOWN_FLAGS = ("--dir", "--now", "--reset", "--now-epoch", "--retry-after", "--reset-24h", "--date",
                   "--limit-window", "--limit-24h-remaining", "--error-file", "--run-mode")
    for flag in KNOWN_FLAGS:
        if flag in a:
            k = a.index(flag)
            # N-R7-7: a flag with no value (or followed by another flag) is a clean error, not a traceback
            if k + 1 >= len(a) or (a[k + 1].startswith("--") and a[k + 1] in KNOWN_FLAGS):
                fail("%s needs a value" % flag)
            opts[flag] = a[k + 1]; del a[k:k + 2]
    d = opts.get("--dir", os.path.dirname(os.path.abspath(__file__)))
    now = opts.get("--now")
    if not a:
        fail("usage: pages.py start|add|wait|hold|capture|save-raw|status|assemble ...")
    # timing flags are passed on as text; wait() validates them and never fails on a bad value
    raw_opt = lambda f: opts.get(f)

    def num(f):
        v = _num_or_none(opts.get(f))
        return v
    try:
        cmd = a[0]
        if cmd == "start":
            out = start(d, a[1], a[2], now)
        elif cmd == "add":
            out = add(d, a[1], a[2], a[3], now)
        elif cmd == "wait":
            try:
                att = int(a[1])
            except (ValueError, IndexError):
                raise PagesError("ATTEMPT must be a whole number starting at 1")
            try:
                out = wait(att, raw_opt("--reset"), num("--now-epoch"), raw_opt("--retry-after"), raw_opt("--reset-24h"),
                           raw_opt("--date"), raw_opt("--limit-window"), raw_opt("--limit-24h-remaining"),
                           raw_opt("--error-file"), d)
            except PagesError:
                raise
            except Exception as ex:      # never exit non-zero on bad timing input: fall back to the guessed backoff
                out = {"wait_seconds": min(CAP_SECONDS, 60 * 2 ** (min(max(att, 1), 5) - 1)),
                       "stop": att > MAX_ATTEMPTS, "source": "guessed",
                       "notes": ["internal error while reading timing values (%s); guessed backoff used" % type(ex).__name__]}
        elif cmd == "hold":
            mode = opts.get("--run-mode")
            if mode is not None and mode not in RUN_MODES:
                raise PagesError("--run-mode must be scheduled, manual or retry")
            try:
                out = hold(d, num("--now-epoch"), mode)
            except Exception as ex:
                out = {"hold": False, "notes": ["could not read the hold file (%s)" % type(ex).__name__]}
                if mode == "retry":
                    out["retry"] = {"run": False, "reason": "error"}
        elif cmd == "retry-scheduled":
            out = retry_scheduled(d, num("--now-epoch"))
        elif cmd == "capture":
            out = capture(d, a[1], now)
        elif cmd == "save-raw":
            out = save_raw(a[1])
        elif cmd == "status":
            out = status(d, a[1])
        elif cmd == "assemble":
            out = assemble(d, a[1], now)
        else:
            fail("unknown command")
        print(json.dumps(out, ensure_ascii=False))
    except (PagesError, ValueError, IndexError) as ex:
        fail(str(ex))
