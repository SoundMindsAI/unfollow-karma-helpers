# Unfollow Karma helpers v1.5
"""Shared helpers: ET time, snapshot loading, atomic JSON writes. No network, no secrets."""
import glob, json, os, re, sys, tempfile
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
HANDLE_RE = re.compile(r"[A-Za-z0-9_]{1,15}")


def norm_handle(h):
    h = str(h or "").strip().lstrip("@")
    if not HANDLE_RE.fullmatch(h):
        raise ValueError("not a valid X handle")
    return h.lower()


def handle_link(h):
    """Render a handle as a clickable markdown link: [@handle](https://x.com/handle)."""
    h = str(h or "").strip().lstrip("@")
    return "[@%s](https://x.com/%s)" % (h, h)


def now_et(now=None):
    """Current time in America/New_York. `now` may be an ISO string or datetime
    (naive values are taken as ET). Used for tests; real runs pass nothing."""
    if now is None:
        return datetime.now(ET)
    if isinstance(now, str):
        now = datetime.fromisoformat(now)
    if now.tzinfo is None:
        return now.replace(tzinfo=ET)
    return now.astimezone(ET)


def iso_et(dt):
    return now_et(dt).isoformat(timespec="seconds")


def fmt_detection(iso):
    """'2026-11-29T07:58:12-05:00' -> 'Nov 29, 2026, 7:58 AM EST' (EDT in summer)."""
    dt = now_et(iso)
    hour = dt.hour % 12 or 12
    return "%s %d, %d, %d:%02d %s %s" % (dt.strftime("%b"), dt.day, dt.year, hour, dt.minute,
                                         "AM" if dt.hour < 12 else "PM", dt.tzname())


def fmt_day(day):
    d = datetime.fromisoformat(day)
    return "%s %d, %d" % (d.strftime("%b"), d.day, d.year)


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def write_json(path, obj):
    """Atomic write: temp file in the same folder, then rename."""
    d = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=d, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def load_snapshots(d, key, upto=None, before=None):
    """[(date, data)] sorted by date, for YYYY-MM-DD.json files in d whose data has `key`.
    upto: include dates <= upto. before: include dates < before. Unreadable files are skipped."""
    out = []
    for f in sorted(glob.glob(os.path.join(d, "*.json"))):
        n = os.path.basename(f)[:-5]
        if not DATE_RE.fullmatch(n):
            continue
        if upto is not None and n > upto:
            continue
        if before is not None and n >= before:
            continue
        try:
            data = read_json(f)
        except (OSError, ValueError):
            continue
        if isinstance(data, dict) and isinstance(data.get(key), list):
            out.append((n, data))
    return out


def latest_snapshot(d, key, before=None, upto=None):
    """The last (date, data) that load_snapshots(d, key, upto, before) would return, or None.
    Candidates are picked by file NAME, then read newest-first until one is readable and has
    `key` as a list, so only one file is normally loaded."""
    names = []
    for f in glob.glob(os.path.join(d, "*.json")):
        n = os.path.basename(f)[:-5]
        if not DATE_RE.fullmatch(n):
            continue
        if upto is not None and n > upto:
            continue
        if before is not None and n >= before:
            continue
        names.append(n)
    for n in sorted(names, reverse=True):
        try:
            data = read_json(os.path.join(d, n + ".json"))
        except (OSError, ValueError):
            continue
        if isinstance(data, dict) and isinstance(data.get(key), list):
            return (n, data)
    return None


def fail(msg, code=2):
    print(json.dumps({"error": msg}))
    sys.exit(code)
