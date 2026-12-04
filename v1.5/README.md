# Unfollow Karma helpers, v1.5

The eight files in `helpers/` are what the Unfollow Karma template setup installs into the owner's bot folder. They are plain Python 3 (standard library only) and a blank `watch.json`.

- `common.py`: ET time, snapshot loading, atomic JSON writes.
- `daily.py`: the daily check (counts, logs, message text).
- `gen.py`: multi-day full checks for large accounts.
- `pages.py`: follower and following page files.
- `new_follows.py`, `quick_unfollow.py`, `watch.py`: new follows, quick unfollows, the private watch list.
- `watch.json`: an empty watch list. Setup writes it only if it doesn't already exist.

These files make no network calls and never post to X. Setup downloads them from raw.githubusercontent.com pinned to a commit SHA, checks the size and md5 of each file against a table in the template, and installs them only if every file matches. Don't edit them in place; a change needs a new commit and a new template version.
