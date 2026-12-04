# unfollow-karma-helpers

Plain, readable Python helper files for the Unfollow Karma Grok Bot template: `common.py`, `daily.py`, `gen.py`, `new_follows.py`, `pages.py`, `quick_unfollow.py`, `watch.py` and a blank `watch.json`. They count and log the daily unfollower check. They make no network calls and never post to X.

The Unfollow Karma template's setup downloads these files pinned to a commit SHA (never a branch), checks the size and md5 of every file, and installs them only if all of them match.

soundminds.ai is the official source for Unfollow Karma. Don't install it from anywhere else.

Licensed under the MIT License (see `LICENSE`).
