# Unfollow Karma helpers

Unfollow Karma is a Grok Bot template that checks, once a day, who unfollowed your X account and sends you a tap link for each person you still follow, so you can unfollow them back yourself. The files in this repository are the helper scripts that version 1.5 of that template installs into your bot's folder. They do the counting, the logs, and the wording of the daily message.

The official way to get Unfollow Karma is to import the template from SoundMinds. The live page is [How can my Grok Bot catch the people who unfollowed me?](https://www.soundminds.ai/faq/grok-bot-catch-unfollowers), and the template itself is [Unfollow Karma on Grok Bot](https://x.ai/bot/wHS8bAI8J_deqTwexutaz). Until version 1.5 is published there, importing the template gives you version 1.4. Please get it from there, not by copying these files by hand.

## The eight files

Version 1.5 of the helpers lives in [`v1.5/helpers/`](v1.5/helpers/). Each file is plain Python 3 that uses only the standard library, except `watch.json`, which is a blank watch list. They are:

- `common.py` (3,980 bytes): shared time handling in Eastern Time, snapshot loading, and writing JSON files safely.
- `pages.py` (12,339 bytes): saves follower and following pages to files and builds today's snapshot from them.
- `daily.py` (35,931 bytes): runs the daily check. It validates the snapshot, works out who left and who is new, writes the logs, and builds the message.
- `gen.py` (30,519 bytes): spreads a full check over several runs for accounts that are too large to finish in one day.
- `new_follows.py` (5,192 bytes): finds new follows, ranks them by their followers-to-following ratio, and records the first time they were noticed.
- `quick_unfollow.py` (9,103 bytes): flags people who unfollowed you within 7 days of you following them back.
- `watch.py` (5,925 bytes): keeps your private watch list, so the daily message can tell you when someone you asked it to watch follows or unfollows you.
- `watch.json` (235 bytes): a blank watch list. Setup writes this file only if you do not already have one, so an existing list is never replaced.

These scripts make no network calls and never post to X. They never follow, unfollow, block, or message anyone.

## How setup installs them, and how a daily run works

Version 1.5 of the Unfollow Karma template does not pull these files from a branch such as `main`. Its setup pins one commit, identified by a 40-character checksum, and downloads each file from a raw GitHub address of this form:

`https://raw.githubusercontent.com/SoundMindsAI/unfollow-karma-helpers/<commit>/v1.5/helpers/<filename>`

It downloads each file into a temporary folder and, right after each download, checks that file's size and md5 checksum against a table in the template, before it starts the next file. Only if every file matches does it then move them into the bot's folder, one by one. If anything is off, setup prints one line that starts with `ERROR` and a short name. A stop before the move installs nothing, and if a move fails partway, the old files are put back when that is possible. An existing `watch.json` is left as it is.

The error names you may see are `not-pinned`, `no-files`, `dest-is-link`, `target-is-dir`, `bad-redirect`, `http-404` (or another `http-` code), `timeout`, `network`, `truncated`, `size-mismatch`, `md5-mismatch`, `install-failed`, and `unexpected`. If a later step fails after some old files were already moved aside, and those files cannot be put back, the previous copies are left in a `.fetch-backup-` folder in the bot's directory, and the error line includes the name of that folder.

This is the path from version 1.5 of the template's setup, through the download and the checks, to a daily run that hands you tap links. Each box that starts with "Stop" is a named error. A stop before the install step leaves your bot's folder as it was.

```mermaid
flowchart TD
  startNode["Version 1.5 template setup writes the fetch script into the bot's folder"] --> pin{"Is the pinned commit a 40-character checksum, not a branch name?"}
  pin -->|"No"| e1["Stop: ERROR not-pinned"]
  pin -->|"Yes"| dest{"Is the install folder a link, a helper name already a folder, or the file table empty?"}
  dest -->|"Install folder is a link"| e2["Stop: ERROR dest-is-link"]
  dest -->|"A folder is in the way"| e3["Stop: ERROR target-is-dir"]
  dest -->|"No files in the table"| e4["Stop: ERROR no-files"]
  dest -->|"No"| useDest["Create the install folder and a temporary folder inside it"]
  useDest -->|"Cannot use the install folder"| e11["Stop: ERROR install-failed. Before a download this means the folder could not be used. During install, old files are put back, or left in a backup folder."]
  useDest -->|"Folder is ready"| dl["Download each helper file into a temporary folder, pinned to that commit, and check it before the next one"]
  dl --> host{"Does every file come from raw.githubusercontent.com over https, and arrive in full?"}
  host -->|"Wrong host or not https"| e5["Stop: ERROR bad-redirect"]
  host -->|"Missing or refused"| e6["Stop: ERROR http-404, or another http code"]
  host -->|"No reply, or no connection"| e7["Stop: ERROR timeout or ERROR network"]
  host -->|"Cut short"| e9["Stop: ERROR truncated"]
  host -->|"Yes"| chk{"Does every file's size and md5 match the table?"}
  chk -->|"Wrong size"| e8["Stop: ERROR size-mismatch"]
  chk -->|"Checksum differs"| e10["Stop: ERROR md5-mismatch"]
  chk -->|"Yes, every file matches"| inst["Install the files one by one. An existing watch list is left as it is."]
  inst -->|"A later step cannot finish"| e11
  inst -->|"Success"| ok["Print all ok"]
  ok --> daily["Daily run: the Grok Bot reads your followers and following lists through the connected X plugin"]
  daily --> pages["pages.py saves each page and builds today's snapshot"]
  pages --> prep["daily.py works out who left and who is new"]
  prep --> msg["daily.py writes the logs and builds the message, with tap links, quick unfollows first"]
  msg --> you["You get the message and decide who to unfollow. The bot never unfollows anyone itself."]
```

On a stop before install, the temporary folder is removed and the bot's folder is left as it was. `install-failed` can fire before any download, if the install folder or the backup folder cannot be created, or later during install. When it fires during install, old files are put back if possible, or left in the `.fetch-backup-` folder. An unexpected failure prints `ERROR unexpected` and also installs nothing.

## Check the files yourself

The checksums we expect are in three places: the table below, the "Current versions" table in version 1.5 of the template's `unfollow-karma-helpers` skill, and the `FILES` table inside that template's `fetch_helpers.py` file. Use the 40-character commit that version 1.5 of the template pins. That value is listed as "Pinned commit" in the skill. Never use a branch name.

```bash
SHA=PASTE_THE_40_CHARACTER_PINNED_COMMIT
cd /tmp
mkdir -p uk-check && cd uk-check
for f in common.py daily.py gen.py new_follows.py pages.py quick_unfollow.py watch.py watch.json
do
  curl -fsSL "https://raw.githubusercontent.com/SoundMindsAI/unfollow-karma-helpers/${SHA}/v1.5/helpers/${f}" -o "$f"
  wc -c "$f"
  md5sum "$f"
done
```

This snippet uses `md5sum`, which comes with Linux. On macOS, use `md5 -r` in place of `md5sum`.

Each size and checksum should match this table, which is the v1.5 helpers as they stand in this repository:

| File | Size (bytes) | md5 |
|---|---|---|
| `common.py` | 3980 | `6802272a0e9f28176cd9df3f37cea177` |
| `daily.py` | 35931 | `01cc024df49eb3c81a53e3c6d9923f87` |
| `gen.py` | 30519 | `52c69e826dfe782d07e90c15163a22e6` |
| `new_follows.py` | 5192 | `8a45d74fb70623b2583ba2f273e6e54e` |
| `pages.py` | 12339 | `161732e287e5466ef1e79e867e647458` |
| `quick_unfollow.py` | 9103 | `6c8edd1ddef8f734f0b8094b78ee9b71` |
| `watch.py` | 5925 | `58445b1c0305897f4ac2161b6761d7e4` |
| `watch.json` | 235 | `0c2a37796907daddb6688cda7af7ddda` |

If you prefer to clone the repository, check out that same commit and run `md5sum v1.5/helpers/*` there, or `md5 -r v1.5/helpers/*` on macOS. The numbers should be the same.

## What the helpers touch, and what they do not

The helper scripts themselves never call the network and never talk to X. Your Grok Bot, following the template's daily routine, is what reads your account: it uses the connected X plugin to page through your followers and the accounts you follow (`get_users_me_followers` and `get_users_me_following`), and it looks up public counts and a few extra account flags when the daily message needs them. The helpers only read the page files and snapshots the bot already saved, then write the next set of files in the bot's Unfollow Karma folder. In the template, that folder is `/workspace/state/unfollow-karma`.

In that folder they may write today's snapshot (`YYYY-MM-DD.json`), page files under `pages/`, the daily logs (`new-follows.csv`, `unfollower-ratios.csv`, `dropped-unfollowers.csv`, and `unfollowers-TODAY.csv` when the list is long), a following-history index, your `watch.json` (only through `watch.py`, and only for the owner handle that list belongs to), and, for large accounts, progress files under `gen/`.

This repository does not store secrets, API keys, or access tokens. There are none in the helper code. Pagination tokens from X can appear in progress files on your own bot, after a run, and they are not part of this repository.

Accounts that need more than about 180 pages in total use `gen.py` to spread the same work over several runs. That path is in the template; the diagram above shows the single-check run.

## Why the helpers live in their own repository

The tool that publishes a Grok Bot template has a size cap on each call. We have seen a pack of 62,599 bytes accepted and a pack of 123,401 bytes, with these helper files written out in full inside the template, rejected as "This CreateBotShareJson call is too large." So version 1.5 of the template stays small, and its setup fetches the readable helper files from this repository at one pinned commit.

## Issues and license

If you find a problem in these files, please [open an issue](https://github.com/SoundMindsAI/unfollow-karma-helpers/issues) on this repository. A change to the helpers needs a new commit here and a matching update to the template, because setup will only install files that match the size and checksum it already has.

These files are licensed under the MIT License. See [LICENSE](LICENSE).
