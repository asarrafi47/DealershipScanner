# Data retention and account deletion

What the site keeps about people, for how long, and what removes it. Code of record:
`backend/db/user_data_lifecycle.py` (deletion and export), `backend/db/history_retention.py`
(age windows), `backend/auth/phone/retention.py` (phone sign-in rows), `backend/maintenance.py`
(the in-web runner).

## Age windows

| Data | Table(s) | Default | Owner variable |
|---|---|---|---|
| Search analytics (query text, ZIP, state, browser key) | `search_events` | 180 days | `SEARCH_EVENTS_RETENTION_DAYS` |
| Cars viewed and compared | `car_view_history`, `car_compare_history`, `compare_sessions` | 365 days | `USER_HISTORY_RETENTION_DAYS` |
| Per-account search history | `user_search_history` | newest 100 per account | (fixed) |
| Phone code challenges | `auth_phone_challenges` | 7 days after they end | (fixed) |
| Phone send log | `auth_phone_sends` | 30 days | (fixed) |
| Phone wrong-code locks | `auth_phone_wrong_tries` | 24 hours | (fixed) |
| Phone lookup cache | `auth_phone_lookup_cache` | until it expires (30 days) | (fixed) |
| Chat usage counters | `chat_usage_buckets` | 35 days | (fixed) |

The two owner variables take a whole number of days. `0` or `off` turns that purge off. A value
below **30** is raised to 30, a value above 36500 is lowered to 36500, and a negative value or one
that is not a number falls back to the default, so a typo cannot delete recent rows. Every purge is strictly by age: only rows older than the window are
deleted, so the first run after a deploy removes nothing newer than the window in this table.
Rows whose timestamp cannot be read are kept.

## Who runs the purges

The web process runs every purge above at most once an hour (`backend/maintenance.py`): the first
run five minutes after a worker starts, then every `WEB_MAINTENANCE_INTERVAL_MINUTES` (default 60,
at least 15). With Postgres, a session advisory lock lets one worker of the fleet do each round.
Set `WEB_MAINTENANCE_ENABLED=0` to turn the runner off, for example once these crons are scheduled:

- `python -m backend.scripts.auth_phone_nightly` (phone rows, with the daily report),
- `python -m backend.scripts.chat_budget_nightly` (chat counters),
- `python -m backend.db.history_retention` (search and history windows; `--dry-run` counts only).

## Account deletion

Deleting an account (site admin user hub, or the account owner at **Account > Your data > Delete
my account**) removes every row keyed by the account id in every store: saved cars and searches,
hidden dealers, search history, view and compare history, search analytics, comments with their
photos and flags, dealer reviews with their reports, dealer portal vehicles, redeemed invites,
chat usage counters, and the phone sign-in identity. Public listings the account published through
the dealer portal are retired and their seller name and notes removed. A sign-out mark (a
timestamp only) is written for the id so that no cookie issued to it ever works again, even if a
restored users database hands the id out a second time. `backend/tests/test_user_data_lifecycle.py`
fails when a new table with an account column is not covered.

## Export

**Account > Your data > Download my data** (`GET /account/export`) returns a JSON file with the
account row and every table above that holds the account's rows. Credentials, one-time tokens,
payment identifiers, IP hashes and browser keys are left out.

## Browser storage

The assistant transcript is kept in the tab's `sessionStorage`, tagged to the current sign-in, and
removed at logout. Logout responses also send `Clear-Site-Data: "storage"`. The session cookie
holds the account id and role, never the email address.
