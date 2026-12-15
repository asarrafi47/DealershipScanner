# Opening phone sign-up to everyone

Owner decision 2026-12-15: phone sign-in and sign-up is for ALL users, with no allow-list (`AUTH_PHONE_ALLOWED_NUMBERS` stays
unset). The registered-number signal stays in (a number that already has an account skips the line-type Lookup and uses its
own pool), so a returning person is never locked out by a busy day of new numbers. Production still has the flag off; this
page is what has to be true first, in order, and who does each step. Variable NAMES only; the owner pastes every secret by hand.

Everything in the code is done and tested (section 7). What is left is Railway variables, one Twilio and one Cloudflare
check, one real contact line and the owner's spend decision. The flag (`AUTH_PHONE_LOGIN_ENABLED`) is the LAST step.

## 1. What "open to everyone" means in the code

With the flag on, no allow-list, and the production boot check passing (`config.open_to_everyone()`):

- `/login` is the phone page. A number with no account gets one in the same steps (there is no separate sign-up form).
- `/register` ("Get started" in every menu) leads with **Sign up with your phone number**, then "or use email" and the email form.
  Email and password stays a working way in (`/staff/login`, the email form on `/register`, `/api/auth/login`): the owner kept it
  on purpose for the first release, and existing accounts need it. Redirecting `/register` away from email (card S9) is a later
  decision.
- The iOS app has no phone path yet (section 6, item 1).

While the flag is off, an allow-list is set, or the boot check turned phone sign-in off for the process, none of this shows and
every phone path answers 404.

## 2. The pre-flight

```
python -m backend.scripts.phone_signup_preflight [--target-signups 300] [--json]
```

Run it where the production web variables are present (for example `railway run -s web python -m
backend.scripts.phone_signup_preflight`). It changes nothing, sends nothing, prints names and plain numbers only, and judges the
environment as if the flag were on. Exit code 0 = go, 1 = a blocker an engineer can fix, 2 = only owner items remain. It reads the
process environment: a value that lives only in the vault is not seen, so confirm those in the Railway dashboard.

## 3. Go-live order

Tags: **owner** = an account, a secret, legal text or money; **eng** = an engineer or a Claude session with Railway access.

1. **Twilio (owner).** The account is out of trial (a trial account texts verified recipients only), has a balance, and low-balance
   emails at 10 and 5 dollars are on. In the Verify service the site uses: code length 6, friendly name "Sarrafi Cars" (the text
   starts with it), geographic permissions US only (plus the territories of step 6 if chosen), fraud protection on, RCS off. The API
   key needs Verify **and** Lookup rights: without Lookup every NEW number is refused with "not available right now" while the boot
   check says go. Variables: `TWILIO_ACCOUNT_SID`, `TWILIO_API_KEY_SID`, `TWILIO_API_KEY_SECRET`, `TWILIO_VERIFY_SERVICE_SID`.
   Two Verify services exist in the account (the one the web service uses and the "DealershipScanner" one); pick the one that
   passes the checks above and set its id on the web service.
2. **Cloudflare Turnstile (owner).** `TURNSTILE_SITE_KEY` (public) and `TURNSTILE_SECRET_KEY` (secret) from the same real widget,
   not a published test key (the boot check refuses both test values). The widget's hostname list must hold every host that
   serves the pages: `sarraficars.com` and the Railway address while it stays reachable (`www.sarraficars.com` does not serve the
   site). A wrong list or a mismatched pair answers every attempt with "We could not check that you are a person".
3. **`PHONE_HASH_PEPPER` (owner, secret).** 32 or more random characters. The one hard refusal: with the flag on and no pepper the
   web process does not start.
4. **`SUPPORT_CONTACT` (owner decision).** The email or https link printed beside the consent text as the HELP contact.
5. **Legal text (done in 1.5.77, owner reads it).** The three bracketed owner notes in `frontend/templates/privacy.html` were replaced on
   2026-12-15 with each provider's own published retention (section 5), written as their statements with upper bounds so they hold
   on any plan. The boot check still keeps phone sign-in OFF if a bracketed owner note ever comes back (a critical log line names
   `file:line`). Then read `/terms`, `/privacy`, `/sms-consent` and set `LEGAL_PAGES_APPROVED_VERSION=1` (exactly the consent
   text version), which removes the DRAFT banner.
6. **Spend and capacity (owner decision, eng sets).** Section 4. At the code defaults only 15 new numbers a day get a code (30
   texts a day, half for new numbers) and the 16th is told "busy, try after midnight Eastern". Also decide
   `SMS_ALLOWED_COUNTRIES`: the default `US` refuses Puerto Rico, Guam, the US Virgin Islands, American Samoa and the Northern
   Marianas (their area codes are separate regions) with the same sentence as a typo; `US,PR,VI,GU,AS,MP` admits them (Twilio geo
   permissions must allow each; Canada needs a legal review first).
7. **Proxy trust (eng, believed already true).** `TRUST_PROXY_HEADERS=1`, `TRUSTED_PROXY_HOPS=2`, `TRUSTED_PROXY_CIDRS=cloudflare`
   (`docs/RELEASING.md` records them live since 2026-11-02). If any is missing or wrong every visitor counts as one address and
   the per-address limits turn nearly everyone away; the boot check now also keeps phone sign-in off when `TRUST_PROXY_HEADERS` is
   unset, and the pre-flight blocks on `TRUSTED_PROXY_HOPS` below 2. Rollout card S18 also asks the owner to confirm the origin
   is locked before the flag goes on: either the `*.up.railway.app` address is turned off, or the Cloudflare rule that sends
   `X-Origin-Secret` is live and `CF_ORIGIN_SECRET` is set on web (the pre-flight shows which, and cannot see the Railway address).
   Also from the agreed 2026-11-14 steps: the chat model provider's monthly spend limit with a 50 percent alert (every new
   account can use the assistant, so more sign-ups means more chat spend).
8. **Production boot rules from 1.5.75 (eng/owner).** `SECRET_KEY` set, 16+ characters and not a placeholder; `ADMIN_PASSWORD` not
   `changeme`-like; no custom `FLASK_ENV`; `MFA_DELIVERY_MODE` not `log` or `test`.
9. **Nightly jobs (eng).** There is no Railway cron service yet for `python -m backend.scripts.auth_phone_nightly` (it also
   purges old rows, which the privacy page promises) or `python -m backend.scripts.chat_budget_nightly`. Create them (cron `30 8 * *
   *`, same image as web, the same database variables, `OWNER_ALERT_EMAIL`) before announcing, and check the first run's log.
10. **One real sign-up before announcing (owner).** Use a phone number that has never signed up; read the text; finish sign-up;
    sign in again from a second browser. This is the only check of Twilio Lookup rights, the Verify text and the Turnstile
    hostname list, none of which can be tested offline. Keep attempts few: refused attempts count against the address.
11. **Flip `AUTH_PHONE_LOGIN_ENABLED=1` (owner's go-ahead).** Rollout card S18 warns against raising caps and widening the audience
    on the same day. The owner chose "everyone", so the safe middle is to set half of the section 4 numbers on the first day, read
    the nightly totals and `/dev/phone/caps`, then set the full profile. Then probe, read-only: `/login/phone` and `/staff/login` answer 200,
    `/login` is the phone page, `/register` shows the phone link, `/api/health` is the expected version. Rollback is the flag off
    (phone-created accounts cannot sign in until it is back on, so say so first) or, for a bad day, the
    `auth_phone.sends_paused` switch on the admin chat-usage page, which keeps the page and existing sessions.

Setting the variables of steps 4 to 6 and 11 from a cloud session: the `vars` action of the `Release and deploy` workflow
(`docs/RELEASING.md`, "Setting variables from a cloud session") takes `settings`, `service` and `apply`; run it as a dry run first,
then with `apply`, then run `deploy` so the web service restarts with them. Secrets (the pepper, the Turnstile secret, the Twilio
key) are never accepted there: the owner pastes those.

## 4. The limits for an open launch

The launch defaults are the first-month values of the 2026-11-14 owner decision (30 texts and 300 cents a day). They cannot serve
"everyone". The values below are one profile for about **300 new sign-ups a day**; scale it down by lowering `SMS_DAILY_SEND_CAP` and
`SMS_NEW_NUMBER_SHARE_PCT`. `python -m backend.scripts.phone_signup_preflight --print-profile` prints them in the order to set them,
and `backend/scripts/phone_signup_preflight.py` (`OPEN_PROFILE`) is tested against them.

| Variable | Default | Open profile | Why |
|---|---|---|---|
| `SMS_DAILY_SEND_HARD_MAX` | 100 | 800 | Env-only ceiling on the send cap. Set the ceilings FIRST: a cap above its ceiling is silently clamped to it. |
| `SMS_DAILY_SPEND_HARD_MAX_CENTS` | 600 | 5000 | Env-only ceiling on the spend cap. |
| `SMS_DAILY_SEND_CAP` | 30 | 600 | Texts a day, new and returning together. |
| `SMS_DAILY_SPEND_CAP_CENTS` | 300 | 4000 | At about 7 cents a new number (text plus line check). |
| `SMS_NEW_NUMBER_SHARE_PCT` | 50 | 65 | 390 texts for new numbers: 300 sign-ups plus a quarter asking for a second code. A new number's resend stays in this pool. |
| `SMS_RESEND_SHARE_PCT` | 20 | 10 | Second codes for numbers that already have an account. |
| `SMS_DEALER_SIGNUP_SHARE_PCT` | 10 | 5 | The reserved dealer and seller pool (30). The name is NOT `SMS_DEALER_SHARE_PCT`. |
| `SMS_NEW_POOL_PREFIX_PER_DAY` | 2 | 60 | New-number texts a day per /24 (IPv4) or /48 (IPv6) network. Phones on one carrier often share a network. |
| `SMS_PREFIX_PER_DAY` | 6 | 120 | All texts a day per network. |
| `SMS_IP_PER_HOUR` | 3 | 10 | Per address; carriers put many phones behind one address. |
| `SMS_IP_PER_DAY` | 5 | 25 | Per address. |
| `SMS_REFUSED_LOOKUP_CENTS` | 100 | 300 | Budget of refused (landline, internet) lookups a day. When it is spent the new-number pool closes for the day. |
| `SMS_PREPAID_CENTS` | 2000 | the Twilio balance in cents | See below. |
| `SMS_TOPUP_AT` | unset | the time of the last top-up, ISO 8601 **with a zone** (`2026-12-16T09:00:00-05:00`) | A date alone is ignored. |

Keep as they are: `SMS_PHONE_PER_15MIN=2`, `SMS_PHONE_PER_DAY=3`, `SMS_PHONE_ALL_SOURCES_PER_DAY=6`, `SMS_DEVICE_PER_DAY=3`. A limit of 0 means
"nobody", not "unlimited".

Money, by the code's own estimate: a day with 300 new sign-ups costs about **$25**; no setting can pass the spend cap plus the
refused-lookup budget, **$43 a day**. The prepaid guard is a different cliff: all texts (returning users too) stop when the spend
counted since `SMS_TOPUP_AT` (send rows are kept 30 days) reaches 90 percent of `SMS_PREPAID_CENTS`, and the person is told "try
after midnight Eastern" although this does not reset at midnight. Keep `SMS_PREPAID_CENTS` equal to the real Twilio balance and move
`SMS_TOPUP_AT` at every top-up. Changing a value needs a Railway variable change and a redeploy (the admin page edits only `chat.*`
settings); after a Railway rollback re-check these variables, a rollback restores the old deployment's set.

## 5. What the privacy page now says about retention, and where it comes from

Written 2026-12-15 from each provider's public documents (each claim was checked a second time against its page); they are the
providers' statements and can change, so re-check them when a provider changes its policy. The page says so itself.

| Provider | What the page states | Source |
|---|---|---|
| Twilio | no fixed period published for code and lookup records; deleted data can stay in backups up to 30 days; may keep some data longer for spam, fraud or abuse | Twilio data-retention and privacy documentation |
| Cloudflare | no period published for visitor details; logs kept "a limited time"; the analytics we see in our own account up to 90 days | Cloudflare Turnstile privacy addendum, GDPR and analytics documentation |
| Railway | logs up to 90 days then deleted (dashboard history is shorter on some plans); scheduled database backups up to about 3 months; internal disaster-recovery copies have no published limit | Railway docs (logs, volume backups) and its community answers on log storage |
| Email provider | named only generically: a limited time under its own policy (DNS shows no sending domain set up for the site, so the provider in use was not confirmed) | none |
| Anthropic (chat model) | about 30 days, not used for training; flagged conversations up to 2 years and safety scores up to 7 years | Anthropic privacy center and API data-retention documentation |

What the code does, for the same page (`backend/auth/phone/retention.py`, run by the nightly job of step 9): sign-in code requests are
deleted 7 days after they end (an open one whose code expired counts as ended, and its number is cleared at expiry); the record of each
code sent, 30 days; wrong-code counters, 24 hours; the line-type lookup cache, 30 days; chat usage counters, 35 days; the phone number
and identity, until the account is deleted from the admin hub (which frees the number). A number not used for 180 days is detached from
its old account and gets a fresh one at its next sign-in.

## 6. Known gaps (decided, not fixed here)

1. **iOS app.** Its sign-in and "Get started" are email and password. The JSON phone endpoints exist but need a Turnstile token only
   a web view can make, and a phone account has a generated username and no password, so a person who signed up by phone on the web
   cannot sign in to the app. Fix on a Mac: host `/login/phone` in a web view and sync the cookie (`SessionCookieBridge`). A cloud
   session cannot build the app.
2. **Existing email accounts.** A person with an email account who signs up by phone gets a second, empty account (saved cars stay on
   the first). The claim flow (card S11) is not built. The phone page says to use email and password for an existing account.
3. **Shared networks.** A refused attempt (busy, line type, wrong country, a failed person check) counts against the asking address,
   device and network, on purpose, so unknown numbers cannot be probed for free. The open profile raises the per-network values;
   if the nightly totals show people turned away, raise `SMS_NEW_POOL_PREFIX_PER_DAY`, `SMS_PREFIX_PER_DAY`, `SMS_IP_PER_HOUR` and
   `SMS_IP_PER_DAY` further. A new person's resend can be refused by the per-network allowance after their first code was sent.
4. **One abuser can spend the refused-lookup budget** (about 300 distinct landline-looking numbers across several networks) and close
   the new-number pool for the rest of the day. Returning users are unaffected. There is no instant alert for it, only the nightly
   totals; watch `/dev/phone/caps` in launch week.
5. **Refusal sentences are uniform on purpose** (a typo, a landline, a foreign number and a limit all read "We could not send a code
   to that number"), so the answer never tells a known number from an unknown one. The phone page now says US mobile numbers only.
6. **Concurrency.** Two answers per process wait out a 2.5 second timing floor (`AUTH_PHONE_PAD_MAX_CONCURRENT`, default 2); a burst of
   starts above about 12 a minute sees "Please try again in a minute" for some. Raise it together with `GUNICORN_THREADS` if the logs
   show it.
7. **Sign-in links that carry `?next=` land on `/home`**, as before phone sign-in existed.

## 7. What changed in the code for this (1.5.76)

`/register` phone link (`config.open_to_everyone`, `pages._register_context`); the phone form waits for the person check's token
before it submits (a tap before it burned one of the few attempts an address gets); the boot check keeps phone sign-in off while
owner notes are left in the legal pages, when `TRUST_PROXY_HEADERS` is off, and for a Cloudflare test site key; a generated username
is not used as a greeting; a Google or Apple sign-in waiting for a password goes to the password page; the pre-flight script (it also reports `CF_ORIGIN_SECRET`); tests:
`test_auth_phone_open_signup.py`, `test_phone_signup_preflight.py`, `phone_login.test.js`, and three Postgres-tier tests in
`test_auth_phone_login_e2e.py` (the `/register` path signs up and signs in again; the launch defaults admit exactly 15 new numbers a
day; the open profile admits 40 numbers from 40 networks).
