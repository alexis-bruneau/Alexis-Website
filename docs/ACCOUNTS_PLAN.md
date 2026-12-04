# User accounts: plan (decided 2026-12-03)

The spec for four PRs. Each phase is its own PR to master, built in order; a later phase branches from master once the
previous PR is merged (or from the previous phase's branch if it is still open, and says so in its PR). Decisions here
are the owner's; change them only by asking.

| Phase | Branch | What |
|---|---|---|
| 1 | `feature/user-accounts` | Accounts: sign-up with email + username + password, email code, login, reset, admin, Turnstile; replaces `CHAT_PASSWORD` |
| 2 | `feature/user-accounts-2-limits` | Per-user daily and weekly chat allowance, global cap to $2 on the Ottawa day, usage meter |
| 3 | `feature/user-accounts-3-favourites` | Heart on a listing, the account page with a Favourites tab, sold / off-market cards |
| 4 | `feature/user-accounts-4-saved-searches` | Two saved searches per user (filters or text prompt), daily run after the scrape, one tab per search |

Active listings only (`/ottawa_active`). The sold map gets no accounts, hearts or saved searches.

---

## Shared rules

- **Storage**: Azure Tables in the existing storage account (`azure-data-tables`, same connection string). No new database.
- **Time**: every "day" and "week" is America/Toronto (Ottawa). A day starts at 00:00; a week starts Monday 00:00.
- **One process** (gunicorn, one worker, one replica; D24/D28): in-memory rate limiters stay valid. Anything that must
  survive a restart (spend, accounts, codes) is in Tables.
- **Secrets** live only as Container App secrets (and GitHub Actions secrets for phase 4). Never in the repo, a workflow
  file or a log. New ones are listed per phase, each with a step-by-step setup in docs.
- **No IP address is stored** (the ANALYTICS.md promise holds). Rate limits key on `ratelimit.client_key` in memory only.
- **Chat telemetry** (`chatturns` etc.) does not get emails or usernames. It may keep the session id as today.

---

## Phase 1: accounts

### Sign-up
- Fields: email, username, password, Turnstile widget. Then a 6-digit code sent to the email; the account exists only
  after the code is entered.
- **Username**: 3-20 characters, `[A-Za-z0-9_]`, starts with a letter, unique ignoring case. Reserved (refused at
  sign-up, case-insensitive): `admin`, `administrator`, `root`, `support`, `help`, `system`, `moderator`, `mod`, `staff`,
  `quartier`, `quartierinsights`, `null`, `undefined`, `me`, `account`, `api`. Shown only to its owner ("Signed in as x").
- **Email**: trimmed, stored lowercase, basic format check, max 254 characters.
- **Password**: 10-128 characters, not equal to the username or the email. Hashed with
  `werkzeug.security.generate_password_hash(pw, method="scrypt")` (Werkzeug 2.3 is pinned through Flask 2.3.2).
- **Pending sign-up** (table `pendingsignups`, key = email): username, password hash, code hash, expiry, attempts, send
  count. Deleted on success or when expired. The username and email are re-checked for uniqueness at verification.
- **Uniqueness without races**: index tables `useremail` (RowKey = email) and `username` (RowKey = username lowercase),
  written with `create_entity`, which fails if the row exists. Users in `users` (RowKey = random user id).

### Codes (sign-up and password reset)
- 6 digits from `secrets`, stored as an HMAC with `SECRET_KEY`, valid 10 minutes, 5 wrong tries then the code is void.
- Resend after 60 s; at most 5 sends per email per hour; at most 20 sign-up or reset requests per visitor per hour.
- Password-reset request always answers "If an account exists for that email, we sent a code" (no account lookup leak).

### Login, sessions, account settings
- Log in with email **or** username, plus password. One generic error: "Email/username or password is wrong."
  5 tries per 15 min per visitor and per account.
- Flask session signed with `SECRET_KEY` (new Container App secret `flask-secret`), so a restart or deploy no longer logs
  anyone out. Cookie: HttpOnly, Secure (not on local http), SameSite=Lax, 30 days. The session holds the user id and a
  `session_gen` from the user row; changing or resetting the password bumps it, which logs out every other session.
- State-changing routes are JSON POSTs that require a custom header (e.g. `X-Requested-With`), so a cross-site form cannot
  post them.
- Settings (on the account page; phase 3 adds the page's tabs, phase 1 can ship a minimal one): change password (needs the
  current one), log out, **delete account** (needs the password; deletes every row of that user in every table of this
  plan, at once).

### Admin
- Username `admin`, not a row in `users`. Password checked against `ADMIN_PASSWORD_HASH` (Container App secret
  `admin-password-hash`), an scrypt hash made locally with a small script (`python -m app.make_password_hash`, reads the
  password with `getpass`, prints only the hash). Same login form and rate limits. Admin user id is `admin`.
- Admin has no allowance limits (phase 2), including the global cap, but its spend is still recorded.

### Chat gate
- `CHAT_PASSWORD`, `/ask/login` and the password box are removed. Signed in: the chat bar shows. Signed out: in its place,
  "Sign in to ask about listings" with Sign in / Create account. `/ask` returns 401 without a signed-in session.

### Bot protection: Cloudflare Turnstile
- Free, and the domain does not need to be on Cloudflare. Widget on sign-up and on password-reset request. Server checks
  the token with `POST https://challenges.cloudflare.com/turnstile/v0/siteverify` before sending any email.
- Env: `TURNSTILE_SITE_KEY` (public, plain env) and `TURNSTILE_SECRET` (Container App secret `turnstile-secret`). Both
  unset: the check is skipped and the app logs one warning at start (local development). Tests mock the call.

### Email: Azure Communication Services Email
- Fits the Azure setup, about $0.25 per 1,000 emails, no new vendor. Package `azure-communication-email`.
- Sender `no-reply@quartierinsights.ca` on a custom domain verified in ACS (TXT + SPF + 2 DKIM CNAMEs at the registrar),
  so codes are not marked as spam. Env `ACS_EMAIL_CONNECTION_STRING` (Container App secret `acs-email`) and
  `EMAIL_SENDER`.
- Plain, short, transactional emails only (the code, what it is for, "ignore this if it wasn't you"). No marketing, so
  CASL consent is not needed.
- No email configured: in local development only (`EMAIL_DEV_LOG=1`), the code is printed to the console; otherwise
  sign-up answers 503 "Sign-up is not available right now". A code is never logged in production.

### Privacy (PIPEDA)
- Collect only email, username, password hash, favourites, saved searches and spend counts.
- New `/privacy` page, linked from the sign-up form and the account page: what is stored and why, the third parties
  (Azure for storage and email, Cloudflare Turnstile on sign-up, Anthropic for chat messages, already kept 30 days per
  D44), retention, how to delete the account, a contact address.
- The login cookie is strictly necessary, so no cookie banner. Update ANALYTICS.md: visitor analytics stay cookieless;
  the only cookie is the login cookie, set only when someone signs in.
- Unfinished sign-ups and used codes are deleted (on expiry, and swept daily or on access).

---

## Phase 2: allowances and the usage meter

- **Per user**: $0.15 per Ottawa day and $0.35 per week (Monday 00:00 Ottawa). Table `userspend`: PartitionKey = user id,
  RowKey = Ottawa date, `usd`. The week is the sum of that week's days. Checked before a turn; the turn's billed cost
  (including a billed call that then failed) is added after. One turn may go past the limit; the next is refused.
- **Global**: `CHAT_DAILY_USD` default changes from 1.00 to **2.00**, and its day becomes the Ottawa day (today it is the
  UTC day; `seed_spend` changes with it).
- The per-visitor turn limits (30/hour, 100/day) key on the user id instead of the IP.
- **Messages** (no mention of money or budget):
  - User's day used: "You've used today's chat allowance. It resets at midnight (Ottawa time)."
  - User's week used: "You've used this week's chat allowance. It resets Monday at midnight (Ottawa time)."
  - Global cap: "The chat has reached its usage limit for today. We're looking at adding more for tomorrow. Please check
    back after midnight (Ottawa time)."
- **Meter** under the chat bar, like Claude's usage view: two rows, each a thin bar plus text.
  - `Today  [bar] 23% used · resets in 5 h 12 min`
  - `This week  [bar] 9% used · resets Mon 12:00 a.m.`
  - Percent = spend / limit, capped at 100. The numbers come back with every `/ask` answer and from `/ask/status`, and
    the bar updates after each turn. Admin sees "Admin: no limit" instead.

---

## Phase 3: favourites and the account page

- **Heart** at the top right of an opened listing (the listing detail on the active map, phone and desktop). Filled when
  saved; click toggles. Signed out: the click opens the sign-in prompt.
- Table `favourites`: PartitionKey = user id, RowKey = MLS number, plus a copy of the card at save time (address, price,
  beds, baths, type, photo URL, listing URL, neighbourhood) so the card can still be shown after the listing leaves.
  At most 200 per user.
- **Account page** (`/account`, linked from the header when signed in): tabs **Favourites**, one tab per saved search
  (phase 4), **Settings**. Works on phone (bottom-tab layout conventions).
- **Card status**: Active (in today's active snapshot, current price; show the change if the price moved), **Sold** (found
  in the sold data: sold price and date), **Off market** (in neither). The card stays until the user removes it.

---

## Phase 4: saved searches

- **At most 2 per user.** Two kinds, each with a name:
  - **Filters**: "Save this search" from the active map's current filters.
  - **Text prompt**: run once at save time through the chat's existing criteria extraction; show the user what was
    understood (filters + wishes) before they confirm.
- **On save**, run it once right away so the tab is not empty until tomorrow. A prompt search's cost then counts against
  the user's allowance (phase 2).
- **Daily run**: a new workflow `saved_searches.yml`, triggered by `workflow_run` when `daily_scrape.yml` succeeds (plus
  `workflow_dispatch`). It runs code in the `redfin` package: hard filters in code over the new active snapshot (free);
  for prompt searches with wishes, the Haiku rerank only on candidates not ranked before (cache per search id + MLS +
  listing text hash), so a day costs about the new listings. Its own spend cap, `SAVED_SEARCH_DAILY_USD` (default $0.25),
  through the existing ledger; past it, it stops and logs. GitHub secrets already exist (`AZURE_STORAGE_CONNECTION_STRING`
  in daily_scrape, `ANTHROPIC_API_KEY` in eval_prompts).
- Table `searchmatches`: PartitionKey = search id, RowKey = MLS, rank, the verified quote/reason if any, `first_seen`,
  `last_seen`. Each run replaces the current set (keeps `first_seen`).
- **What a tab shows**: every active listing that currently matches, not only new ones. A "New" badge if first seen in the
  latest run. If the search has no "listed within" filter, a hint: "Tip: add a 'listed in the last 7 days' filter to see
  only fresh listings." (Use the map's existing days-on-market filter if there is one; otherwise add one to the saved
  criteria.) Edit and delete a search from its tab.
- Notifications by email: not now.
- Added 2026-12-04 (D59): a search's area can also be a shape drawn on the map,
  `{"type": "polygon", "points": [[lat, lng], ...]}` (3 to 50 points), shown as "Drawn area" and matched in code.
