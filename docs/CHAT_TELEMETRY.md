# Chat telemetry (listing chat)

Logs every turn of the private listing chat on `/ottawa_active`, keeps the visitor's 👍/👎 attached to the turn it rates,
and builds a local dashboard of both. Decision: D44 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md). Code:
[app/chat_telemetry.py](../app/chat_telemetry.py), wired into `/ask` and `/ask/feedback` in [app/chat.py](../app/chat.py).
Same storage account and the same pattern as the page-view analytics ([ANALYTICS.md](ANALYTICS.md)): a lazy
`TableServiceClient`, one background writer thread, failures logged as the exception type only.

## How a turn is logged

1. `/ask` checks the sign-in (D51, a signed-in account; [ACCOUNTS_SETUP.md](ACCOUNTS_SETUP.md)) or, signed out, the free-question limits (D58, below), the header, the input and the limits first. A refusal there (400, 401, 403, 415, 429 for the user's day or
   week allowance on a typed message (D52), the hourly / daily / button limits, 503 "busy" or "no API key") does no
   work and writes nothing.
2. Then the server makes a `turn_id` (`20261201T153012123456-1a2b3c4d`: UTC time to the microsecond + 8 random hex
   characters, so ids sort by time and never collide).
3. The turn runs. Its outcome is written whether it succeeds or fails: success (200), the app's daily cap reached
   (`BudgetExceeded`, 429), a button turn that needed a model call after the user's allowance was used
   (`AllowanceUsed`, 429, D52), the model gave no usable JSON (`ModelOutputError`, 502), or any other exception (its
   class name, 500). A refused button (`ValueError`, 400) writes nothing.
4. The answer carries `turn_id` (also the error JSON of a failed turn). The page shows 👍/👎 under the answer and sends
   the rating to `/ask/feedback` with that id.
5. The turn's dollars (`usd`, the same sum as the `chatturns` row) are added to the user's allowance in `userspend`
   (below), and the answer carries the user's `meter` after that.

A streamed turn (`"stream": true`, D47) is logged the same way, once, by the thread that runs it (not by the response),
so it is still written when the visitor closes the tab before the answer arrives. Its progress line carries the same
`turn_id`; the 👍/👎 is attached to the final answer.

The rows are built in the request (microseconds of JSON work) and handed to a queue of at most 1,000; the writer thread
sends them to Azure. A request never waits on Azure and never fails because of it. The stdout line of each turn (route,
calls, tokens, cost, seconds, MLS numbers) is unchanged except that it now starts with `turn_id`, and a turn that sent
a progress line also has `progress_seconds` (D47).

Both maps' chats write to the same tables (D48). `chatturns.map` says which: `active` (homes for sale) or `sold`. Rows
written before the column existed have none and are active turns. The dashboard has a "Per map" table and shows the map
of each flagged turn; the other groups (route, step, prompt version) mix both, and the sold prompts have their own
versions, so "Per prompt version" separates them. `chat_triage.py` does not look at `map` yet: a flagged sold turn would
be proposed as an active eval case, so check the turn's map on the dashboard before promoting it.

## Tables

All three live in the storage account of `AZURE_STORAGE_CONNECTION_STRING` and are created on first use.
PartitionKey = the turn's UTC date (`2026-12-01`), RowKey = `turn_id`, in all three.

### `chatturns`: metadata, kept 365 days

| Field | What |
|---|---|
| `turn_id`, `session_id` | the turn; a random id per browser tab (`sessionStorage`), kept only if it is 8-40 of `[A-Za-z0-9_-]`, else empty |
| `created_at` | UTC time (ISO) |
| `anon` | a signed-out visitor's turn (D58); rows from before the column are signed-in turns |
| `kind` | `message` (typed) or `action` (a button) |
| `route` | the engine's route; for a button, the route the search took (`filters_only`, `rerank`, ...); empty on an error |
| `cached`, `guard`, `verdict` | the result came from the cache; the code guard's reason (D37); the answer verdict (D41) |
| `models` | JSON list of the models called |
| `prompt_version` | JSON map `{purpose: version}` of the prompts used this turn (below) |
| `app_version` | `APP_VERSION` env var, else `git rev-parse --short=12 HEAD`, else empty (the image has no `.git`) |
| `calls`, `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `usd` | every call of the turn, including one that was billed and then failed |
| `seconds` | the whole turn, server side |
| `streamed`, `progress_seconds` | the page asked for the two-step answer (D47); seconds from the start of the turn to its progress line, 0 when it had none (not a ranked search, a cache hit, or not streamed) |
| `timings` | JSON `{step: seconds}` for `criteria`, `filters`, `bm25`, `rerank`, `answer`, `verify` (only the steps that ran) |
| `matched`, `searched` | `counts.matched` / `counts.searched` |
| `mls` | JSON list of the returned MLS numbers, at most 5 |
| `error_type`, `http_status` | `BudgetExceeded`, `ModelOutputError`, another exception class, or empty; the status sent |
| `drawn`, `drawn_vertices` | the turn used an area drawn on the map (D59), and its number of points (never the coordinates); rows from before the columns used none |

**Prompt version**: for each model purpose (`criteria`, `rerank`, `answer`), the first 12 hex characters of
`sha256(SYSTEM + json.dumps(SCHEMA, sort_keys=True))`, computed once at import (`llm.register_prompt`) and stored in
every call's ledger record. Any edit to a system prompt or a schema gives a new version, so the dashboard can compare
cost and 👎 rate before and after a prompt change.

**Step timings**: the model steps come from each call's own timing; `engine.search` times the non-model steps
(`filters` = retrieve + relax, `bm25`, `verify`) and returns them in `out["timings"]`. A cache hit reports none.

### `chatcontent`: text, kept 30 days (180 if the turn has feedback)

| Field | What |
|---|---|
| `kind` | as above |
| `message` | the typed message after the 200-character cap |
| `action` | the button's action JSON |
| `headline`, `summary` | what the chat answered (the headline, or the clarify question) |
| `answer` | the D41 answer JSON (verdict, text, quotes), when there is one |
| `state` | the resulting search state (JSON); empty when the turn failed |

A drawn area (D59) is never stored: in `action` and `state` every shape is replaced by `{"vertices": n}`.

Before saving, every field is **scrubbed**: email addresses become `[email]`, phone numbers `[phone]` (North American
numbers with or without `+1`, spaces, dots, dashes or brackets; a longer run of digits such as a price or coordinates is
left alone). Every field is cut far below the 64 KiB property limit (message 1,000 characters, text 4,000, JSON 16,000).

### `chatfeedback`: one rating per turn, kept 365 days

| Field | What |
|---|---|
| `rating` | `up` or `down`; a new rating of the same turn replaces the old one (upsert) |
| `reasons` | comma-separated subset of `wrong_homes`, `missed_filter`, `wrong_fact`, `too_slow`, `other` (👎 only) |
| `comment` | optional, at most 300 characters, scrubbed like the content |
| `created_at` | UTC time of the latest rating |

## `/ask/feedback`

`POST {"turn_id", "rating", "reasons"?, "comment"?}` -> `204`. It requires a signed-in session, the `X-Requested-With` header, JSON only, and validates every
field (400 otherwise). It accepts only turn ids **this process issued in the last 24 hours** (an in-memory map, at most
20,000 ids, oldest forgotten first; 404 for any other id), so nobody can rate turns that do not exist. 30 ratings per
minute per visitor (429 with `Retry-After`). The page sends a 👎 at once, then again with the reasons and the comment.

## Never stored

The IP address, the user agent, the cookie, the password, and the account's email, username and user id are not
written to any table (a test checks the first four). A turn carries only the per-tab `session_id`, as before accounts. The
message is stored only after scrubbing, and only for 30 days.

## Switches

| Env var | Effect |
|---|---|
| no `AZURE_STORAGE_CONNECTION_STRING` | everything is a no-op (tests, local runs): turn ids are still made and returned |
| `CHAT_TELEMETRY=0` | everything is a no-op, also in production |
| `CHAT_STORE_TEXT=0` | metadata and ratings only: no `chatcontent` rows and no feedback comments |
| `APP_VERSION` | the version stored with each turn (proposed: the deploy sets it to the commit SHA, not done in this change) |

The page shows "Conversations are kept for 30 days to improve answers." under the chat input.

## The daily cap survives a restart

`CHAT_DAILY_USD` (default 2.00 since D52) is checked against an in-memory ledger of the **Ottawa day** (America/Toronto,
midnight to midnight; it was the UTC day before D52). On the first turn after a start, `ChatService.seed_spend` adds the
Ottawa day's `usd` sum from `chatturns` to that ledger, once (`chat_telemetry.spend_between`). An Ottawa day covers two
UTC dates, so both partitions are read and each row is kept by its `created_at`. If the read fails, the chat keeps
working and the cap counts this process's turns only (as before). The admin is not stopped by the cap; its turns
still count toward it.

## Free questions when signed out (D58)

Code: [app/free_chat.py](../app/free_chat.py). A signed-out visitor may ask `FREE_QUESTIONS` (2) per browser (cookie
`qi_free`, signed, 7 days) and `FREE_PER_NETWORK` (6) per connection per 24 hours (in memory only; the address is never
written), after a Turnstile check, while signed-out turns have spent less than `CHAT_ANON_DAILY_USD` (0.50) this Ottawa
day. That spend also counts toward `CHAT_DAILY_USD`, and after a restart it is re-read from the `anon` rows of
`chatturns`. Their turns are logged like any other, with `anon` true and the same per-tab `session_id`; no address or hash
of one. A refused free question writes nothing. No allowance, no meter and no feedback. Off unless `TURNSTILE_SECRET` and
`TURNSTILE_SITE_KEY` are set; any of the three limits at 0 switches it off.

## Per-user allowance and the usage meter (D52)

Not telemetry, but fed by the same per-turn cost. Code: [app/allowance.py](../app/allowance.py).

- Each signed-in user may spend **$0.15 per Ottawa day** and **$0.35 per Ottawa week** (Monday 00:00). Table `userspend`
  (same storage account, created on first use): PartitionKey = user id, RowKey = Ottawa date (`2026-12-03`), `usd`. The
  week is the sum of its days. A user's rows are read once per process, then kept in memory and written on every turn
  that cost something, so a restart keeps the spend.
- Checked before a turn; the turn's billed cost (every call, also one that was billed and then failed) is added after
  it. One turn may go past a limit, the next is refused (429, `Retry-After` = seconds to the reset). A typed message is
  refused before anything runs (nothing written); a button turn only if it needs a model call (`AllowanceUsed`, logged).
- Messages: "You've used today's chat allowance. It resets at midnight (Ottawa time)." / "You've used this week's chat
  allowance. It resets Monday at midnight (Ottawa time)." (checked first) / for the app's cap: "The chat has reached
  its usage limit for today. We're looking at adding more for tomorrow. Please check back after midnight (Ottawa
  time)."
- `meter` in every `/ask` answer (and its errors, and the streamed `final` / `error` line) and in `/ask/status`:
  `{"admin": false, "day": {"percent", "resets_at"}, "week": {"percent", "resets_at"}}` (UTC ISO times) or
  `{"admin": true}`. Percent is whole, capped at 100, at least 1 once anything is spent, and 100 only when the limit is
  reached. The page draws it under the chat bar: "Today [bar] 23% used · resets in 5 h 12 min" and "This week [bar] 9%
  used · resets Mon 12:00 a.m."; the admin sees "Admin: no limit".
- The hourly and daily typed-message limits (`CHAT_PER_HOUR`, `CHAT_PER_DAY`) count per user id, not per IP.
- The admin (`admin`) has no allowance; its spend is still recorded in `userspend` and counts toward the app's cap.
- Deleting an account deletes its `userspend` rows (D51). `userspend` holds no email, username or message.

## Dashboard

```bash
python scripts/chat_dashboard.py               # last 30 days, from Azure (AZURE_STORAGE_CONNECTION_STRING in the env or .env)
python scripts/chat_dashboard.py --days 7
python scripts/chat_dashboard.py --sample      # generated fake rows: no Azure needed
python scripts/chat_dashboard.py --no-open     # write the file only
```

Read-only (it never creates a table). Writes one self-contained HTML file, `redfin/output/chat_dashboard.html`
(gitignored, no external scripts), and opens it. It shows: turns, conversations (session ids), total $, $/turn mean and
p95, latency p50/p95, error rate, feedback rate and 👍 share; turns, cost and errors per day; per route and per prompt
version: turns, mean cost, latency, errors and 👎 rate (👎 / rated turns); per step p50/p95; the reason counts; the
latest 50 👎 or errored turns with message, answer, state, MLS, reasons and comment (rows expand). The numbers come from
`summarize()` (pure, tested).

## Triage: 👎 turns -> candidate eval cases (D45)

```bash
python scripts/chat_triage.py                    # last 14 days -> redfin/output/eval_candidates.json (gitignored)
python scripts/chat_triage.py --days 30
python scripts/chat_triage.py --sample           # the dashboard's fake rows, no Azure -> eval_candidates.sample.json
python scripts/chat_triage.py --promote cand-1a2b3c4d,cand-5e6f7a8b [--yes]
```

Read-only on Azure, like the dashboard (the telemetry readers never create a table). It takes every turn with a 👎 or
an `error_type`, joins its `chatcontent` row (message, state) and `chatfeedback` row (reasons, comment), and writes one
candidate per turn in the exact `requests.json` shape (`id`, `category`, `holdout`, `turns: [{message, expect}]`) plus
`provenance` (turn_id, date, rating, reasons, comment, error type, route, prompt versions, MLS):

- **expect** is prefilled from what the chat did (its route, the hard criteria and wishes of the search state after the
  turn, language, steering) and carries `"TODO"`. For a 👎 that is usually the wrong answer: correct it to what the
  chat should have done, then delete `TODO`.
- **Chains**: when earlier turns of the same conversation (same `session_id`, each within 30 minutes of the next) came
  before it, the candidate holds up to 3 turns (category guessed as `chain`). A button action or a turn without text
  breaks the chain, and only the turns after it are kept.
- **Skipped**: button actions (the eval replays typed messages only), turns whose text is gone (purged after 30 days, or
  `CHAT_STORE_TEXT=0`), turns already in the candidates file, and message sequences already in `requests.json`.
- **Promote** refuses a candidate that still has `TODO`, a route that is not a route, an unknown criteria key or an
  unknown category; gives it the next free id of its category (F9, C4, FR3, ...); prints every message and expect and
  asks before writing; appends only id, category, holdout and turns to `requests.json`, never the provenance or the
  comment. The candidate stays in the gitignored file marked `promoted_as`, which is how the same turn is never proposed
  again (requests.json holds no turn ids). The messages were scrubbed of emails and phone numbers when logged; read them
  for anything else personal before saying yes.
- New cases are not in the CI subset (`redfin.search.eval.ci.CI_IDS`) until you add them there and refresh the CI
  baseline (redfin/docs/LISTING_AGENT.md, "Eval in CI").

The selection, join, chains, dedupe and promote are pure functions tested in `tests/test_chat_triage.py`.

## Retention (purge)

```bash
python scripts/chat_purge.py --dry-run     # count what is due
python scripts/chat_purge.py               # delete it
```

Deletes `chatcontent` older than 30 days (180 when the turn has feedback), and `chatturns` and `chatfeedback` older than
365 days ("older than N days" = the turn's UTC date is before today − N). The selection is `chat_telemetry.purge_plan`
(pure, tested).

**Where it should run (proposed, not in this change):** once a day as a last step of `.github/workflows/daily_scrape.yml`,
after the daily run, with the same `AZURE_STORAGE_CONNECTION_STRING` secret:

```yaml
      - name: Chat telemetry retention
        if: always()
        run: |
          pip install "azure-data-tables>=12.5"
          python scripts/chat_purge.py
```

That workflow installs only `./redfin`, which does not include `azure-data-tables` (it is in the web app's
`requirements.txt`), hence the extra install. Until it runs, rows are kept longer than the stated retention, so it should
be added before relying on the 30-day promise.

## Known limits

- **Async writes**: rows wait in memory for the writer thread. A crash or a kill loses the rows still queued (typically
  the last few turns), and those turns' cost is then missing from the spend seed after the restart.
- **One replica, one worker**: the issued-turn map, the rate limits, the seeded ledger and the in-memory copy of each
  user's spend are per process (D24/D28). With more replicas, feedback for a turn answered by another replica would be
  refused, each replica would seed the full day's spend and then count on its own, and two replicas would overwrite
  each other's `userspend` rows.
- **A restart forgets the issued turn ids**: an answer shown before a redeploy can no longer be rated (404).
- **The seed is read once**: spend written by another process later the same day is not added.
- **Two turns of one user at once** (`CHAT_CONCURRENCY` is 2) can both pass the allowance check, the same one-turn
  overshoot the plan allows.
- The scrubbing is a regex: it catches the usual email and North American phone forms, not every way to write them, and
  no names or street addresses (a typed address of a listing is expected text here).
