# Engineering log (resume-oriented)

Only items a senior engineer or hiring manager would ask a follow-up question about: architecture and trade-offs, new
infrastructure, non-trivial algorithms and data modelling, reliability / security / cost work, production concerns.
**Not here:** bug fixes, refactors, renames, formatting, small UI tweaks, dependency bumps, minor features.
Rule of thumb: "Would an interviewer ask a follow-up about this?" If not, leave it out.
Never write a metric that was not measured; use `TBD` instead.

**Maintaining it:** add an entry in the same PR as the change (rule in the root [CLAUDE.md](../CLAUDE.md)), newest first, and refresh
"Resume bullets" when the change is significant. Fine-grained rationale lives in
[redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md) (`D<n>`); this file is the interview-level view and links to it.

Entry format:

```
### YYYY-MM-DD — <title>
**Area:** architecture | infra | data | algorithm | security | devops | product
**Decision / what:** ...
**Why / trade-offs:** ... (alternatives considered)
**Tech:** ...
**Impact:** ... (metrics if known, otherwise "TBD")
**Refs:** PR #, commit, or file links
```

---

## Project summary

A personal portfolio site plus **QuartierInsights** (quartierinsights.ca): a market-analytics web app for Ottawa real estate.
A scheduled scraper (Playwright) lands raw redfin.ca pages in Azure Blob (bronze), pure transforms rebuild typed Parquet tables
(silver), and a Flask + DuckDB app serves interactive sold and active-listing maps with neighbourhood analytics. The web app runs as
a container on Azure Container Apps, deployed from GitHub Actions; the static portfolio is published to GitHub Pages.
Stack: Python 3.10, Playwright, pandas / Parquet / DuckDB, Flask + gunicorn, Leaflet + Chart.js, Azure Blob / Container Registry /
Container Apps, Docker, GitHub Actions. Scale (2026-11-21): about 7.6K sold listings in silver, ~5,000 active listings seen per
census, 116 neighbourhood polygons, 154 offline unit tests. Single developer, personal and non-commercial.

## Resume bullets

- Added a draw-your-own-area filter shared by an interactive map, an LLM search chat and a daily batch job, keeping the
  coordinates out of every model prompt and log (no added tokens) by applying one validated polygon in code.
- Opened a paid LLM chat to anonymous visitors with layered abuse and cost limits and no stored IP address: an
  HMAC-signed cookie counter, an in-memory per-network limit (IPv6 /64), a server-checked bot challenge and a separate
  daily dollar budget, with tries refunded when a turn fails, including after a streamed response has started.
- Added saved searches whose LLM cost follows new data, not catalogue size: hard filters in code, one cached verdict per
  search, listing and text hash, a post-scrape GitHub Actions job under a persisted daily spend cap; measured on a local
  snapshot of 2,614 listings, one broad search cost $0.13 to backfill and $0.002 on a normal day.
- Built user accounts on Azure Tables with no unique constraints: race-free email and username uniqueness through
  insert-only index rows with rollback, email-code verification (Azure Communication Services, HMAC-stored codes with
  expiry and per-email limits) behind Cloudflare Turnstile, and signed-cookie sessions revocable on password change;
  then capped each account's LLM spend per local day and week (DST-correct windows) with a live usage meter.
- Extended an LLM search agent to a corpus four times larger inside the same 1 GiB container by replacing per-document
  term counts with an inverted index (identical BM25 scores) and rendering model context on demand, halving that corpus's
  memory; a code-graded eval on 36 turns showed 0 invented listings and 0 filter violations.
- Cut a web map's first data request from 5.6 MB to 81 KB over the wire (measured locally on a copy of production data) by sending only
  what the page draws and compressing responses, and capped listed results at 5,000 while keeping every statistic server-side over all
  matches.
- Architected a bronze/silver data pipeline on Azure Blob (write-once raw HTML, rebuildable Parquet tables) fed by Playwright scrapers,
  so parser fixes are re-runs instead of re-scrapes of a rate-limited source; about 7.6K sold listings in silver, 154 offline tests.
- Designed a price-band slicing census that snapshots ~5,000 active listings in ~41 page loads despite a 350-result cap per search,
  with raw slices saved as fetched and a completeness manifest so a blocked run resumes instead of restarting.
- Modelled sale history as an event table keyed by `(property_id, MLS)` and computed per-listing days-on-market from each listing's own
  events; listings showing more than a year on market dropped from 465 to 3.
- Built a one-command daily orchestrator (sold + active, text, freshness check, app reload) with independent failure domains and a
  read-only verifier, closing a silent failure in which 300 fetched pages never reached the maps and nothing errored.
- Shipped neighbourhood analytics for 116 Ottawa areas: compared seven boundary datasets on licence, size and coverage, assigned ~7.9K
  sales by vectorised point-in-polygon at read time (no re-scrape or silver rebuild when boundaries change), and set minimum samples from the
  price variance (CV ~0.5).
- Containerised the Flask / DuckDB app (gunicorn, one worker with 4 threads sized from a measured ~250 MB per process, non-root user,
  web-only dependencies) and kept credentials out of the image.
- Implemented blue-green CI/CD to Azure Container Apps with GitHub Actions: OpenID Connect login (no stored cloud secret), commit-SHA
  image tags built in ACR, a new revision tested at 0% traffic, public smoke tests, automatic traffic rollback, and a single billed revision.
- Automated a daily GitHub Actions scrape (06:00 UTC) with capped runs, a circuit breaker on consecutive blocks, checkpointing to Azure,
  and cookies injected from a repository secret; the transform step still runs when extraction stops early.
- Built an LLM-assisted listing search where code, not the model, routes each request (most turns: one $0.0001-0.0004 call, no
  ranking), hard filters match the map's exactly, and every quote the model cites is verified against the listing text; measured
  $0.0038 per ranked search on Claude Haiku 5.5.
- Evaluated it with a 30-request held-out eval: code checks for everything verifiable and a batched Opus judge (checked against
  50 hand grades, 100% within one grade) for subjective wishes; 0 invented listings or filter violations, precision@5 0.80 and
  0.87 over two runs vs 0.67 and 0.73 for BM25 alone, for $0.45, which kept the 20x cheaper model.
- Built grounded question answering over a home listing (lookup by key, structured verdict, every shown citation checked
  in code) behind a feature flag, with a 105-question evaluation: 94% verdict accuracy on 36 held-out questions and no
  invalid citations; kept switched off because one unsupported answer missed the release bar.
- Instrumented the LLM chat for production evaluation: every turn logged with a server-issued id, hashed prompt versions,
  per-step latency and cost, user feedback joined by that id, text scrubbed and kept 30 days against a year of metadata,
  and a self-contained dashboard comparing prompt versions by cost and thumbs-down rate.
- Added a prompt-change regression gate to CI for the LLM chat: prompts versioned by hash, a code-graded eval on a
  frozen, hash-verified corpus re-run only when a prompt changes, a retry rule against sampling noise and a hard dollar
  cap (about $0.02 per run), plus a script that turns thumbs-down production turns into labelled eval cases.
- Cut the LLM chat's time to first visible content on ranked searches to a median of 2.2 s (from the whole 5-8 s turn,
  measured locally) by streaming a code-written progress event between the two model calls as NDJSON, opt-in so the
  JSON API stayed unchanged, with slot, spend and logging owned by the turn's thread so client disconnects stay safe.
- Built a read-time sell-time curve (share of comparable sales closed by day N, 180-day window anchored on the latest sale, suppressed
  below 20 sales) and documented its survivorship bias rather than presenting it as a listing-time estimate.

---

## Log

### 2026-12-04 — A freehand lasso that turns any stroke into a valid polygon
**Area:** algorithm | product
**Decision / what:** Replaced point-by-point drawing, which was not intuitive in use, with one traced loop on phone or
mouse. The stroke is filled into a bitmap, the largest piece's outer edge is walked, smoothed and simplified to at most
40 points that never cross.
**Why / trade-offs:** Reading back what the stroke fills handles gaps, overshoots, crossings and double loops in one
step, instead of one geometric repair per kind of mistake; detail under a few screen pixels is lost. Three methods
(lasso, stretchable shape, brush) were prototyped before choosing. The server's validator stays the only judge.
**Tech:** Canvas 2D, morphological opening, connected components, boundary tracing, Douglas-Peucker, Pointer Events,
Leaflet 1.9.
**Impact:** In 3,000 random strokes, none was refused for crossing itself or for its point count; slowest conversion
58 ms on a desktop. Use in production: TBD.
**Refs:** D60, [drawshape.js](../static/js/drawshape.js), [drawarea.js](../static/js/drawarea.js), branch
`feature/draw-area`

### 2026-12-04 — A user-drawn geospatial filter shared by the map, the LLM chat and the daily job
**Area:** product | algorithm | security
**Decision / what:** A polygon drawn on the map filters the map, the listing chat and saved searches through one
validation and point-in-polygon module. The chat keeps it in its client-held state; the model never sees it. When the
model reads a place name that matches no area, the answer offers to draw it and re-runs the same parsed search.
**Why / trade-offs:** Handling the shape entirely in code keeps coordinates out of prompts and logs and adds no tokens,
at the price of carry-and-clear rules written by hand (a new place name or "anywhere" drops the shape) instead of left
to the model. Server-only validation avoids two copies of the geometry rules, at the price of one request per drawn or
dragged shape. A small hand-written Leaflet tool instead of an editing plugin.
**Tech:** Shapely (`contains_xy`), Flask, Leaflet 1.9, pandas; no new service or paid API.
**Impact:** TBD (use in production; share of unknown-place answers followed by a drawing).
**Refs:** D59, [drawn_area.py](../redfin/src/redfin/analytics/drawn_area.py),
[drawarea.js](../static/js/drawarea.js), branch `feature/draw-area`

### 2026-12-04 — Free chat questions for anonymous visitors, with layered limits
**Area:** security
**Decision / what:** Signed-out visitors get two questions. A question runs only if a signed cookie counter, a per-network
counter held in memory, a Cloudflare Turnstile token and a separate daily dollar budget (inside the app-wide cap) all allow
it, all checked before the model is called. Only successful answers count; a failure is refunded, including after a
two-step response has already sent its headers. Signed-in users keep their own budget and one reserved concurrency slot.
**Why / trade-offs:** Trying the product should raise sign-ups (not yet measured) without an open-ended bill or storing IP
addresses. Each layer covers another's hole: cookies can be cleared, shared addresses make a strict network limit unfair,
and the budget bounds whatever gets through. The network count lives in one process, which is correct for one replica only.
Rejected: fingerprinting (privacy) and hashed IPs in storage (not needed at one replica). Fails closed without Turnstile keys.
**Tech:** Flask, HMAC-signed cookies, Cloudflare Turnstile, NDJSON streaming, Azure Tables telemetry.
**Impact:** worst-case anonymous spend bounded at $0.50 per day plus the turns in flight; effect on sign-ups TBD.
**Refs:** D58; `app/free_chat.py`, `app/chat.py`, `tests/test_free_chat.py`.

### 2026-12-03 — Saved searches: a cached per-listing LLM verdict, run after the scrape under its own cap
**Area:** architecture
**Decision / what:** Users save up to two searches over the homes for sale (the map's filters and area, or a sentence read
once into a structured state and confirmed with a signed token). Hard filters run in code; typed wishes are judged by a
small model, one verdict per (search, listing, hash of the listing's text), cached. A GitHub Actions workflow chained
with `workflow_run` to the daily scrape judges only what is new, then any backlog, round-robin across searches, under a
daily cap whose spend is persisted so a re-run gets no new budget. The job's log holds counts only.
**Why / trade-offs:** Judging the whole catalogue daily would cost about as much as the first backfill every day; the
cache makes a day cost the new listings. A new prompt was needed because the chat's reranker picks the best 5 and cannot
say which homes match; its quality is not measured by the existing eval. On save only the best 80 text matches are judged
(user's allowance), the rest fill in daily. Alternatives: a scheduler inside the web process; embeddings (no threshold
that means "meets the wish", and no quote to check).
**Tech:** Python, Claude Haiku (structured output, quotes verified in code), Azure Tables (batch transactions), GitHub
Actions `workflow_run`.
**Impact:** Measured on a local copy of the 2026-12-02 snapshot (2,614 listings), not in production: first backfill of one
broad search 1,218 listings for $0.130 in 228 s; a normal day 20 listings for $0.0023. Match quality TBD.
**Refs:** D54; [redfin/saved/](../redfin/src/redfin/saved/), [app/searches.py](../app/searches.py),
[saved_searches.yml](../.github/workflows/saved_searches.yml)

### 2026-12-03 — Per-user LLM spend allowances with calendar windows in the users' time zone
**Area:** security | product
**Decision / what:** Each account may spend $0.15 a day and $0.35 a week on the chat's model calls. The day and week are
Ottawa's (midnight; Monday), not UTC, with the right length on daylight-saving days (23 and 25 hours). Spend is one row
per user per local date in Azure Tables. The week is the sum of its days, so there is no second counter to keep in step.
A turn is checked before it runs and charged after with everything it was billed, including a call that failed after
it was billed. A whole-app daily cap ($2) moved to the same local day; after a restart it re-reads that day's spend from
the turn log, which spans two UTC partitions. A two-row meter under the chat input shows percent used and the reset
time. Every answer returns it, so it updates after each turn without polling.
**Why / trade-offs:** Fixed calendar windows give the user a reset time to read ("resets at midnight") where rolling
windows cannot. Counting dollars rather than turns charges an expensive ranked search more than a cheap filter turn.
Allowing one turn past the limit avoids estimating cost before the model runs. Button turns are gated at the first
model call rather than up front, so free filter buttons keep working once the allowance is used. One process (by
design) keeps each user's spend in memory after one read; a failed read allows the turn but never writes, so it cannot
overwrite a larger stored total. Alternatives: rolling 24 h / 7 d windows, per-turn counts, a UTC day (resets in the
evening in Ottawa).
**Tech:** Python `zoneinfo` (America/Toronto), Azure Tables, Flask, NDJSON streaming, vanilla JS.
**Impact:** TBD in production. Offline, 32 tests cover both 2026 DST changes, day and week boundaries, the one-turn
overshoot, billed-then-failed turns and a restart; a golden-bytes test shows the answers are otherwise unchanged.
**Refs:** D52, `app/allowance.py`, `app/chat.py`, `tests/test_allowance.py`

### 2026-12-03 — User accounts on a key-value store: email-code sign-up, race-free uniqueness, revocable sessions
**Area:** security
**Decision / what:** Replaced a shared chat password with user accounts: sign-up with email, username and password,
confirmed by a 6-digit code sent through Azure Communication Services Email and gated by Cloudflare Turnstile; sign-in by
email or username, password reset by code, change password, delete account, and an admin login from a hash kept as a
platform secret. Accounts live in Azure Tables (no new database). Uniqueness of email and username comes from separate
index tables written with insert-only `create_entity`, which fails if the row exists, so two simultaneous sign-ups can
never claim the same name; the loser's partial rows are rolled back. Codes are stored only as an HMAC with the app key,
with expiry, a try counter and per-email send counters in the row, so the limits survive a restart. Sessions are signed
cookies (HttpOnly, Secure, SameSite=Lax) carrying a per-user generation number: a password change bumps it and signs
out every other device without a server-side session store. State-changing routes need a custom header (cross-site
forms cannot send it); passwords are scrypt; reset never reveals whether an account exists (same answer, email sent off
the request thread so timing matches); only failed sign-in tries count toward the lockout, counted before the check so
parallel guesses cannot slip past.
**Why / trade-offs:** A hosted identity provider (Entra External ID, Auth0) avoids storing passwords but adds a vendor
and a redirect flow for a one-person project; magic links avoid passwords but cost an email per sign-in. Azure Tables
has no unique constraints or transactions across tables, hence insert-only index rows plus rollback, and a cleanup of
index rows orphaned by a half-finished delete. In-memory rate limits are valid because the app runs as one process (a
documented constraint); anything that must survive a restart is in Tables.
**Tech:** Flask sessions, Werkzeug scrypt, HMAC-SHA256, Azure Tables, Azure Communication Services Email (SPF + DKIM on a
custom domain), Cloudflare Turnstile, pytest with fakes for every external call.
**Impact:** Sign-in now survives deploys (it did not with the per-process key). Offline tests cover codes, expiry, limits,
uniqueness races, session revocation and full account deletion. Production sign-ups, email deliverability and cost: TBD.
**Refs:** D51 in redfin/docs/DECISIONS.md, `app/accounts.py`, docs/ACCOUNTS_SETUP.md, docs/ACCOUNTS_PLAN.md

### 2026-12-03 — Isolating an LLM prompt change: code picks the prompt, so unrelated requests are byte-identical
**Area:** algorithm
**Decision / what:** To let the listing chat filter on percentages ("sold 10% under asking"), code detects a percentage
and only then sends a second prompt and schema (the old ones plus one block and one required object). Every other turn is
sent the previous request byte for byte, checked against the previous version.
**Why / trade-offs:** With one prompt, the CI eval caught two unrelated requests getting worse (a lost area; "more
recent" also lowering the price). Testing prompt text, schema and conversation state one at a time showed one failure
came from schema field order and the other from the added text, and rewording only moved the breakage. An optional field
was also left out by the model (12 of 22 wrong); a required object with 0 as "none" fixed it (0 of 33). Costs: two more
prompts to maintain, and the CI subset does not reach them. Alternatives: one prompt tuned by rewording; code-only
parsing of the percentage (follow-ups and French need the model).
**Tech:** Python, Anthropic structured outputs (Claude Haiku), prompt-version hashes, code-graded eval.
**Impact:** 0 problems on 27 percentage turns run twice; 36 of 36 on cases where no percentage should be added or kept;
requests without a percentage unchanged. $0.125 to diagnose and verify.
**Refs:** redfin/docs/DECISIONS.md D50; `redfin/src/redfin/search/criteria.py` (`wants_percent`).

### 2026-12-02 — The same LLM search agent over a second corpus, inside a 1 GiB container
**Area:** architecture | data | algorithm | devops
**Decision / what:** Extended the listing chat from homes for sale to 10,556 past sales: one engine with a `map` switch,
a sold corpus joined from four silver tables, a separate sold prompt and schema, its own eval set and CI baseline, and
the same limits, budget and streaming behind one route. Made it fit: an inverted-index BM25 with identical scores, cards
rendered on demand, freed pages returned to the OS after each build, two glibc arenas, and row dictionaries built only
for the homes a search reads.
**Why / trade-offs:** A second prompt instead of one shared one, so a sold change cannot move the active chat or its eval
(verified byte for byte with golden tests on the corpus, prompts and HTTP responses). Corpora stay lazy: a deploy is not
slower, but the first sold question waits for the build. Alternatives: a separate route or service (duplicated limits and
budget), a bigger container (monthly cost for a private beta).
**Tech:** Python, pandas, BM25, Claude Haiku 5.5 structured outputs, Flask NDJSON streaming, glibc `malloc_trim`,
Docker, GitHub Actions.
**Impact:** Sold eval (36 turns): routes 36/36, 0 invented listings, 0 filter violations, quotes 100%, 1 criteria failure;
ranking precision TBD. BM25 plus cards for 10,556 homes: sold corpus memory cut from about 350 MB to 170 MB (local RSS);
a search's own work from 1.15 s to 23 ms unfiltered (laptop). Container with both corpora: about 525 MiB of 1 GiB.
Spend for build and eval $0.079. Production latency and memory TBD.
**Refs:** branch `feature/sold-chat`; [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md) D48.

### 2026-12-02 — Two-step streamed answer for the LLM chat: show the filters while the ranking call runs
**Area:** architecture
**Decision / what:** A ranked chat turn makes two sequential model calls (criteria extraction about 2 s, then a rerank of
40 candidates about 5.5 s). The `/ask` endpoint can now answer as newline-delimited JSON: a progress event (the parsed
filters, match count and a code-written "Checking 40 of them for “hot tub”…") is sent as soon as the cheap call and the
filters are done, then the verified answer. Opt-in per request (`"stream": true`), so the plain JSON contract, the eval
harness and cached old clients are unchanged. The engine exposes one callback fired just before the rerank call; nothing
from the rerank enters the progress event, so no unverified pick or quote is ever shown. The turn runs on a worker
thread that owns the concurrency slot, the spend ledger update and the telemetry write, so a turn is logged exactly once
and keeps its slot until its last billed call returns, even when the client disconnects mid-stream. Validation and
refusals still answer with their HTTP status codes before any byte is streamed, and so does a failure before the first
line; only a failure after it becomes an in-band error event. The map redraws once, on the final answer.
**Why / trade-offs:** SSE needs GET (the turn is a POST with state), and streaming model tokens is not possible because
picks are checked in code after the full response. A worker thread was the smallest change that lets the request yield
a line from inside a synchronous pipeline; the cost is one extra thread per in-flight turn (capped at 2). Redrawing the
map on the progress event was rejected: pins would jump from all matches to the ranked five within seconds. Compression
middleware that compresses streams by default was kept off the stream by content type, guarded by a test.
**Tech:** Flask (`stream_with_context`), NDJSON over `fetch` + `ReadableStream`, Python threading/queue, gunicorn gthread,
Docker, Claude Haiku 5.5, pytest, Playwright.
**Impact:** measured locally on a frozen 2,171-listing snapshot with real Haiku (5 ranked searches): first visible
content at a median of 2.2 s (max 2.6 s) instead of after the whole turn (median 5.3 s, max 8.7 s in the same run;
7.6 s p50 in the earlier eval run); through gunicorn the progress event arrived up to 7 s before the answer. Production
time-to-first-line: TBD (now logged per turn as `progress_seconds`). No model, prompt or cost change; 25 new offline tests.
**Refs:** D47 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md), `app/chat.py`, `redfin/src/redfin/search/engine.py`,
`static/js/chat.js`, branch `feature/chat-progress`

### 2026-12-01 — Prompt-change regression gate for the LLM chat, and a feedback-to-eval-case loop
**Area:** devops
**Decision / what:** A GitHub Actions job on pull requests hashes every prompt (system text + output schema) on the PR and
on the merge base, in separate interpreters, and only when one differs re-runs a fixed 10-request subset of the chat's
eval against real Claude Haiku: code checks only (extracted criteria vs gold, route, invented listings, filter
violations, language, quote substring). It compares the result with a committed aggregate baseline and posts a table to
the job summary. A failing request is re-run once and a check counts only if it fails twice. A hard dollar cap is checked
on the worst-case estimate before any call. The corpus is a hash-verified frozen snapshot kept in a private storage
container, read through a SAS with read permission only, tied to a revocable stored access policy. A companion script
turns thumbs-down and errored production turns (D44 telemetry) into candidate eval cases, rebuilding multi-turn
conversations, and promotes hand-labelled ones into the committed request set without their provenance.
**Why / trade-offs:** eval cost and flakiness decide whether a gate gets kept or switched off: gating on a prompt hash
instead of on every file change keeps most PRs free, code-graded checks avoid paying for an LLM judge per PR, and the
retry rule absorbs sampling noise without averaging many runs. A frozen corpus makes scores comparable across runs;
freezing in the job from live data would have meant running base and PR side by side at twice the cost, with a
write-capable credential in a PR workflow. A separate container limits what the CI secret can read. Ten requests catch
a broken prompt, not small quality changes; the full eval still decides releases.
**Tech:** GitHub Actions (path filter, labels, job summaries, git worktree), Python, Azure Blob SAS + stored access
policy, Claude Haiku 5.5 via the Anthropic SDK, pytest.
**Impact:** about $0.02 per prompt-changing PR measured (cap $0.10, $0 when prompts are unchanged); across 3 runs on the
same prompts the gated metrics were identical, with 1 of 10 requests flaky and absorbed by the retry. Regressions
caught: TBD (none yet). 41 new offline tests.
**Refs:** D45 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md), `.github/workflows/eval_prompts.yml`,
`redfin/src/redfin/search/eval/ci.py`, `scripts/chat_triage.py`, branch `feature/eval-ci`

### 2026-12-01 — LLM chat telemetry: per-turn logs, feedback joined by id, prompt versioning, tiered retention
**Area:** architecture
**Decision / what:** Every listing-chat turn gets a server-made, time-sortable id and is written to Azure Table Storage
from a background thread: metadata (route, models, a content hash of each prompt + schema, tokens, cost, per-step
latency, result counts, error class) in one table kept a year, the scrubbed text (emails and phone numbers removed) in
another kept 30 days, and thumbs up/down with reason chips in a third, keyed by the same id so a rating points at one
answer and its prompt versions. The feedback endpoint accepts only ids the server issued in the last 24 h. Today's logged
spend seeds the in-memory daily cost cap after a restart. A read-only script turns the tables into a self-contained HTML
dashboard (cost and latency percentiles, error and feedback rates, per route / step / prompt version, flagged turns);
another applies retention.
**Why / trade-offs:** production traces with feedback are what an LLM product is evaluated and debugged from; versioning
prompts by hash makes a regression after a prompt edit visible without manual tagging. Splitting metadata from text keeps
trends for a year while personal text ages out in 30 days. Reused the existing storage account and writer pattern instead
of an observability SaaS (would ship visitor text to a third party) or App Insights (no per-row deletion, awkward joins).
Writes are asynchronous so the chat never waits on storage, at the price of losing the last queued rows in a crash.
**Tech:** Python, Flask, Azure Table Storage (azure-data-tables), inline SVG, vanilla JS, pytest.
**Impact:** TBD (no production traffic logged yet). 37 new offline tests (turn rows on every outcome, scrubbing, spend
seed, feedback validation and replay protection, dashboard numbers, retention selection).
**Refs:** D44 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md), [docs/CHAT_TELEMETRY.md](CHAT_TELEMETRY.md),
`app/chat_telemetry.py`, `scripts/chat_dashboard.py`, branch `feature/chat-telemetry`

### 2026-11-30 — Grounded question answering about one listing, with citations checked in code
**Area:** architecture
**Decision / what:** Added a retrieval-augmented answer step to the listing chat. The router sends a specific question about
one home to a path that fetches that home's structured facts, its amenity attributes and its description by key, asks
Claude Haiku for a structured verdict (yes / partly / no / value / not stated / refuse), one sentence and verbatim quotes,
then checks the result in code: a quote must be an exact substring of the home's data, an affirmative or negative verdict
without a valid quote becomes "the listing doesn't say", and a sentence with a number the data lacks or a fair-housing term
is replaced. Built an evaluation of 105 hand-verified questions with a third held out, scoring verdict accuracy,
"not stated" accuracy, unsupported answers and citation validity.
**Why / trade-offs:** one listing is about 1,250 tokens, so a key lookup beats a vector index (no embeddings until recall
across listings is measured and falls short). The substring check proves a quote exists, not that it supports the answer,
which is why the evaluation counts unsupported answers. Ships behind a flag that stays off until the targets are met.
**Tech:** Python, Claude Haiku 5.5 structured outputs, Flask, pandas / Parquet, pytest.
**Impact:** first tuning run (69 questions, Claude Haiku 5.5): 0 unsupported answers, 0 invalid citations, verdict
accuracy 0.855 against a 0.9 target, $0.025 for the run, p95 latency 4.2 s. Second tuning run after label and instruction
changes: 0.942, with 1 unsupported answer (target 0). Third run: 0.928 with 2, which traced to inconsistent labels for
related evidence. After one labelling rule, tuning met all targets (0.957, 0 unsupported). The single held-out run
(36 questions) scored 0.944 with 0 invalid citations but 1 unsupported answer, missing two targets, so the feature stays
off.
**Refs:** D41 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md), `redfin/src/redfin/search/answer.py`,
`redfin/src/redfin/search/eval/qa.py`, branch `feature/home-qa`

### 2026-11-29 — An LLM-judged eval with held-out requests decides the ranking model
**Area:** algorithm
**Decision / what:** A 30-request evaluation (36 turns, 10 requests held out and never tuned on) on a frozen 2,171-listing
snapshot. Code grades everything a database column decides (criteria vs gold, route, invented listings, filter violations,
quote substring checks); an Opus 5.5 judge, run as a cached Message Batch, grades only the soft wishes on the pooled top 5 of
each ranking method (TREC-style pooling); precision@5 and nDCG@5 compare the Haiku rerank with a BM25-only baseline, and 50
judge grades were checked by hand.
**Why / trade-offs:** an LLM judge scales where hand grading does not, but only after its agreement with a human is
measured; pooling grades every method on the same set; code checks keep the judge away from anything verifiable. The result
kept the cheaper model: Sonnet was not run because Haiku met the target and would cost ~20x more per ranked search.
**Tech:** Python, Anthropic Message Batches (50% discount), structured outputs, BM25, nDCG, Cohen's kappa, pytest.
**Impact:** all 7 targets met: 0 invented listings, 0 filter violations, 100% valid quotes, 36/36 routes, 0 criteria
failures; precision@5 0.80 / nDCG@5 0.93 vs 0.67 / 0.84 for BM25 alone; judge vs human 70% exact, 100% within one grade
(kappa 0.41); Haiku p95 latency 8.8 s; whole eval $0.45. Re-run 2026-12-01 on later prompts (D46): all targets met
again, precision@5 0.87 / nDCG@5 0.94 vs 0.73 / 0.87 for BM25, p95 10.1 s, $0.15 (judge cache reused).
**Refs:** redfin/docs/DECISIONS.md D36, D46, `redfin/src/redfin/search/eval/`, branch `feature/phase-b-eval`

### 2026-11-29 — LLM chat guardrails: topic restriction and prompt-injection defence at zero extra calls
**Area:** security
**Decision / what:** Restricted the listing chat to Ottawa real estate in layers: a 200-character cap defined once on the
server and fed to the page (live counter; blank messages refused before any work); a regex pre-filter that answers prompt
injection ("ignore previous instructions", persona swaps, "print your system prompt") and non-home tasks with a fixed reply
before any model call; an `off_topic` boolean added to the existing structured-output criteria call for everything subtler;
and a hardened system prompt that treats all visitor text as data. Mixed messages answer the real-estate part with a note;
flagged history turns are dropped so a blocked message never reaches a later prompt.
**Why / trade-offs:** A separate moderation/classifier call would double the cost of every turn; folding the flag into the
call that already runs costs nothing, and the code screen makes the obvious cases free and deterministic. The screen is kept
narrow because a false positive blocks a buyer: patterns need wording a home search never uses, with a test set of realistic
questions (mortgages, "is this a good deal", follow-ups like "cheaper") that must pass. The off-topic flag only wins when the
message changed nothing in the search, since the model returns the whole carried-over state.
**Tech:** Python regex, Claude Haiku 5.5 structured outputs (JSON schema), Flask, pytest.
**Impact:** injection attempts cost 0 API calls (measured locally); off-topic precision/recall on real traffic TBD.
**Refs:** D37 in [redfin/docs/DECISIONS.md](../redfin/docs/DECISIONS.md), `redfin/src/redfin/search/guard.py`, `app/chat.py`

### 2026-11-29 — A private chat that drives the map, with code-written answers
**Area:** product
**Decision / what:** A password-protected chat on the active-listings map answers simple questions (search, refine, one
home, sold-market figures) and applies each answer to the map through the page's own code: filters, pins, list and
insights follow the conversation, and filters changed by hand flow back into the chat. Most follow-ups are buttons that
cost no model call; a typed turn is one small-model call that only reads the question.
**Why / trade-offs:** A model-driven tool loop (the design mock-up's suggestion) would cost about 20 times more per turn and
let the model compute figures. Here code picks the route and writes every sentence (English and French), so the chat never
states a number the map doesn't show. Security: fail-closed password check, a signed HttpOnly SameSite=Strict cookie scoped
to the chat routes, per-visitor and app-wide spend limits, no message text or address logged.
**Tech:** Flask blueprint, itsdangerous, Anthropic API (Claude Haiku 5.5), Leaflet, vanilla JS, Playwright for the browser check.
**Impact:** Measured locally: $0.00013-0.00014 and 1.4-1.8 s per typed turn, buttons under 0.1 s. Usage and answer quality: TBD.
**Refs:** redfin/docs/DECISIONS.md D35, `app/chat.py`, `static/js/chat.js`

### 2026-11-29 — Listing search: code-routed hybrid retrieval with verified LLM evidence
**Area:** architecture
**Decision / what:** A plain-language home search over ~2,200 active listings. A small model turns each message into a
structured search state; plain code then picks one of nine routes (button actions, exact filters, few matches, no match, rerank,
market statistics, clarification, fair-housing and unanswerable replies), so most turns cost one cheap call and no ranking.
Hard filters reuse the map's own filter function (tests assert identical rows), a pure-Python BM25 shortlists 40 candidates, and
the model reranks numbered listing cards and must quote the description; a verifier rejects out-of-range picks and any quote
that is not an exact substring, and replaces steering-language reasons. Sold-market questions are computed in code, with
data-collection gaps named in the answer.
**Why / trade-offs:** Under 15k documents fit in memory, so no vector store; embeddings wait for a measured recall gap. Positions
instead of an MLS enum keep the output schema fixed (prompt caching, one grammar compile). Unknown attributes are never treated
as "no", and relaxation is fixed-order and stated, so the answer never silently changes the question. Fair-housing rules are
enforced in code as well as in the prompt. Alternatives: text-to-SQL (hard to verify), embeddings first, offline LLM
enrichment (fixed feature list), a model choosing the route (costs a call, can't be tested exhaustively).
**Tech:** Python, pandas, Anthropic API (Claude Haiku 5.5, structured outputs, prompt caching), BM25, shapely, pytest with a fake
model client.
**Impact:** Measured on 11 real searches: $0.0038 and 6.4 s mean per ranked search, $0.0001-0.0004 and ~1.5 s for every other
route; 0 invalid quotes or invented listings on that run. Quality (precision@5, nDCG@5): TBD (phase b eval).
**Refs:** redfin/docs/DECISIONS.md P12, redfin/docs/LISTING_AGENT.md, `redfin/src/redfin/search/`

### 2026-11-28 — One extractor for listing details, serving both search and the price model
**Area:** data
**Decision / what:** Detail pages embed the site's own API responses. A pure decoder turns them into shared sections, and the
pipeline writes them to separate silver tables: typed listing features (raw text kept next to every number), a long table of every
attribute, full descriptions, census extras and per-property location context (walk/transit scores, nearest rail, grocery and park,
schools). The active tables are rebuilt every daily run from pages already downloaded; the sold ones go through a silver_v2
rebuild-and-compare before the switch.
**Why / trade-offs:** No new requests to the source. One extractor for the listing search and the valuation model avoids
training/serving skew. Fields are keyed by stable reference codes rather than display labels, and a fill-rate check fails the daily
run when a field collapses (a silent upstream rename). Units are never guessed: lot dimensions whose unit was ambiguous in the data
are left out. Separate tables keep the map's load and the existing tables unchanged.
**Tech:** Python, `json.JSONDecoder.raw_decode`, pandas / Parquet (nested list and struct columns), Azure Blob.
**Impact:** Trial: 2,171 active listings with full descriptions (100%) and tax on 87%; 10,177 sold listings whose keys match the
live table exactly; 12,358 properties located; full sold rebuild in 201 s. Live and incremental in the daily run since
2026-11-28 (D34), with a coverage check (99.9% of active listings have location context). Use by the search chat: TBD.
**Refs:** `redfin/src/redfin/transform/details.py`, `redfin/tests/test_details.py`, [DECISIONS.md D32](../redfin/docs/DECISIONS.md).

### 2026-11-28 — Per-visitor rate limit on the public data routes
**Area:** security
**Decision / what:** A sliding-window limit (120 requests a minute per visitor) shared by the map's four data routes, held in
memory, answering 429 with `Retry-After`. Visitors are told apart by the proxy-supplied address (IPv6 by /64), and a visitor's
own `X-Forwarded-For` entries are ignored. Slider and radius requests are debounced so normal use stays far below it.
**Why / trade-offs:** One process, so no Redis or other shared store; the count resets on deploy and would multiply with more
replicas. Written in-house (no new dependency) so that no IP address reaches a log, in line with the cookieless analytics.
It protects uptime and cost against floods; it does not stop a patient scraper, who needs only a few dozen requests.
**Tech:** Flask view decorator, `collections.deque`, `ipaddress`, werkzeug `ProxyFix`.
**Impact:** TBD (not deployed).
**Refs:** `app/ratelimit.py`, `tests/test_rate_limit.py`, [DECISIONS.md D30](../redfin/docs/DECISIONS.md).

### 2026-11-28 — Closed public access to the data lake: photos split into their own container
**Area:** security
**Decision / what:** Raw pages and Parquet tables shared a publicly readable blob container with the listing photos. Photos
move to a second container that allows reads by name only; the data container becomes private. A dry-run-by-default,
re-runnable script copies the photos server-side before and after the cutover, with unchanged blob names.
**Why / trade-offs:** Azure sets anonymous access per container, so a split was needed. Proxying photos through the app
(load on the single replica) and signed URLs (expiry handling) were rejected. The photos themselves stay public.
**Tech:** Azure Blob Storage access levels and server-side copy, Python.
**Impact:** 12,208 photos (3.2 GB) copied with none missing; closing public access is TBD (not deployed).
**Refs:** `redfin/scripts/copy_images.py`, [DECISIONS.md D31](../redfin/docs/DECISIONS.md).

### 2026-11-28 — Sold map payload: slim first request, capped listing with server-side figures, compression
**Area:** architecture
**Decision / what:** `/points.json` returns only unique locations and the date range instead of every sale with its details.
`/filtered-points` lists at most 5,000 sales (newest first) and says so, while the summary and monthly chart are computed over every
match. Text responses are compressed (Flask-Compress: zstd, Brotli or gzip, by what the browser accepts) and cached files still answer
304. The deploy workflow sets minimum and maximum replicas to 1.
**Why / trade-offs:** One unauthenticated GET handed out the whole data set, and the page downloaded it on every visit while using only
coordinates and dates. A radius limit was rejected after measuring: 30 km around downtown holds 97% of the sales and the page allows
60 km. The result limit meant moving two averages, which the browser computed from the listed points, to the server summary, or they
would have been silently skewed. This is not anti-scraping: repeated narrower requests still collect everything; rate limiting waits
for a per-request cost or visible abuse. One replica trades burst capacity for a bounded compute bill and a single copy to reload.
**Tech:** Flask, Flask-Compress, HTTP content negotiation and ETag revalidation, pandas, pytest, Playwright browser checks, Azure
Container Apps.
**Impact:** first data request 5.6 MB -> 81 KB over the wire (431 KB uncompressed; 10,139 sales), neighbourhood boundaries 126 KB ->
31 KB, measured on a local server with a copy of the live data. Production figures: TBD (not deployed yet).
**Refs:** D28; branch `feature/map-data-limits`, PR TBD; `app/main.py`, `static/js/map.js`, `tests/test_map_payload.py`.

### 2026-11-22 — Blue-green deploy of the web app to Azure Container Apps (OIDC, one billed revision)
**Area:** devops
**Decision / what:** `deploy_azure.yml` runs on master pushes that touch the web app. It builds the image in Azure Container Registry
(`az acr build`, tag = commit SHA, never rebuilt), creates a new revision of the Container App at 0% traffic, tests it on its own
address, moves 100% of the traffic, smoke-tests the public domains, then deactivates every other revision. Any failure after the
traffic pin sends the traffic back to the previous revision. One deploy at a time (concurrency group, no cancel of a running deploy).
**Why / trade-offs:** Multiple-revision mode gives a test before visitors arrive, which Single mode cannot. Deactivating old revisions
makes rollback about a minute (reactivate in the portal) instead of instant, but avoids roughly doubling the compute bill for a rollback
speed this site does not need. Login is OpenID Connect with a federated credential scoped to `refs/heads/master`: no client secret
exists, only three identifiers are stored in GitHub, and the storage connection string lives only in the Container App secret. Role is
Contributor on one resource group; narrower custom roles were rejected because their minimum could not be verified without running
against Azure.
**Tech:** GitHub Actions, Azure Container Apps, Azure Container Registry, Azure CLI, OIDC / federated credentials, bash smoke-test helper.
**Impact:** Merges to master ship to production with a pre-switch test and automatic rollback; one replica billed (0.5 CPU / 1 GiB).
The workflow was written without being run against Azure; outcome of the first production run: TBD.
**Refs:** D25 in redfin/docs/DECISIONS.md; PR #12; `7e51caf`, `ad3f0a5`; `.github/workflows/deploy_azure.yml`, `docs/AZURE_DEPLOY.md`.

### 2026-11-22 — Containerised the web app: one gunicorn worker, four threads, web-only image
**Area:** infra
**Decision / what:** Dockerfile on `python:3.10-slim`, gunicorn `--workers 1 --worker-class gthread --threads 4 --timeout 120`, non-root
user, dependency layer before code layer, redfin installed editable with `--no-deps`, `.dockerignore` keeping `.env`, cookies, `.git` and
tests out of the image. The root `requirements.txt` was cut to what the web app imports (scraper packages and an old `requests` pin removed).
**Why / trade-offs:** `app/main.py` loads the Azure data at import time, so each worker process holds a full copy (measured about
250 MB, 290 MB peak) and `/refresh-data` would only reload whichever worker answered. One worker with threads shares one copy and
makes the reload deterministic; the cost is no multi-process parallelism, accepted at this traffic. Editable install because
`config.py` locates `redfin/data/neighbourhoods/` relative to its own file and a normal install would copy the package away from it.
Alternatives: several workers (needs reload fan-out or data moved out of process), a hosted database (rejected in D1).
**Tech:** Docker, gunicorn, Python 3.10, pip layer caching.
**Impact:** about 250 MB resident per process (measured); first sold request about 6 s while the neighbourhood frame builds. Image size: TBD.
**Refs:** D24; PR #12; `880ea0f`; `Dockerfile`, `.dockerignore`, `docs/DOCKER.md`.

### 2026-11-21 — Neighbourhood analytics: boundary selection and read-time spatial assignment
**Area:** algorithm
**Decision / what:** Both maps get a Circle | Neighbourhood switch over the 116 Ottawa Neighbourhood Study (Gen 3) polygons. Sales and
listings are assigned by vectorised point-in-polygon at app load and held in memory; nothing is added to silver. Border points go to
the lowest id (deterministic, never file order); points in no polygon land in an always-listed "unassigned" row so counts add up. The
polygon file (123 KB) is built by a script that repairs self-intersecting rings and simplifies all polygons together
(`shapely.coverage_simplify`, about 15 m) so shared borders cannot open gaps; the browser is served the same file that is counted.
**Why / trade-offs:** Seven boundary sets were compared on licence, area count, sales per area, names and coverage; ONS Gen 3 won (right
size, residents' names, whole city, open licence). Wards are too coarse, census tracts and dissemination areas have no names or too few
sales, OSM would add ODbL obligations. Minimum sample is 10 sales (sold) from the price variance (CV ~0.5 gives a ~19% standard error on
a median at n=10, ~11% at n=30) and 5 listings (active) because the snapshot averages about 3 per area; the active listing count needs no
minimum because it is a fact, not an estimate. Rejected: storing the id in silver (ties every rebuild to a boundary version, kept open as P5),
grouping by Redfin's free-text neighbourhood (inconsistent spelling).
**Tech:** shapely, GeoJSON, pandas, Flask, Leaflet, City of Ottawa open data (OGL).
**Impact:** all 7,852 sales with coordinates fell inside a polygon on 2026-11-21; boundary changes need only an app reload; the daily
scrape and the static-site build are byte-for-byte unaffected.
**Refs:** D17, D18; PR #9; `135a417`, `5ede195`; `redfin/src/redfin/analytics/neighbourhoods.py`, `redfin/data/neighbourhoods/`.

### 2026-11-21 — Daily orchestrator with failure isolation and a freshness gate
**Area:** devops
**Decision / what:** `python -m redfin.run.daily` runs discover, fetch, transform, census, active fetch, active transform and a text
transform as subprocesses, with the sold and active blocks independent (a failed discovery skips only the sold fetch; an incomplete
census still feeds the rest), one summary, and a non-zero exit if any step failed. Steps report counts to the parent through a JSON file
named in an environment variable (a subprocess cannot return numbers). A read-only `run.verify` fails the run if silver is not as new as the
newest bronze day (tolerance max(3 pages, 5%)) or the active snapshot is not as of the latest census; the run then asks the running app to
reload (`/refresh-data`). `--transform-only` rebuilds silver from saved bronze without touching redfin.ca.
**Why / trade-offs:** The trigger was a real incident: 150 sold and 150 active pages were fetched but no transform ran, and both maps
silently stayed on the 2026-10-18 data. A tolerance instead of "every bronze page is in silver" because a few pages are legitimately out
of scope. Rejected: parsing step stdout for the summary, having the app poll silver, adding the steps to the scheduled workflow (a
production change that needs its own decision).
**Tech:** Python subprocess orchestration, Parquet, Flask reload endpoint, pytest.
**Impact:** the "fetched but never reached the map" failure now fails the run; orchestration order and failure rules are covered by tests.
**Refs:** D14, D15, D16; `88672c7`, `57a7619`, `2e26453`, merge `3deb74a`; `redfin/src/redfin/run/`.

### 2026-11-21 — Active snapshot rebuilt from the newest page per MLS, reconciled against sold
**Area:** data
**Decision / what:** `transform.active` emits one row per census MLS using the newest detail page across all days, so a 200-page daily
batch grows the active list instead of replacing it; identity, price, status and coordinates come from the census row and a `page_day`
column records page age. Homes already sold are removed from the snapshot and written to `reconciled_out.parquet` with a reason.
**Why / trade-offs:** The match is on MLS only, and a row counts as a sale only with proof for its own MLS (a Sold event for that MLS or a
sale metric), never on a `Sold Date` alone, because the parser fills that field from earlier sales or the asking price. Matching on
`property_id` would hide a relisted home. The stated bias: hiding a live listing by mistake is worse than showing a just-sold one a day
longer. Rejected: deleting reconciled rows instead of keeping them aside.
**Tech:** pandas, Parquet, pytest on pure functions (selection and reconcile cases).
**Impact:** TBD (first multi-day daily runs pending; see STATUS "Next").
**Refs:** D14; `88672c7`; `redfin/src/redfin/transform/active.py`.

### 2026-11-21 — Sell-time curve computed at read time, with the survivorship bias stated
**Area:** algorithm
**Decision / what:** For the selected area and filters, the share of sales with `days_on_market <= N` for N = 0..180, over the 180 days
ending on the latest sale in the data (not the clock, so results are reproducible); suppressed below 20 sales. The maths is a pure,
unit-tested helper; windowing and filtering stay in the Flask layer.
**Why / trade-offs:** The circle and filters are free-form per request, so the set of curves is too large to precompute and there is no gold
layer yet. Known limit: only homes that sold are counted, so it understates how long a typical listing takes; the page says so. The
right fix (a survival estimate treating active listings as censored) needs listing history that is not yet kept, so it is deferred to the
observations table design.
**Tech:** pandas, DuckDB-backed sold view, Chart.js.
**Impact:** n/a (analytic feature); bias documented in the UI.
**Refs:** D13; `3da587a`; `redfin/src/redfin/analytics/sale_curve.py`.

### 2026-11-21 — Append-only decision log and an agent-assisted workflow
**Area:** devops
**Decision / what:** `DECISIONS.md` (ADR-style, append-only, supersede instead of edit), `STATUS.md`, committed invariants in
`redfin/CLAUDE.md` (write-once bronze, transforms never read the clock or contact redfin.ca, fixed blob prefixes), a read-only tool
allowlist, and a cheap helper agent for doc upkeep and code search. Branch policy: feature branches, PRs to master, master is production.
**Why / trade-offs:** One person, long-lived pipeline: the reasons for decisions otherwise get lost between sessions. Tool permissions are
limited to read-only commands; the invariants are written so refactors cannot silently change storage formats.
**Tech:** Markdown ADRs, Claude Code project instructions and subagent.
**Impact:** 25 decisions and 5 open questions recorded; rate-limit rules prevent unrequested scraping.
**Refs:** `23550fd`; `redfin/CLAUDE.md`, `redfin/docs/DECISIONS.md`, `.claude/agents/redfin-scribe.md`.

### 2026-10-18 — Census of active listings by recursive price-band slicing
**Area:** algorithm
**Decision / what:** A search page embeds at most 350 homes and page 2 repeats them, so pagination cannot enumerate the market. The area is cut
into price bands and any band over 340 results is split at its median price. Each band is stored raw (`bronze/search/<day>/`) as it is
fetched and a manifest written last states whether the day is complete. Active detail pages go to a separate prefix so the sold transform
cannot turn them into fake sales; active listings are keyed by MLS taken from the census, because 143 MLS numbers sit on two property ids.
**Why / trade-offs:** About 41 page loads cover ~5,000 listings with no private API calls and resume after a block. Alternatives
rejected: pagination (returns the same 350), fetching every detail page daily (thousands of requests against a rate-limited site).
**Tech:** Playwright, gzip JSON, Azure Blob prefixes, manifest-last commit marker.
**Impact:** ~41 page loads per ~5,000-listing census (as designed; full-day completeness tracked by the manifest).
**Refs:** D8, D9; `69dab2a`, `9691de7`; merged in PR #8; `redfin/src/redfin/extract/census.py`.

### 2026-10-18 — Sale-history event model and per-listing metrics
**Area:** data
**Decision / what:** Listings keyed by `(property_id, MLS)`; the full sale history stored as its own event table keyed by `property_id`
and tagged with each event's MLS; days on market, price-vs-ask and cumulative DOM computed from the sold listing's own events only.
**Why / trade-offs:** One Redfin page carries the history of every listing of a home, and the old code measured from the home's first-ever
listing. URL as key fails because discovery and canonical URLs are spelled differently; MLS alone is missing on some pages.
**Tech:** pandas, Parquet, pytest.
**Impact:** listings showing more than a year on market fell from 465 to 3 (148 had shown more than 1,000 days).
**Refs:** D4, D5; `6961a33`, `606023d`, `91be9bf`; `redfin/src/redfin/transform/metrics.py`.

### 2026-10-18 — Bronze / silver split with write-once raw pages and a rebuild-compare-switch release
**Area:** architecture
**Decision / what:** Extract only saves gzipped raw HTML (`bronze/<day>/`, never overwritten); transform rebuilds silver from bronze with pure
parsing code that never contacts the site or reads the clock. Full rebuilds default to `silver_v2/`, `compare_silver.py` diffs it
against `silver/` on the listing key, and only then is live silver rewritten.
**Why / trade-offs:** Before, a parser fix meant revisiting every page and the old scraper lost information for good by parsing at fetch
time. Now a fix is a re-run and requests to the source are spent only on new pages. Rejected: in-place rewrite with manual backups
(error-prone), a hosted database or dbt (MBs of data; dbt snapshots record when dbt ran, not when data was observed, which breaks
rebuild-from-bronze).
**Tech:** Azure Blob, Parquet, pandas, DuckDB, pytest.
**Impact:** deterministic rebuilds from bronze; live map never shows an unchecked rebuild. Row counts of the first full rebuild: TBD.
**Refs:** D2, D3, D6; `fe8d9bb`; `redfin/docs/ARCHITECTURE.md`.

### 2026-10-14 — Scraper reliability: bounded runs, checkpointing, circuit breakers
**Area:** devops
**Decision / what:** Run caps (300 detail pages per scheduled run), checkpoint to Azure every N listings, stop after 8 consecutive fetch
failures, discovery stops after 3 blocked pages and exits non-zero, images uploaded in parallel and a photo reference recorded only if the
upload succeeded, one blob listing replacing per-listing existence checks. The transform step runs `if: always()` so pages already saved
still reach silver after an early stop.
**Why / trade-offs:** A 403 used to make discovery loop forever (194 debug screenshots in one run) and partial runs lost their work. Hard caps
also keep volume low for a site whose terms prohibit automated access. Rejected: unbounded "scrape everything" runs.
**Tech:** Playwright, GitHub Actions, Azure Blob, Python concurrency.
**Impact:** runs terminate and keep partial progress; runbook for blocks in `redfin/docs/runbooks/fix-403.md`.
**Refs:** `b8de642`, `d86d007`; `.github/workflows/daily_scrape.yml`.

### 2026-10-14 — Secrets and scraper-state hygiene
**Area:** security
**Decision / what:** Stopped tracking the exported Redfin cookies and the Chrome profile (browser databases, crash metrics) and gitignored them;
the scheduled job receives cookies from the `REDFIN_COOKIES_JSON` repository secret and writes them to an ignored file at run time; the
storage connection string is only ever an environment variable or Actions / Container App secret.
**Why / trade-offs:** Session cookies and a browser profile are credentials. The cost is a manual cookie refresh every few weeks when the
anti-bot token expires (documented). The previously committed cookie file remains in git history.
**Tech:** GitHub Actions secrets, `.gitignore`.
**Impact:** TBD (no secrets in the working tree); history rewrite not done.
**Refs:** `52f93cf`, `b8de642`; `redfin/docs/runbooks/fix-403.md`.

### 2026-10-14 — Static portfolio build for GitHub Pages, with backend pages excluded
**Area:** devops
**Decision / what:** `build_site.py` assembles `_site/` from templates and static files, excludes the pages and
scripts that need the Flask / Azure backend (and strips the dashboard link from the published menu with an assertion that fails the build
if the link moves), and a Pages workflow deploys it on every master push.
**Why / trade-offs:** A free, zero-maintenance host for the portfolio while the data app lives elsewhere; explicit exclusion lists mean new
backend pages cannot leak into the public build by accident. Alternative: serving everything from Flask (cost and uptime for static content).
**Tech:** GitHub Pages, GitHub Actions, Python build script.
**Impact:** TBD.
**Refs:** `a6f059e`, `df4cef7`; `build_site.py`, `.github/workflows/deploy_pages.yml`.

### 2026-02-19 — Scheduled scraping to Azure Blob, Parquet and an in-process DuckDB for the map
**Area:** architecture
**Decision / what:** A GitHub Actions cron job scrapes new sold listings and writes Parquet to one Azure Blob container; the Flask app
loads the files into an in-memory DuckDB view and queries it per request. Later fixes in the same arc: merge new rows into existing data
instead of overwriting, load every historical month file, reuse one browser and block image requests during scraping, and set a CA bundle
for DuckDB's HTTPS access on the previous host.
**Why / trade-offs:** Data is thousands of rows, so a database server is cost and upkeep without benefit; Parquet gives types and fast loads
where the first scraper's CSV did not. Trade-off: data is loaded at process start, so new data reaches the site only on restart or reload
(addressed later in D15, D24, D25).
**Tech:** GitHub Actions, Azure Blob Storage, Parquet, DuckDB, Playwright, Flask.
**Impact:** automated daily refresh with no server to run; scrape speed gain from browser reuse and image blocking: TBD (not measured).
**Refs:** D1; `a433f7e`, `04f1a4d`, `58cc10f`, `199c8b6`, `f361164`.

### 2023-05-22 — ASL classifier served from Flask on a CPU-only host
**Area:** product
**Decision / what:** A PyTorch American Sign Language classifier exposed through a Flask endpoint on Heroku. The first TensorFlow model was
replaced with a PyTorch one, installed from CPU-only wheels, with weights loaded on CPU.
**Why / trade-offs:** The history shows repeated dependency work to get a CPU-only install to deploy (requirements pinned to CPU builds, an older
torch, no TensorFlow); the cost was a larger weights file (about 64 MB committed to the repo). The Heroku files were later removed (D12)
and the page is excluded from the static site. Why Heroku and the exact limits hit are not recorded in the repo.
**Tech:** PyTorch (CPU), Flask, Heroku.
**Impact:** TBD.
**Refs:** `4954e1a`, `ddaeb43`, `33cdfd2`; D12.
