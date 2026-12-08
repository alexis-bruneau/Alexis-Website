# Status

Last verified against the code and the live container: **2026-11-21**. Update this file in the same change as any
behaviour change (see redfin/CLAUDE.md, "End of task").

## Done

- **3D sold map, a spike** (D64, branch `3d_map`, 2026-12-07, tested in a local browser, **not merged, not adopted**):
  `/ottawa_map?map=3d` is MapLibre with 3D buildings and an "Open in Street View" link per listing; the usual pages are
  unchanged. Waiting for the owner to try it, on a real phone too. Code: `static/js/map3d.js`.
- **Pools: private and shared** (D60, branch `fix/chat-pool-filter`, 2026-12-04, tested offline
  (redfin/tests/test_pool.py); **not merged**): a "pool" search found no condo. New silver column `shared_pool`
  (building or community); `pool` stays private. "Pool" matches either, and the card, reasons, fact sheet, answers and
  a note say which; "no pool" matches neither. On local copies of 2026-12-02: for sale 114 -> 286 (condos 0 -> 160),
  sold 730 -> 1,066 (condos 16 -> 334, all 16 had shown a building pool as private). Active silver updates on the first
  daily run after the merge; **sold silver needs one full `transform.details` rebuild** (D60). **Not checked with the
  real model or in a browser.**
- **The area follows between the two maps** (D61, branch `feature/keep-map-view`, 2026-12-04, tested in a local browser
  with made-up listings at desktop, laptop, phone and landscape widths; **not merged**): Sold ↔ Active keeps the centre,
  zoom, Circle | Neighbourhood, the circle and the picked neighbourhood; filters are not carried. A reload or direct
  visit starts at the defaults. Affects the web app deploy. **Not checked on a real phone or with the real data.** Code:
  `static/js/mapview.js`.

- **Draw an area** (D59, branch `feature/draw-area`, 2026-12-04, tested offline
- **Draw an area** (D59 merged in PR #49; D60 on branch `feature/draw-area`, 2026-12-04, **not merged**): "Draw area"
  beside Circle | Neighbourhood on `/ottawa_active`; the shape filters the map, the listing chat and saved searches. An
  answer that could not place a name offers "Draw it on the map" (both chats) and redoes the search with no model call.
  Saved searches take `{"type": "polygon"}`; the daily job needs no change to its workflow. D60 replaces placing points
  one by one with a freehand loop (OK / Redraw, no point dragging). Tested offline
  (redfin/tests/test_drawn_area.py, tests/test_drawn_area_web.py) and in a local browser with made-up listings and a
  scripted model at desktop, phone and sideways sizes. **Not checked with the real model, on a real phone or in
  Safari.** Code: `analytics/drawn_area.py`, `static/js/drawarea.js`, `static/js/drawshape.js`.

- **Free chat questions for signed-out visitors** (D58, branch `feature/chat-free-questions`, 2026-12-04, tested offline
  (tests/test_free_chat.py) and in a local browser with a fake model at desktop, phone and landscape widths; **not
  merged**): 2 per browser (signed cookie), 6 per connection per 24 h (memory only), a Turnstile token, and
  `CHAT_ANON_DAILY_USD` (0.50 per Ottawa day) for all of them; then the sign-up prompt. Env: `FREE_QUESTIONS`,
  `FREE_PER_NETWORK`, `CHAT_ANON_DAILY_USD` (defaults apply; 0 switches off). Off without both Turnstile variables.
  **Not checked against the live Turnstile widget.** Code: `app/free_chat.py`. Landscape phones now show the chat's
  starters in one scrolling row (they covered the bottom tabs).

- **Saved searches, accounts phase 4** (D54, branch `feature/user-accounts-4-saved-searches`, 2026-12-03, tested offline
  (redfin/tests/test_saved.py, tests/test_searches.py), in a local browser at desktop and phone widths with a fake model,
  and costed with real Haiku on a local copy of the snapshot; **not merged**): up to 2 per account, from the map's
  filters and area or from a sentence read once and confirmed; run on save, then daily by `saved_searches.yml` after the
  scrape; one `/account` tab per search with every current match and a New badge. **The judge prompt's quality is not
  measured.** Needs GitHub secret `ANTHROPIC_API_KEY` (docs/ACCOUNTS_SETUP.md). Code: `redfin/src/redfin/saved/`,
  `app/searches.py`.

- **Favourites and the account page, accounts phase 3** (D53, branch `feature/user-accounts-3-favourites` from the phase 2
  branch, 2026-12-03, tested offline (tests/test_favourites.py) and in a local browser at desktop and phone widths on
  fixed data; **not merged**): a heart on the opened listing of `/ottawa_active` saves the home (at most 200; signed out
  it opens a sign-in prompt); `/account` has Favourites and Settings tabs, each card Active (with the price change),
  Sold (price and date) or Off market. Code: `app/favourites.py`, `static/js/favourites.js`.

- **Chat allowance and usage meter, accounts phase 2** (D52, branch `feature/user-accounts-2-limits`, 2026-12-03,
  tested offline (tests/test_allowance.py) and in a local browser with a fake model at desktop and phone widths;
  **not merged**): each user may spend $0.15 per Ottawa day and $0.35 per Ottawa week (Monday) on chat model calls
  (`userspend` table; admin exempt), the global cap `CHAT_DAILY_USD` is 2.00 by default and counts the Ottawa day, the
  hourly/daily question limits count per account, and a two-row meter under the chat bar shows today's and this week's
  use with the reset time (both maps). Code: `app/allowance.py`.

- **User accounts, phase 1** (D51, branch `feature/user-accounts`, 2026-12-03, tested offline (new tests in
  tests/test_accounts.py) and in a local browser with the codes printed to the console; merged 2026-12-03 (PR #41);
  its secrets: docs/ACCOUNTS_SETUP.md): sign-up with email + username + password + Cloudflare Turnstile and a
  6-digit emailed code (Azure Communication Services Email), sign-in by email or username, password reset by code,
  change password, delete account, an `admin` login from `ADMIN_PASSWORD_HASH`, a session cookie signed with
  `SECRET_KEY` (a restart no longer signs anyone out), `/account` and `/privacy`. `CHAT_PASSWORD` and `/ask/login` are
  gone: a signed-in user sees the chat bar, a signed-out one "Sign in to ask about listings". The sold map's chat (D48)
  needs sign-in too (the user's decision; the sold map gets no other account feature). Code: `app/accounts.py`.
  Phases 2-4 (allowances, favourites, saved searches): docs/ACCOUNTS_PLAN.md.

- **The chat filters on how much a price differs** (D50, branch `feature/chat-price-pct`, 2026-12-02, tested offline and
  in a browser with a fake model; **not merged**; real Haiku 2026-12-03): "sold 10% under asking" and "a listing with a 20% drop" used to drop
  the number. Both maps now take a size (at least / at most / between / around), a direction and a basis ("since first
  asking" or "since the last update"). Chips name both ("≥10% under final ask"), cards and one-home sheets show the
  percentage for that basis, market questions apply it, and it is never relaxed. Only a turn with a percentage gets
  the percentage prompt; every other turn is sent exactly what master sends. The `percent` eval requests (27 turns) ran
  twice with 0 problems; ranking not judged.

- **The listing chat on the sold map** (D48, branch `feature/sold-chat`, 2026-12-02, tested offline, with real Haiku and
  in a browser; **not merged**, off in production like the active chat until its secrets are set): a Chat panel and an
  Ask tab on `/ottawa_map` over 10,556 sales. Same engine, password, limits, budget and two-step answers; a sold prompt
  of its own (periods, over / under asking, "these have sold"); sale cards (sold price, date, difference from asking,
  days to sell); the pins follow the answer. `/ask` takes `"map": "sold"`; `chatturns` has a `map` column. Sold eval
  `sold-3`: all code-graded targets met (1 criteria failure); **ranking quality not judged**. Both corpora loaded: about
  525 MiB of 1 GiB.

- **A ranked chat answer in two steps** (D47, branch `feature/chat-progress`, 2026-12-02, tested offline, with real Haiku
  on the eval snapshot through the dev server and gunicorn, and in a browser; not merged): the page asks `/ask` with
  `"stream": true`; on a ranked search the server sends a progress line (chips, match count, "Checking 40 of them for
  “hot tub”…") as soon as the filters are done, then the answer. First line median 2.2 s instead of the whole turn
  (final median 5.3 s, max 8.7 s; 5 ranked searches). The map changes once, on the answer. Without `"stream"` `/ask` is
  unchanged. Whether Azure's ingress buffers the stream is not checked yet (docs/AZURE_DEPLOY.md, Part 8, step 6).
- **Criteria fixes and phase b re-run** (D46, branch `fix/eval-drift`, 2026-12-01, real Haiku, not merged): a question
  about one home ("tell me about the cheapest one") no longer empties the search (it showed the cheapest home in all of
  Ottawa and cleared the filters), and "houses" means Single-family. Full phase b re-run on the current prompts (`haiku-3`):
  **all 7 targets met** (0 invented, 0 violations, quotes 100%, routes 36/36, 0 criteria failures, precision@5 0.87 /
  nDCG@5 0.94 vs BM25 0.73 / 0.87; p95 10.1 s, rerank p95 10.7 s). Recommendation: switch `CHAT_RERANK=1` on (the user
  decides). CI baseline refreshed: every metric 0. Spend $0.17.
- **Eval in CI and chat triage** (D45, branch `feature/eval-ci`, 2026-12-01, tested offline and with 3 real Haiku runs
  of the CI subset, merged into master): `.github/workflows/eval_prompts.yml` re-runs 10 phase b requests (code checks only,
  capped at $0.10, about $0.02 measured) on a PR to master that changes a prompt, and fails when it does worse than
  `search/eval/scores/ci-baseline.json`. The corpus is the D36 snapshot in the private container `redfin-eval`, read
  with a read-only SAS. **Not active until the one-time setup** (LISTING_AGENT.md, "Eval in CI": `publish-snapshot`,
  `make-sas`, secrets `ANTHROPIC_API_KEY` and `EVAL_SNAPSHOT_SAS_URL`, label `run-evals`). Baseline on master's prompts:
  2 criteria failures (C3.3, H1.1, stable across 3 runs), everything else 0; fixed in D46 (baseline now all 0). `python scripts/chat_triage.py [--days 14]
  [--sample]` turns 👎 / errored turns into candidate cases (gitignored); `--promote` moves labelled ones into
  requests.json. Doc: docs/CHAT_TELEMETRY.md, "Triage".
- **Chat telemetry** (D44, branch `feature/chat-telemetry`, 2026-12-01, tested offline and on a local run without
  Azure, not yet deployed): every chat turn that does work gets a `turn_id` and goes to Azure Tables `chatturns`
  (metadata, 365 days) and `chatcontent` (scrubbed text, 30 days; 180 with feedback); 👍/👎 with reason chips and a
  comment under each answer go to `chatfeedback` through `POST /ask/feedback`. Prompt versions (sha256 of prompt +
  schema) and per-step timings are stored per turn; today's spend in `chatturns` seeds the daily cap after a restart.
  Dashboard: `python scripts/chat_dashboard.py [--days 30] [--sample]`; retention: `python scripts/chat_purge.py
  [--dry-run]`, not scheduled yet (proposed for the end of `daily_scrape.yml`). Doc: docs/CHAT_TELEMETRY.md.
- **Questions about one home** (D41, branch `feature/home-qa`, 2026-11-30, tested offline and with real Haiku through the
  evaluation, not yet tried in the running app, off in the web chat unless `CHAT_ANSWERS=1`): "does it have a fenced yard?" about the selected home gets a yes / partly / no / value /
  not stated answer written from that home's facts, attributes (`silver/active/listing_attributes.parquet`, newly loaded)
  and description, with quotes checked in code; safety and "who lives there" questions get a fixed reply. Evaluation:
  `python -m redfin.search.eval.qa` (105 questions in the gitignored `redfin/output/qa_set.json`, 36 held out; targets:
  0 unsupported answers, 0 invalid citations, verdict and "not stated" accuracy at least 0.9). **First tuning run on real
  Haiku (2026-11-30, 69 questions): verdict accuracy 0.855, below the 0.9 target**; 0 unsupported answers, 0 invalid
  citations, "not stated" 7/7, refusals 4/4, $0.025, latency p50 3.6 s / p95 4.2 s. All 10 misses are questions made
  from the ranking grades (25/35; the user's own questions 33/33), mostly "partly" where the label says "yes" for size,
  light or two-part wishes. Then 4 labels were changed (H10, H18 to "not stated"; H17, H35 to "partly") and two rules added
  to the answer instructions (read the whole description; size said in other words counts). **Second tuning run: verdict
  accuracy 0.942, but 1 unsupported answer (target 0) and "not stated" 8/9 = 0.889 (target 0.9)**, both from one case;
  $0.025. **Third tuning run**, after two more rules (a size word counts only for what it describes; related information
  is not an answer): accuracy 0.928, 2 unsupported, "not stated" 7/9 = 0.778; $0.024. Open problem: the labels are not
  consistent about related-but-weaker evidence ("partly" for a patio asked as a balcony, "not stated" for herringbone
  flooring asked as hardwood). The user then chose one rule: related evidence is "partly" (3 tuning labels changed; the
  held-out labels already fitted it). **Fourth tuning run: all targets met** (accuracy 0.957, 0 unsupported, "not stated"
  6/6, $0.025). **Held-out run (once, 36 questions): targets not met**: accuracy 0.944, 1 unsupported (target 0), "not
  stated" 5/6 = 0.833 (target 0.9), 0 invalid citations, refusals 3/3, $0.012, p95 4.8 s. The held-out misses have not
  been read. Not released; the flag stays off.
  The instructions were written after all the questions had been read, and one example in them resembles a held-out
  question, so the held-out figures are probably optimistic. The 19 routing cases of D37/D40 pass with the new criteria prompt
  ($0.003); the phase b eval was re-run on 2026-12-01 (D46, all targets met).
- **The chat drops old filters on a new search** (D39, branch `fix/chat-new-search`, 2026-11-29, tested offline and with
  18 real Haiku cases, merged into master): "find me ..." starts from empty filters; "cheaper", "what about Kanata?" or
  "only with a garage" still build on the current search.
- **Chat guardrails** (D37, branches `feature/chat-guardrails` and `feature/merge-chat-guardrails`, 2026-11-29, tested
  offline and in a local browser with real Haiku before the merge with master): messages capped at 200
  characters (live counter on the page; blank ones refused), a code pre-filter for prompt injection and non-home tasks
  before any model call, an `off_topic` flag from the criteria call, and a fixed "I can only help with homes for sale or
  sold in Ottawa" reply (route `off_topic`). Mixed messages answer the real-estate part with a note. Off-topic turns count
  against the limits and are logged. The merge combined its prompt with D39's. Checked on 2026-11-30 with real Haiku (19
  cases: new searches, follow-ups, off-topic, mixed, real-estate questions; English and French): 17/19 at first, because
  Haiku took two off-topic messages for new searches and dropped every filter; `route.pre_search_route` now treats an
  off-topic turn with an empty search as off-topic and keeps the previous search, then 19/19 ($0.0062 for both runs).
  One run per case, so this is not a rate. The phase b eval was re-run on the combined prompt on 2026-12-01 (D46).
- **Private listing chat on /ottawa_active** (D35, branch `feature/listing-chat`, 2026-11-29, tested offline and in a
  local browser, **not merged**, off in production until its two secrets are set): a Chat tab (desktop) and an Ask tab
  (phones), password-protected, "Work in progress". Answers simple questions (find homes, refine, one home, market
  figures, fair-housing and unanswerable replies) and drives the map: filters, pins, list and insights follow each answer.
  Wish ranking is off until the phase b eval. Limits: 30 questions/hour, 100/day per visitor, $1/day API spend.
- **Listing search, phase a** (P12, branch `Rag-listing`, 2026-11-29, tested offline + 11 real Haiku searches, **not merged**,
  not in the web app yet): `redfin.search` turns a plain-language request into up to 5 active listings with verified quotes,
  or answers a sold-market question ("average sale price this year") from the sold data in code. Routes are picked by code
  (filters only, rerank, few matches, no match, market stats, clarify, fair-housing and unanswerable replies, buttons).
  CLI: `python -m redfin.search.cli pull` (local copy of the tables, gitignored), `filters '<state json>'` (no API),
  `ask "..." --allow-api`, `batch FILE --allow-api`, `ledger`. Measured: rerank route $0.0038 and 6.4 s mean, other routes
  $0.0001-0.0004 and ~1.5 s; spend so far $0.0199 of the $5 build-and-test budget (gitignored ledger
  `redfin/data/search_ledger.jsonl`). The "bungalow" rule was tightened after the trial (houses only) and is not re-tested yet.
- **Listing details are live and in the daily run** (D34, branch `Rag-listing`, 2026-11-28, tested offline, **not merged**):
  the six D32 tables are in live `silver/` (checked 2026-11-28: active features, text and attributes 2,171 rows, census extras
  4,333, sold `listing_features` 10,177, `property_location` 12,358; the sold two are identical to the silver_v2 trial).
  `run.daily` gains step 8, `transform.details --incremental --out-prefix silver`, after `transform.active` and before
  `verify`, so new homes get a location row. `run.verify` now requires the sold features table and checks that at least 95%
  of active listings have a location row (2,169 of 2,171 on 2026-11-28) with walk/transit scores filled.
- **Search engine basics for the maps** (D33, `feature/seo`, 2026-11-28, tested locally, **not deployed**): titles,
  descriptions, canonical and social preview tags, icons, a heading with a short introduction, `/robots.txt`,
  `/sitemap.xml`, a 301 from `/`, portfolio pages kept out of the domain's search results. **To do by hand after the
  deploy:** submit `sitemap.xml` in Google Search Console and Bing Webmaster Tools.
- **The data routes are rate limited** (D30, `feature/rate-limit`, 2026-11-28, tested locally, **not deployed**): 120
  requests a minute per visitor over the four map data routes, then HTTP 429 and a "wait a minute" message. It stops
  floods, not a patient scraper. **After the first deploy:** check that one visitor being limited does not limit others
  (docs/AZURE_DEPLOY.md, "Cost limits").
- **Listing details in silver** (D32, branch `Rag-listing`, 2026-11-28, tested offline and trialled into `silver_v2/`;
  live and in the daily run since D34): `transform.details` decodes the API data embedded in every detail page.
  `transform.active` writes `silver/active/listing_features`, `listing_attributes`, `listing_text` and `census_extras`
  (.parquet) every run from the pages it already reads. `python -m redfin.transform.details` writes the sold
  `listing_features.parquet` and `property_location.parquet` (silver_v2 by default; not in the daily run until the silver_v2
  comparison is accepted). `run.verify` fails when a field's fill rate falls below half the rate measured on 2026-11-28.
  Trial (2026-11-28): 2,171 active listings (fill: tax 87%, sub-type 94%, basement 92%, parking 94%, heating 92%,
  stories 83%, lot area 56%, condo fee 37%; full description 100%, highlight tags 98%), 4,333 census extras, 10,177 sold
  listings (keys equal live `listed_properties` exactly), 12,358 properties located (walk score 100%, schools 99.6%).
- **Photos in their own container** (D31, 2026-11-28, **deployed**): photos are served from the public `redfin-images`
  container and `redfin-data` (bronze, silver) is private. 12,208 photos copied, none missing.
- **Map limits follow the listings** (D29, `feature/map-data-limits`, 2026-11-28, tested locally, **not deployed**): both maps
  drag to about 100 px past the outermost listing, panels included.
- **The sold map sends less** (D28, `feature/map-data-limits`, 2026-11-28, tested locally, **not deployed**): `/points.json`
  holds only locations and the date range, `/filtered-points` lists at most 5,000 sales (figures still count all),
  responses are compressed, deploys cap the app at 1 replica. **To do by hand:** the Azure budget alert
  (docs/AZURE_DEPLOY.md, "Cost limits"). Scraping and bots are not blocked.
- **New sales are fetched first** (D27, `fix/sold-queue-newest-first`, 2026-11-26, tested offline, **not yet run against
  redfin.ca**): discovery puts the sales not yet in silver on top of the queue, newest first; older queued URLs get what is
  left of the limit. Before, a backlog in the committed queue kept the live map at 2026-11-22.
- **Sold pipeline in production** (daily on master): discover_sold → fetch_sold (≤ 300 pages/run) → `transform.sold
  --incremental --out-prefix silver`. Live silver: 7,577 listings in 3 monthly `listed_properties` files, plus
  `silver/sale_history.parquet`.
- Per-listing sale metrics (`sold_vs_last_list`, `sold_vs_original_list`, `days_on_market`, `cumulative_dom`) from the
  sold MLS's own events.
- Photos in `images/`, Street View fallback behind `SAVE_STREETVIEW`, `scripts/backfill_images.py`.
- **Active listings (manual, not scheduled)**: `extract.census` (price-band slices, manifest), `extract.fetch_active`,
  `transform.active` → `silver/active/listings.parquet`; `/ottawa_active` map with a Sold | Active switch. One census
  before the daily command existed (2026-10-18); the live snapshot is still that one (50 listings) until the first daily run.
- **`python -m redfin.run.daily`** (D14, written offline, **not yet run against redfin.ca**): one command a day: up to 200 new sold
  listings + up to 200 active detail pages, census, silver rebuilt. `fetch_active` picks never-fetched listings first, then
  the stalest page; `transform.active` uses the newest page per census MLS across all days (so the active list grows by
  ~200 a day) and moves homes that are already sold into `silver/active/reconciled_out.parquet`. `/active-points` hides
  non-Active census rows. Tests cover the selection, the reconcile and the orchestrator's order and failure rules.
- **Folders show the lineage** (D16): `extract/` (1. scrape) -> `transform/` (2. bronze -> silver) -> `run/` (3. the commands:
  `python -m redfin.run.daily --limit-sold N --limit-active N`, `python -m redfin.run.verify`). `pipeline.py` was removed
  (`run.daily --skip-active` replaces it).
- **The daily run also finishes the job** (D15): after the transforms it runs `transform.text`, then `redfin.run.verify` (silver is as
  new as the newest bronze day and the latest census, else the run fails) and asks the running app to reload
  (`POST /refresh-data`). `python -m redfin.run.daily --transform-only` rebuilds silver from the bronze already saved without
  contacting redfin.ca. Found on 2026-11-21: 150 sold and 150 active pages had been fetched but the transforms had not run, so
  the maps still showed the 2026-10-18 data (50 active listings, no 2026-11 sold file).
- **The scheduled run is the whole pipeline** (D26, `feature/daily-pipeline-ci`, not merged yet): `daily_scrape.yml` calls
  `redfin.run.daily` (sold block, census, active block with sold homes removed, verify, reload of quartierinsights.ca). `/refresh-data`
  now needs the `X-Refresh-Token` header (env `REFRESH_TOKEN`); without that variable only loopback is accepted.
- **Listing text**: `transform.text` → `silver/listing_text.parquet` (already run against live silver).
- **Package restructure** (2026-11-21): `redfin/` package, `config.py`, shared browser helpers, lazy Azure client, docs
  under `redfin/docs/`. See D11.
- **Insight charts on /ottawa_active** (branch `feature/active-insights-charts`, not merged yet): scatter of % change from the
  original listing price vs days on market (linked to the map and list; header, tabs, legend and grid styled like the sold chart), clickable days-on-market and cut-depth histograms that cross-filter, and a sell-time curve from the sold
  data (`redfin.analytics.sale_curve`, D13). Flask-only: not in the Pages build or the daily scrape.

- **Neighbourhoods on the sold and the active map** (branch `feature/neighbourhoods`, D17, D18; not merged yet): `/ottawa_map` and
  `/ottawa_active` have a Circle | Neighbourhood switch. Neighbourhood mode draws the 116 Ottawa Neighbourhood Study (Gen 3, City of
  Ottawa open data) polygons shaded by a metric (sold: median price, days on market, sold vs ask; active: listing count, median
  asking price, days on market, share with a price cut) with a legend; the area under the pointer glows; a click or a table row
  selects one, and the insights, markers and listings then show that neighbourhood under the same filters. A sortable table lists
  every neighbourhood, reruns on every filter change, and is the "Areas" tab on phones. Estimates are greyed below 10 sales (sold) or
  5 listings (active); the active listing count is exact and always coloured. The active page also got the phone tab bar it lacked
  (its "Listings" button showed nothing on a phone), and on both pages the Sold | Active switch is no longer hidden by the controls
  bar on phones. Read time only (`redfin.analytics.neighbourhoods`, `sale_filters`, `active_filters`): nothing new in silver, no blob
  change; the daily scrape and the Pages build are untouched. Boundaries and licence: `redfin/data/neighbourhoods/README.md`.

- **Silver from 2025-06 only, sold map opens on 6 months** (D22): `config.SILVER_MIN_MONTH`; the old month files still in live
  `silver/` go away only on a full rewrite. The sold map's date slider defaults to the last 6 months (Clear All too).

- **Docker image for the web app** (D24, `feature/docker`): runs locally (`docker run --env-file .env`), about 250 MB of memory,
  not deployed yet. Root `requirements.txt` is now web-only, which also removes the old `requests==2.24.0` pin. Guide: `docs/DOCKER.md`.

- **Automatic deploy to Azure** (D25, `feature/docker`, written offline, **not yet run**): `.github/workflows/deploy_azure.yml` builds the image
  in `acralexisbruneau` (tag = commit SHA) on master pushes, creates a new revision of `ca-alexis-web`, tests it, moves the traffic,
  smoke tests quartierinsights.ca, and rolls the traffic back if that fails. Needs the one-time setup in `docs/AZURE_DEPLOY.md`
  (Multiple revision mode, app registration with a federated credential, Contributor on `rg-alexis-web`, three GitHub secrets).
  The first run is the merge of this branch.

## In progress

- `feature/phase-b-eval` (P12 phase b, 2026-11-29): the eval harness `python -m redfin.search.eval` (30 requests in
  `search/eval/requests.json`, 10 held out; frozen snapshot of 2,171 listings as of 2026-11-28 in the gitignored
  `redfin/data/eval_snapshot/`; code checks, BM25 baseline, Opus judge batch, hand check, aggregate scores in
  `search/eval/scores/`). **Run 2026-11-29 (D36): all 7 targets met** on run `haiku-2` (0 invented listings, 0 filter
  violations, quotes 100% valid, 36/36 routes, 0 criteria failures after a prompt fix on 4 tuning requests,
  precision@5 0.80 and nDCG@5 0.93 vs BM25 0.67 / 0.84). Opus judge agrees with the user's 50 hand grades 70% exactly,
  100% within one grade (kappa 0.41). Haiku p95 latency 8.8 s (rerank 9.6 s). Sonnet not run (skipped). Spend $0.45.
  Merged with D39. Re-run on 2026-12-01 on the current prompts (D46, run `haiku-3`): all 7 targets met, precision@5
  0.87 / nDCG@5 0.94 vs BM25 0.73 / 0.87.
- `feature/docker` (D24, D25): Docker image and Azure deploy workflow; PR to master not opened yet. Azure/GitHub setup per `docs/AZURE_DEPLOY.md` first.
- `feature/daily-run` (D14, D15): the daily command, merged with master (which has the restructure). PR to master not merged yet.
- `feature/active-insights-charts` (insight charts, D13).
- `feature/neighbourhoods` (D17, D18): PR to master not merged yet.

## Next

- **Listing agent** (LISTING_AGENT.md, P12): phase 0 done (D34), phase a merged (P12), a private chat for simple
   questions merged (D35). Phase b run, targets met (D36), and again on the current prompts (D46). Next: the user switches wish
   ranking on in the chat (`CHAT_RERANK=1`, docs/AZURE_DEPLOY.md Part 8; recommended in D46); weak spots to watch are
   two-part wishes ("big fenced backyard" 0.2) and rerank p95 near 11 s. Follow-ups from D46: keep the previous search in
   code on a one-home turn, and make the eval's "cheapest" check use the previous state.
   With D43 a ranked answer shows only the ranked homes on the map. Then: yes/no filters (pool, garage, fireplace) should
   fall back to the description when the field is empty (D43, "not fixed here").
0. Merge `feature/daily-pipeline-ci` (D26) and do its one-time setup (the `REFRESH_TOKEN` secret in GitHub and in the Container
   App, docs/AZURE_DEPLOY.md), then watch the first scheduled run. After that, `daily_scrape.yml` runs the whole pipeline and
   reloads the live site by itself.
2. Implement D7 (sold-only `listed_properties`): rebuild into `silver_v2`, expect `compare_silver.py` to show only the ~113
   unsold keys dropped, then switch.
3. Fix the longitude parser gap (25 rows, see known issues), via the same silver_v2 pattern.
4. Run `python -m redfin.run.daily` for a week and check the numbers; then decide whether the active path goes into the workflow
   (`daily_scrape.yml` has never run the census), then observations / listing state per
   [ACTIVE_LISTINGS.md](ACTIVE_LISTINGS.md) "First slice".
5. Gold tables (DuckDB), then the Q&A layer (P1).
6. Neighbourhoods on the map, what is left: judge the active minimum sample (5, D18) after a few weeks of daily runs, when each
   neighbourhood has more listings; decide P5 (store the id) once gold or the Q&A layer needs the assignment.

## Known issues

- **CI does not test the percentage prompts** (D50): its subsets hold no percentage. After changing `criteria_pct` or
  `criteria_sold_pct`, run the `percent` requests locally (`eval run --ids P1,...`, `--map sold --ids SP1,...`).
- **A percentage written without "%", "percent" or "pour cent"** ("a tenth under asking") is not recognised (D50).

- **A percentage and exact thresholds** (D50): "at least 10%" means 10.000% or more. A home that sold 9.994% under
  asking is left out although a card would round it to 10.0%.
- **Pool, garage and other filters in market questions are still ignored** (before D50 too): the sales statistics apply
  type, bedrooms, price, areas, period, over / under asking, price cut and the percentage only.

| Issue | Where | Notes |
|---|---|---|
| Sold "5+ beds" button matches exactly 5 bedrooms; the active map's matches 5 or more | `analytics/sale_filters.py` (sold) vs `beds_mask` in `app/main.py` (active) | 204 of 7,852 sold sales have 6+ bedrooms and are excluded by "5+". Kept as it was so circle mode did not change in the neighbourhood work; one-line fix if wanted |
| Neighbourhood boundaries are generalised by the publisher (about 15 m after our simplification) | `data/neighbourhoods/` | a home within roughly 15-50 m of a border can be placed in the neighbour. ONS neighbourhoods are statistical areas, not official limits |
| Active neighbourhood estimates are thin: 326 listings (2026-11-21) is about 3 per neighbourhood, and with a filter or two almost every area is below the minimum of 5 | `analytics/neighbourhoods.py` (`ACTIVE_MIN_SAMPLE`) | the listing count is exact and still coloured; medians and averages grey out. Improves as the active snapshot grows (D18) |
| The neighbourhood table follows the filter panel but not the chart picks (scatter brush, histogram bars) on the active page | `static/js/active.js` | by design: the table counts the listings for sale, the charts narrow what is on the map |
| The 25 sales with no longitude are on no map, so also in no neighbourhood | `transform/parsing.py` | `/neighbourhood-summary` reports them as `no_coordinates`; fixed by the longitude parser fix below |
| 25 silver rows have `longitude = NaN` (latitude is fine) | `transform/parsing.py` `extract_between(html, 'longitude":', "}")` misses a variant | rows can't be placed on the map. Re-checked 2026-11-21 |
| ~113 unsold listings in `listed_properties` show as sales | transform writes every parsed page | D7, not implemented |
| `transform.text` and the whole active path are not in `daily_scrape.yml` | workflow | run by hand for now |
| Re-sales of a known home are never fetched | `discover_sold` and `fetch_sold` dedup on `property_id` | fixed by the planned `fetch_plan()` (ACTIVE_LISTINGS.md §6) |
| Discovered URLs beyond the run's page limit are not kept by the Action | the runner rewrites `data/queue/property_urls.txt` but never commits it | queue updates only land when someone commits them locally. New sales are rediscovered and fetched first (D27); older queued URLs that Redfin's search no longer reaches wait below everything it finds |
| A run can pass while the newest sale on the map falls behind | `run/verify.py` checks silver against bronze, not how recent the sales are | seen 2026-11-26 (D27). The run summary does not print the newest sale date |
| `fetch_sold` / `fetch_active` stop after 8 failures in a row; `fetch_sold` still exits 0 then | `extract/fetch_sold.py` | `redfin.run.daily` can't see it from the exit code, so it reads `stopped_early` from the step's counts and prints a warning (exit code unchanged: `daily_scrape.yml` depends on it) |
| One failed page makes `fetch_active` exit 2 | `extract/fetch_active.py` | `redfin.run.daily` then reports that step as failed (exit 1) although the other pages were saved |
| A price change newer than the saved page is dated to the census day | `transform.active` | the first census that showed the new price (D57), so a day with no census dates it late (none between 2026-10-18 and 2026-11-21); the amount is against the last price in the page, so two changes since the page was fetched count as one |
| A partial census shrinks the active list | `transform.active` | rows exist only for MLS in that day's census; `redfin.run.daily` says so in the summary |
| Reconcile only knows sales that reached silver | `transform.active` | a home sold since the last `transform.sold` shows as active until the next run; matched on MLS only (`listed_properties` rows whose MLS is the page's first `TREB #` can differ from the sold MLS, ACTIVE_LISTINGS.md finding 7) |
| `/active-points` hides every non-`Active` status, including `Pending` | `app/main.py` | only `Active` and `Off Market` have been seen (the 4-home fixture); check the real census before relying on it |
| `redfin.run.daily` reloads `http://127.0.0.1:5000/refresh-data` unless told otherwise | `daily.py` | locally an app that isn't running is not an error. The scheduled run passes `--refresh-url https://quartierinsights.ca/refresh-data --require-refresh` and the token in `REFRESH_TOKEN` (D26); unreachable, refused (403) or `success: false` fails the run |
| The first scheduled run of the whole pipeline (D26) has not happened yet | `daily_scrape.yml` | it was written and tested offline (158 tests, endpoint cases through Flask's test client); the Azure and Redfin sides run for the first time on the first dispatch after merge. Volume rises from 300 sold pages to 200 sold + 200 active + the census |
| Sold pages fetched in 2026-02/03 carry no tax, covered-spaces or most association fields | bronze | 7,464 of 10,177 sold listings; `tax_annual` is 25% over all sold rows but 94% on pages from 2026-10 on (D32). Not a parser gap: nothing in those pages holds it. `run.verify` judges the sold table on its newest month |
| `transform.details --incremental` re-reads about 230 pages every run | `transform/details.py` | its skip rule is keyed on page name: out-of-scope sold pages (64) leave no row, and a property's location row keeps only its newest page, so the other page (30 sold, 135 active on 2026-11-28) looks new each day. A few seconds a run (the full rebuild of 12k pages takes 201 s); harmless, rows are the same |
| Lot dimensions with a "Square Meters" unit are left out | `transform/details.py` | some are metres, some look like feet (D32); the area is still used when Lot Size Area is given |
| No sold sales collected for 2026-03 to 2026-07, and 2026-08 is thin (187) | sold silver | the scraper did not run then; sales before 2025-06 are stray records. Market answers name the gap months (`search/stats.py`), and any "this year" figure leans on the other months |
| Search cards are ~850 tokens, not the ~500 planned | `search/cards.py` | the full cleaned description plus the facts lines; a rerank call reads ~35k tokens ($0.0038 on Haiku). Trimming would cut cost but could hide evidence: decide with the phase b eval |
| Sold chat: ranking quality is not measured | `search/eval` | only code checks ran. `python -m redfin.search.eval judge sold-3 --allow-api` (about $0.14), then `score sold-3`, gives precision@5 and nDCG@5 |
| Sold chat: the first question after a start or a reload waits about 15-20 s with no progress line | `app/chat.py`, `search/data.py` | the sold corpus is built on that request (0.5 CPU). Options: build it after `/refresh-data` in the background (holds the memory even when nobody asks), or a "loading" line |
| Web app memory has less room: about 525 MiB of 1 GiB with both chats loaded, 675 after 10 reloads in a row | `app/`, `Dockerfile` | each reload still grows the process a little (as before the sold chat). Watch the Container App's memory metric; 2 GiB is the fix if it climbs |
| Sold chat areas come from today's active listings | `search/data.area_names` | sale rows carry only coordinates. An area with no active listing is matched by the City neighbourhood's name only |
| Sold chat: the map shows at most the newest 3,000 matches | `search/engine.MAX_MAP` | the answer and a note on the map say so; the figures then cover only those |
| A few sales have implausible prices (6 under $50,000 on 2026-12-02, probably leases) | sold silver | "cheapest sold home" can pick one; the sold map shows them too |
| Rail-station distance is known for only 11% of sales | `property_location` | a "near a station" filter on sold homes drops the rest and says how many |
| Answers about one sold home use the answer prompt written for homes for sale | `search/answer.py` | evidence is the sale card, features and description (no attribute table). No sold question set; `CHAT_ANSWERS` is off |
| Active chat: result pins can sit under the open chat panel | `static/js/neighbourhoods.js` `visibleMapPadding` | it does not count the chat panel. Fixed for the sold map only (the active page was not to change) |
| Chat and login limits are counted in memory | `app/chat.py`, `app/accounts.py` | right for one worker and one replica (D24/D28); a restart resets the hourly and daily turn counters and the login-try counters (accounts, codes and their per-email send counts are in Tables, and sign-in survives a restart since D51; each user's chat spend is in `userspend` and the app's daily spend is re-read from `chatturns`, D52). The Anthropic Console spend limit is the hard cap |
| Yes/no filters drop listings whose field is empty, even when the description states it | `search/retrieve.py` | "houses with pools": about 84 of 914 empty pool fields describe a private pool (2026-11-28 snapshot, rough regex). The note says "don't mention a pool" when it means the field is empty (D43) |
| "Chat results" mode ends when the area is moved by hand | `static/js/chat.js` | the chat's filters stay in its strip; the next question searches all of Ottawa again. Neighbourhood mode switches to Circle while the chat owns the map |
| An area name can match a listing in a neighbouring City neighbourhood | `search/retrieve.py` | names match the City neighbourhood, Redfin's neighbourhood or the city; Redfin files some homes under a wider name (a "Barrhaven" home the City places in Rideaucrest - Davidson Heights, seen 2026-11-29) |
| Manual backups under `silver_backup/<timestamp>/` contain `listed_properties` files | Azure | harmless (the map only reads `silver/`), but nothing documents or cleans them |
| Map still reads the legacy columns `Days On Market` / `Sold Price Difference` | `app/main.py` | dropping them needs the app switched to the new names first |
| Heroku files were removed (D12) | | if the Flask app is still deployed on Heroku, that deploy is broken |

Fixed by the 2026-11-21 docs pass (kept here once, for the record): ACTIVE_LISTINGS.md said "design only" although census,
fetch_active and transform_active existed; the 403 runbook said "never more than 50 per day" while the Action uses
`MAX_SCRAPE_COUNT=300`, and it referred to variables of the deleted legacy scraper.
