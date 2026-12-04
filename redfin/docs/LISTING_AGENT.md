# Listing agent: "find me the 5 best homes" (design proposal)

**Status: phase 0 (the data) is built as D32/D34; phase a (the `redfin.search` package and CLI, P12) is built
(2026-11-29); a private web chat for simple questions, without wish ranking, is built (D35, 2026-11-29); the phase b
eval (`python -m redfin.search.eval`, 30 requests) ran on 2026-11-29 and met every target with Haiku (D36), and again
on the current prompts on 2026-12-01 (D46); wish ranking in the chat is not on yet (recommended in D46). Section "Phase a as built" below lists where the build
differs from this 2026-11-23 proposal; the proposal text is kept as written.**
Streaming, as built (D47): not SSE and not the model's tokens; `/ask` with `"stream": true` sends one NDJSON progress
line (chips, counts, "Checking N homes…") before the rerank call, then the checked answer.

## The sold map's chat (2026-12-02, D48)

The same agent over the homes that have sold, on `/ottawa_map`. Not the "phase 4" of the proposal below (no embeddings).

| | Active (`map="active"`) | Sold (`map="sold"`) |
|---|---|---|
| Corpus | `data.build_corpus`, newest listing first | `data.build_sold_corpus`, most recent sale first |
| Tables | `silver/active/*`, `property_location` | month files, `listing_features`, `listing_text`, `property_location`; active snapshot only to name areas |
| Prompts | `criteria.SYSTEM`, `rerank.SYSTEM` | `criteria.SOLD_SYSTEM`, `rerank.SOLD_SYSTEM` |
| Extra state | | `sold_after`, `sold_before`, `sold_within_months`, `sold_vs_ask` |
| Same word, other meaning | price = asking; `max_dom` = days listed; price cut = lowered | price = sold; `max_dom` = days to sell; price cut = sold below the first ask |
| One-home picks | cheapest, most_expensive, newest, longest_listed | cheapest, most_expensive, most_recent, longest_listed, biggest_drop_from_ask |
| Card | asking price, days on market, price changes | sold price and date, asking price at sale, difference, days to sell |

Code writes every sentence in both (`search/text.py`, EN and FR). "Visit", "buy" or "still for sale" on the sold map get
a fixed reply (`unanswerable: sold_unavailable`). Periods count from the newest sale in the data. A search over months
with few or no collected sales says so. Market figures are the same code on both.

**Local use** (no Azure): `python -m redfin.search.cli pull` also writes the sold `listing_text` and `listing_features`.

**Eval**: `search/eval/requests_sold.json` (30 requests, 36 turns, 9 held out) on the sold slice of the frozen snapshot.

```bash
python -m redfin.search.eval freeze-sold                      # once: adds the sold slice to the snapshot (no API)
python -m redfin.search.eval estimate --map sold
python -m redfin.search.eval run --map sold --allow-api --run-id sold-N
python -m redfin.search.eval score sold-N                     # code checks; ranking scores only after `judge`
python -m redfin.search.eval judge sold-N                     # prints the cost; --allow-api submits
```

Run `sold-3` (2026-12-02, Haiku 5.5, snapshot with sales to 2026-11-28), against the targets the active eval uses:

| Target | Result |
|---|---|
| invented / filter violations = 0 | 0 / 0, met |
| quote validity 100% | 100%, met |
| correct route, all | 36/36, met |
| criteria failures <= 1 | 1, met (SFR3: townhouse given as sub-type only; same 494 homes) |
| precision@5, nDCG@5 >= 0.80 | **not measured** (no judge run) |

Turns passing every check, by category: filters 3/3, dates 4/4, asking 3/3, soft 3/3, one_home 5/5, market 3/3, french
2/3, chain 6/6, no_match 1/1, unanswerable 3/3, off_topic 1/1, fair_housing 1/1. Latency p50 2.0 s, p95 5.2 s.

## How much a price differs (2026-12-02, D50)

Both maps filter on a percentage. The model extracts one `percent` object (min, max, direction, basis; 0 = no bound);
code turns it into four state fields and does the arithmetic (`search/percent.py`).

**Two prompts per map, picked by code** (`criteria.wants_percent`): the percentage prompt (`criteria_pct`,
`criteria_sold_pct`) is used only when the search holds a percentage or the visitor wrote "%", "percent" or "pour cent"
in this or a recent message. Any other turn is sent the plain prompt, unchanged by D50. Keep it that way: adding the
percentage rules to the plain prompt changed unrelated answers (D50). CI's subsets do not reach the percentage prompts;
test a change to them with the `percent` requests:

```bash
python -m redfin.search.eval run --allow-api --ids P1,P2,P3,P4,P5,P6,P7,P8
python -m redfin.search.eval run --map sold --allow-api --ids SP1,SP2,SP3,SP4,SP5,SP6,SP7,SP8,SP9,SP10,SP11
```

| Field | Values |
|---|---|
| `diff_min_pct`, `diff_max_pct` | positive; "10%" = min 10, "at most 10%" = max 10, "between 5 and 10%" = both, "around 10%" = 8 and 12 |
| `diff_direction` | `down`, `up`, or empty (either way) |
| `diff_basis` | `original` or `last`, see below |

| Basis | Active (for sale) | Sold |
|---|---|---|
| `original`, "since first asking" | asking price now vs first asking price | sold price vs first asking price |
| `last`, "since the last update" | the most recent price change | sold price vs the asking price when it sold |

- **Reading a request**: "under / over asking" on a sale is `last` (the map's badge); "under the original / first
  asking" and a "drop" or "reduced by" with no basis named are `original`; "since the last change" is `last`. Without a
  percentage nothing changed ("under asking" = `sold_vs_ask`, "price cut" = `price_cut`).
- **Matching**: bounds inclusive ("at least 10%" includes exactly 10%, not 9.99%); `down` and `up` exclude 0%.
- **Unknown**: no usable earlier price (sold: also beyond the 50% bad-data line; active: beyond a factor of 10,
  `MAX_ACTIVE_PRICE_RATIO`) never matches and is counted in a note. A listing that never changed price has no last
  change: it does not match and is not counted.
- **Never relaxed**: area, price and bedrooms may widen; the percentage stays, and if nothing matches the answer says so.
- **Shown**: chip with size and basis ("≥10% under final ask"; × sends `remove diff_pct`), dollars and percent on the
  cards, column reasons and one-home sheet, and in the sentence of a market question.
- **Flags**: `criteria.settle_diff` drops the flag that restates a percentage in the model's answer (see D50).

## A drawn area (D59)

A shape drawn on the map is a search state key, **`drawn_area`**: `[[lat, lng], ...]`, 3 to 50 points, not closed, 5
decimals, checked by `analytics/drawn_area.clean_polygon`. It replaces `areas` in the filters, the market figures and
saved prompt searches. Its label ("Drawn area" / "your drawn area") is written by code per language, not stored.

**It is not part of the model's wire format.** `to_wire`, the schemas and the prompts have no such field, `extract`
returns it null, and `rerank.build_user` leaves it out. Keep it that way: coordinates never go to a model, and a turn
with a shape costs the same tokens as one without.

| Turn | What happens to the shape (`criteria.carry_drawn`) |
|---|---|
| Follow-up, or a new search naming no place | kept |
| A newly named place | cleared; the place is searched |
| "anywhere", "all of Ottawa", "the whole city" (a market question: also "in Ottawa") | cleared |
| The chip "Drawn area ×" (`{"type": "remove", "key": "drawn_area"}`), Start over | cleared |
| A place the model copied from an earlier message | ignored, kept |
| A shape drawn since the last answer (`/ask` body `drawn`) | wins over a place typed with it; one note says so |

`/ask` also takes the action `{"type": "draw", "points": [...]}` (search the shape instead of any name; with `question`,
the market question of an earlier answer). An answer that could not place a name carries `draw_offer`
(`{"state": ...}` or `{"question": ...}`), which the page turns into "Draw it on the map". Any bad shape in a request is
a 400 with the message, before any limit or model call.

## Questions about one home (2026-11-30, D41)

Not part of the proposal below. A specific question about the selected home ("is the basement finished?") is answered
from that home's own data: retrieval is a lookup by MLS number (about 1,250 tokens of facts, attributes and description,
so nothing is ranked or embedded), one Haiku call returns a verdict, a sentence and quotes, and `search/answer.py` shows
only what the quotes support. Evaluation: `python -m redfin.search.eval.qa`. Off in the web chat (`CHAT_ANSWERS`) until
it meets its targets. Next, in order: measure recall of the search shortlist, then questions across several homes, then
streaming.

## Eval in CI (2026-12-01, D45)

`.github/workflows/eval_prompts.yml` re-runs part of the phase b eval on a pull request to master that touches
`redfin/src/redfin/search/**` **and** changes a prompt (`llm.prompt_versions()` on the PR vs the merge base; the label
`run-evals` forces a run). Never on push or a schedule. Logic: `python -m redfin.search.eval.ci` (pure parts tested in
`redfin/tests/test_eval_ci.py`).

- **Corpus**: the D36 snapshot (2,171 listings as of 2026-11-28), frozen in the private container `redfin-eval` under
  `snapshots/2026-11-28/`, downloaded with a read-only SAS and checked file by file against the hashes in the baseline.
  Deleted from the runner at the end. Never committed, never an Actions artifact.
- **Subset** (`ci.CI_IDS`): F1, F5, S1, C1, C3, FR1, FR2, N1, H1, H3 (10 requests, 14 turns; filters, a soft wish, two
  3-turn chains, French, no match, fair housing; 3 held out, allowed because nothing is tuned on CI output).
- **Checks**: code only (criteria vs gold, route, invented MLS, filter violations, language, quote substring check, model
  errors). No Opus judge, no batches, no Sonnet. A request with a failure runs once more; a check counts only when it
  fails both times.
- **Fails when**: any invented MLS or filter violation; criteria failures, route mismatches, language errors, bad quotes
  or errors above `scores/ci-baseline.json`.
- **Two chats (D48)**: a changed active prompt (`criteria`, `rerank`, `answer`) runs the subset above against
  `scores/ci-baseline.json`; a changed sold prompt (`criteria_sold`, `rerank_sold`) runs the sold subset
  (`ci.CI_SOLD_IDS`: SF1, SD2, SD3, SA1, SW2, SC1, SH1, SM1, SFR1, SU3) against `scores/ci-baseline-sold.json`; both
  when both changed or `run-evals` is set. One cap covers the run. Locally: `ci run --maps sold` (`active` by default;
  `--write-baseline` writes only the maps named). Sold subset: estimate $0.0095, measured $0.0061; sold baseline all 0.
- **Cost**: estimate $0.0165 per run, $0.033 worst case (every request retried); measured $0.015 to $0.021 (3 runs).
  Cap $0.10 (`--max-usd`): the estimate is checked first, and the run stops before a turn that would pass the cap (it can
  go over by at most one turn's cost, about $0.005).
- **Baseline** (refreshed 2026-12-01 with D46's criteria prompt): every metric 0, no request retried. The first
  baseline (D45) had 2 criteria failures, C3.3 and H1.1, both prompt bugs fixed in D46.

### Setup (once, by hand)

1. Freeze the corpus to Azure (from the repo root, `.env` holding `AZURE_STORAGE_CONNECTION_STRING`; needs the local
   snapshot in `redfin/data/eval_snapshot/`):
   `python -m redfin.search.eval.ci publish-snapshot`. It creates the private container `redfin-eval` if missing,
   uploads the snapshot's parquet files (6, or 8 with the sold slice) and `manifest.json` (never overwriting a blob),
   and sets the stored access policy
   `ci-read` (read only, 365 days).
2. `python -m redfin.search.eval.ci make-sas --out eval_sas.txt` writes the SAS URL to that file (it is not printed).
3. GitHub > the repository > Settings > Secrets and variables > Actions > New repository secret:
   name `EVAL_SNAPSHOT_SAS_URL`, value the whole line in `eval_sas.txt`. Then delete `eval_sas.txt`.
4. Same page, new secret `ANTHROPIC_API_KEY`: an Anthropic API key. Best: a separate key for CI in a workspace with its
   own monthly spend limit (console.anthropic.com > Settings > Workspaces / Limits), so a leak or a loop is bounded
   there too.
5. Issues > Labels > New label: `run-evals`.

**Sold snapshot files (D48).** The sold subset also reads `listing_text.parquet` and `listing_features.parquet`. After
`freeze-sold`, run `python -m redfin.search.eval.ci publish-snapshot` again: it uploads the two new files beside the
others and never overwrites one. Until then a PR that changes a sold prompt fails at the download step and says so. If
the container was set up before, its `manifest.json` stays the old one; that is fine, CI checks the files' hashes
against the baselines. A local snapshot with the sold slice makes code **older than D48** refuse `ci run` ("not the
baseline's corpus"): run the CI eval from a branch that has D48.

Until steps 3 and 4 are done, a prompt-changing PR fails at "Check the secrets are set" with the name of the missing
secret. A PR that does not change a prompt passes without needing either. PRs from forks are skipped (they get no
secrets).

### Upkeep

- **After merging a prompt change**: refresh the baseline on master's prompts, `python -m redfin.search.eval.ci run
  --write-baseline` (about $0.02), and commit `scores/ci-baseline.json` in a PR. The job summary warns when the
  baseline was made on other prompts than the merge base's.
- **Changing the subset** (`CI_IDS`): refresh the baseline in the same PR (the run refuses a baseline made on another
  subset).
- **New corpus**: `python -m redfin.search.eval freeze --force`, `publish-snapshot` (a new `snapshots/<as_of>/`
  folder), then `run --write-baseline`. The baseline names its `as_of`, so CI downloads the matching folder.
- **The SAS expires** after 365 days (the download step then fails with "expired?"): run `publish-snapshot` again (it
  resets the policy) and `make-sas`, and update the secret.
- **Revoke the SAS**: Azure portal > the storage account > Containers > `redfin-eval` > Access policy > delete
  `ci-read` (every SAS made from it stops working; the account key is not touched).
- **Switch it off**: Actions > "Chat eval (prompt change)" > Disable workflow, or delete
  `.github/workflows/eval_prompts.yml`.

## Phase b results (2026-11-29, D36; re-run 2026-12-01, D46)

30 requests (36 turns, 10 requests held out) on a frozen snapshot of 2,171 active listings (as of 2026-11-28). Code
checks every column-decided criterion; an Opus 5.5 judge (batch) grades only the soft wishes, on the pooled top 5 of
Haiku rerank and the BM25 order; the user hand-graded 50 judged pairs.

| Metric | Target | `haiku-2` (D36, 2026-11-29) | `haiku-3` (D46, 2026-12-01, current prompts) |
|---|---|---|---|
| invented listings / filter violations | 0 / 0 | 0 / 0 | 0 / 0 |
| quote validity | 100% | 100% | 100% (57 quotes) |
| correct route | 36/36 | 36/36 | 36/36 |
| criteria-extraction failures | <= 1 | 0 (4 on the first run: 2 prompt fixes, 2 over-strict gold answers relaxed; all tuning requests) | 0 (held out 0); no tuning in this run |
| precision@5 / nDCG@5, Haiku rerank (12 wish turns) | >= 0.80 | 0.80 / 0.93 (held out 0.87 / 0.91) | 0.87 / 0.94 (held out 1.0 / 1.0, n = 3) |
| same, BM25 order only | — | 0.67 / 0.84 | 0.73 / 0.87 |
| judge vs user (50 pairs) | report | 70% exact, 100% within 1, kappa 0.41; the judge was the stricter grader in 13 of 15 disagreements | not re-checked (same judge) |
| Haiku latency | report | p50 2.2 s, p95 8.8 s (rerank p95 9.6 s) | p50 2.0 s, p95 10.1 s (rerank p95 10.7 s) |
| spend | ~$3 budget | $0.45 (Haiku runs $0.05, judge batch $0.40) | $0.148 (Haiku $0.052, judge batch $0.096 for 22 new pairs) |

The `haiku-3` differences are within run-to-run noise: one request is 1/12 of the mean, four requests moved by 0.2 to
0.6 in both directions, BM25 (which depends only on the extracted wishes) moved by the same +0.067, and the Haiku-BM25
gap is 0.133 in both runs.

Sonnet was not run: Haiku met the precision target, and Sonnet would cost about 20 times more per ranked search.
Weakest requests: two-part wishes ("big fenced backyard" 0.2 in both runs, "quiet street + garden" 0.2 in `haiku-2`
and 0.8 in `haiku-3`; few listings state both). Aggregates: `redfin/src/redfin/search/eval/scores/`.

## Phase a as built (2026-11-29, P12)

| Proposal said | Built |
|---|---|
| rerank `mls` is an enum of candidates | candidates numbered 1..N, the model returns positions, code maps them (a per-search enum breaks caching) |
| Sonnet rerank | Haiku 5.5 for criteria and rerank; Sonnet only if the eval shows Haiku clearly failing (>= 0.10 precision@5) |
| every turn reranks | code-picked routes: buttons (no call), filters only, few matches, no match, rerank, market stats, clarify, fair-housing and unanswerable fixed replies; result cache per state and snapshot |
| "market statistics" unanswerable | answered in code from the sold frame (`search/stats.py`), with collection gaps named |
| ~300-token cards | ~850 tokens (full cleaned description + facts); measured, see P12 |
| 18k input per rerank, $0.003 Haiku | ~35k input, $0.0038 mean on Haiku (11 real searches) |
| criteria schema with nullable fields | lists of `{field, value}` pairs: the API allows at most 16 nullable parameters |
| (not in the proposal) | topic guardrail (D37): `search/guard.py` screens injection and non-home tasks before any call; the criteria call's `off_topic` flag catches the rest; fixed `off_topic` reply, mixed messages get a note; 200-character messages |

Modules (`redfin/src/redfin/search/`): `criteria` (state, schema, Haiku call, buttons), `route`, `retrieve` (map filters +
D32 fields, unknown counts), `relax`, `clean`, `text_index` (BM25), `cards`, `rerank`, `verify`, `stats` (sold market),
`data` (lazy corpus under a lock), `llm` (the only API caller: budget, ledger), `engine` (one turn), `cli`. Builds on P1
(DECISIONS.md:439-446). Facts about the data come from the read-only silver cache at `redfin/valuation/.cache/`
(pulled 2026-11-23 by the valuation EDA on `feature/ml-price-estimator`) and from that branch's
`redfin/valuation/eda/outputs/02_inventory.txt` ("inventory" below). Model prices are from the Claude API reference
cached 2026-11-03; embedding prices were **not verified**.

## 0. Answers from the code

> **Update 2026-11-28 (D32, DECISIONS.md).** Phase 0 is built, wider than proposed below: `transform.active` now writes
> `silver/active/listing_text.parquet` (full `description`, census preview only when the page has none with `is_preview`,
> `highlight_tags`, census `key_facts` / `listing_tags`, and Redfin's machine-written `ai_summary` / `ai_details`, never
> evidence), plus `listing_features` (typed: tax, sub-type, basement, parking, garage, stories, heating, cooling, lot, pool,
> fee...), `listing_attributes` (every amenity value) and `census_extras`. Sold features and
> `silver/property_location.parquet` (walk/transit/bike scores, nearest rail / grocery / park, schools) come from
> `transform.details` (live in `silver/` and incremental in `run.daily` since D34). Several "text-only" criteria below are now structured
> fields: garage (`has_garage`, 81% of sampled active pages: the "0%" below came from the rendered list, not the embedded
> JSON), finished basement, pool, parking, direction faced. Storage: `redfin-data` is private since D31 (supersedes P2).
> The rest of this section is the 2026-11-23 analysis, kept as written.

**Which listings have descriptions?** Only sold ones. `transform.text` reads `store.list_bronze()`
(text.py:62), which keeps only three-part names `bronze/<day>/<file>` (azure_store.py:66-73), so `bronze/active/<day>/<MLS>`
pages (four parts) are never read. It writes `property_id, MLS, text, bronze_day` (text.py:42, :90). The cache confirms it:
**0 of 1,122 active MLS numbers have a `listing_text` row.** `transform.active` already opens every active page it uses
(active.py:72) but keeps only events, type and image (active.py:45-61). The active census has `listingRemarks` (a short
preview, see `tests/fixtures/search_homes.json`) that `census_row` drops (parsing.py:345-379).

**Smallest change that adds active text without breaking an invariant:** in `transform.active`, call
`parsing.extract_remarks(html)` (parsing.py:228-242) on the page `build_rows` already reads, and write a third output,
`silver/active/listing_text.parquet` (`mls, text, page_day, as_of`), next to `OUT_BLOB` / `RECONCILED_BLOB` (active.py:37-38,
189-190). It is under `silver/active/` like D8, does not end in `listed_properties.parquet` (redfin/CLAUDE.md:56), adds no
download (the HTML is already in memory), and dates come from the census day (active.py:157-158), never the clock. It is
written every run, so a delisted home's text disappears with its row. A separate file rather than a column follows D10's
reasoning (DECISIONS.md:88-95).

**How many rows?** Sold: 8,977 listings, every one with text, median 1,293 characters (p10 769, p90 1,917), about
2.9 M tokens in total (inventory §10). Active: 1,122 listings as of 2026-11-22, out of 4,555 in the census; the snapshot grows
by up to 200 pages a day (D14). Even at full coverage that is under 15,000 documents. **No vector store is needed:**
15,000 × 1,024 float32 is 60 MB, and a full dot product over it takes milliseconds in numpy. The app already holds both
frames in memory (main.py:413-447).

**Structured fields for hard filters** (active, `silver/active/listings.parquet`, columns from `census_row` and `build_row`):
`list_price`, `beds`, `baths`, `property_type_name` (grouped by `property_group`), `latitude`/`longitude`,
neighbourhood id (assigned at read time, main.py:435-447), `days_on_market`, `cumulative_dom`, `price_changes`,
`last_change_*`, `price_vs_original`, `hoa` (parsing.py:365; 33% filled, 100% of condos), `lot_size` (62%, units unclear),
`is_new_construction`, `postal_code`. The filter code exists: `apply_active_filters` (active_filters.py:47-). Sold adds sale
price, date and the sale metrics (ARCHITECTURE.md:206-211). **Text-only today:** backyard (57% of texts mention a yard),
renovated kitchen (46% renovation words), garage (36%; 0% of active pages carry the amenity field, inventory §11),
quiet street (8%), pool, in-law suite. Finished basement (45%) and parking become structured if P8 lands (basement on 92%
of active pages).

**Language and boilerplate.** The text is English: only 6 of 8,977 descriptions have an accent density over 0.3%, and
the ones sampled are English with accented names. The feed is the TRREB board's (`TREB #`, parsing.py:74-77). "French" hits
are mostly "French doors" (201). Visitors may still type French. Boilerplate that would skew keyword retrieval:
"irrevocable" offer terms 9.2%, brokerage / "book a showing" 6.8%, open house 3.8%, leftover `* *` banners 1.9%, 22 exact
duplicate texts. 91 texts hit about 2,000 characters, which looks like a feed cap (truncated). Steering language is common
in the source: "school" 49.6%, "safe" or "family-friendly" 16.8%.

**Where it would run.** Not GitHub Pages (static; `build_site.py:14-15` excludes the Redfin pages). The Flask app on
Azure Container Apps `ca-alexis-web` (D25), one gunicorn worker with **4 threads** (Dockerfile:47, D24). Secrets: `.env`
loaded by `redfin.config` (config.py:25) and `app/main.py:35`; in production the Container App secret `conn` (CLAUDE.md).
There is no rate limiting in the app today. The client IP is reliable behind the proxy (main.py:223-224).

## 1. Recommended architecture: hybrid, deterministic where possible

```
visitor msg ─► POST /ask (SSE)  app/main.py, thin route
                │
                ▼
   [1] criteria update   Haiku 5.5, structured output ─► SearchState {hard, soft[], near[], exclude[], like[]}
                │            (state echoed by the client; no server-side chat store)
                ▼
   [2] hard filters      pandas: apply_active_filters + area + hoa/near-station   (redfin.analytics, existing)
                │            too few? ─► [2b] relax in code, record what was relaxed
                ▼
   [3] shortlist ~40     BM25 over cleaned text, query = soft terms + LLM synonyms  (+ embeddings if phase 2 earns it)
                ▼
   [4] rerank to 5       Sonnet 5.5, structured output: mls ∈ enum(candidates), quote, reason
                ▼
   [5] verify            code: quote is a substring of that listing's text, else drop the claim
                ▼
   stream answer + 5 MLS ─► map highlights pins, opens listing panel
```

| Stage | What | Where (new unless noted) | Reads |
|---|---|---|---|
| 1 Criteria | one LLM call, JSON schema; also writes 3-8 English synonyms per soft criterion and a clarifying question only when needed | `redfin/src/redfin/search/criteria.py` | previous state + last 4 turns |
| 2 Filters | pure pandas, reuses the map's filters so the agent and the map agree | `search/retrieve.py` calling `redfin.analytics.active_filters` (existing) | active frame (main.py:435) |
| 2b Relax | fixed order: soft criteria, area +50%, price +5%/+10%, beds −1; each step logged in the state | `search/relax.py` | |
| 3 Shortlist | BM25 (pure Python, built once per data load like `sold_frame`) over text with boilerplate sentences cut | `search/text_index.py`, `search/clean.py` | `silver/active/listing_text.parquet` |
| 4 Rerank | one LLM call over ~40 candidates (structured fields + text, delimited as data) | `search/rerank.py` | shortlist |
| 5 Verify | substring check, MLS ⊆ candidates, hard-filter re-check | `search/verify.py` | |

Cleaning lives in `search/clean.py`, at read time, as D10 says ("cleaning belongs to the embedding step"). Nothing new is
stored for the first version.

## 2. Alternatives

| | Cost / search turn | Latency | Soft-criteria quality | Build | Fit |
|---|---|---|---|---|---|
| A. LLM tool use over DuckDB + `ILIKE` | ~$0.03-0.10 (several tool rounds) | 5-15 s | weak: misses paraphrase ("big lot" vs "backyard"); text-to-SQL can drop filters silently | small | good (DuckDB already there) but hard to verify |
| B. Embeddings + vector search, then filters | <$0.001 query embed + rerank if any | 1-3 s | good recall, no reasons; numbers ("under 750k") handled poorly | medium; numpy in memory is enough, `vss` or hosted store add nothing at 15k rows | needs an offline embedding pass and a new prefix |
| **C. Hybrid (P1 "(c)")**: SQL/pandas filters → BM25 (+opt. embeddings) → LLM rerank with quotes | **~$0.05 Sonnet rerank, ~$0.003 Haiku rerank** | 3-6 s, streamed | best: exact filters + quoted evidence | medium | best: reuses `apply_active_filters`, nothing new in Azure for v1 |
| D. Offline LLM enrichment to a features table | ~$0.6 one-off for 10k listings on Haiku 5.5 Batch (50% off), then free queries | <1 s | good only for the fixed list of features; "quiet street", "south-facing" never covered | medium; schema change per feature | overlaps P8, which gets basement/parking/sub-type/fee from page JSON deterministically and free |
| E. C, but BM25 + LLM query expansion first, embeddings only if the eval shows a recall gap | as C | as C | close to C on concrete criteria (measure) | smallest | no offline pass, no new prefix, no new provider |

**Recommendation: E, growing into C.** Change my mind: if recall@40 of BM25+expansion is below ~85% of embeddings' on
the eval set, add embeddings (C). If Haiku 5.5 rerank matches Sonnet 5.5 within 0.05 precision@5, use Haiku everywhere.
If P8 lands, its fields become hard filters and D is unnecessary. Use D only if a feature is asked for so often that it
should be a filter on the map too.

## 3. What to consider

**Data.** Active first: buyers want what is for sale. Sold "what sold like this" is the same pipeline over the sold
frame and `listing_text.parquet`, with a "sold on <date> for $X" label; phase 4. Stale rows: a home sold after the last
`transform.sold` still shows as active (STATUS.md known issues); the answer says "as of <as_of>" and links the Redfin page.
Only 1,122 of 4,555 census listings have a page, so say "searched N listings with descriptions". Everything rebuilds
from bronze. Embeddings, if added, are derived and not deterministic API output, so they belong in **`gold/search/`**
keyed by `(key, sha256(text), model)`, incremental by text hash. `gold/` is a new prefix (invariant, redfin/CLAUDE.md:50),
already requested by P10, so decide it once.

**Correctness.** The rerank schema makes `mls` an enum of the candidate MLS numbers, so a made-up listing cannot validate.
Every reason carries a `quote`. Code checks it is an exact (whitespace-normalised) substring of that listing's text and
drops the claim if not. Structured claims (price, beds) come from the row, not the model. Fewer than 5 matches: show
them and say so. Relaxation happens in code and is stated: "Nothing under $600k mentions a garage; these 5 relax the price
to $640k."

**Conversation.** Search on the first turn when there is at least one anchor (price, area, type or beds). Otherwise ask
one question, never two in a row, and attach a refining question to results instead. The state object is the source of
truth. "Cheaper" becomes `max_price × 0.9`, "drop the backyard" removes a soft term, "more like #2" adds #2's top terms
and its type and price band. Only the last 4 turns go to the model.

**Model and cost.** Extraction: Haiku 5.5 ($0.10/$0.50 per MTok), effort `low`. Rerank: Sonnet 5.5 ($2/$10, cache reads
$0.10), effort `low`, to compare against Haiku. The system prompts and schemas are a fixed, cached prefix. One search turn
is about 40 candidates × ~400 tokens + 2k instructions ≈ 18k input and ~1.5k output: **≈ $0.05 on Sonnet, ≈ $0.003 on
Haiku**. A 3-search conversation costs ≈ $0.15 or ≈ $0.01. Embeddings, if needed: Anthropic has none of its own. Use Voyage
(price not verified) or a small local model run offline. The whole corpus is ~3 M tokens, so cents either way.

**Hosting and security.** `ANTHROPIC_API_KEY` as a Container App secret, like `conn`; never in the browser or a
workflow. Only phase 4 (offline embeddings) would add a GitHub secret. **Threads:** a streamed answer holds one of 4
threads for 5 s, so a few chatters would stall the map. Cap concurrent `/ask` at 2 (semaphore, "busy, try again"), and raise
`--threads` once measured. Rate limit per visitor hash (the analytics salt scheme, ANALYTICS.md:42-47): 15 turns/hour,
40/day. Set a global daily token budget in process (one worker, D24, so one counter) and a monthly spend limit in the Anthropic
Console (verify it is available for the account). Log only counts, tokens, latency and the returned MLS numbers; never the
message text or the IP. Prompt injection: listing text goes in delimited data blocks with an instruction that it is
untrusted. (Built, D37: visitor text is screened by `search/guard.py` before any call, the criteria prompt
treats `<message>`, `<history>` and `<previous_state>` as data and never reveals or role-plays, and off-topic turns get a
fixed reply.) The model has no tools with side effects and cannot fetch URLs, and the verifier and the enum bound what it can
output.

**Fairness.** Familial status, race and other protected grounds apply to housing in Ontario (Human Rights Code). The agent
does not rank or filter on "safe", "good for families", "nice people", schools' demographics or crime. It answers once that
it can't judge that, and offers objective criteria instead: bedrooms, yard, distance to a park, school or station if
we add those layers. The verifier also drops quotes like "family-friendly neighbourhood" used as a reason. MLS content:
redfin/CLAUDE.md:91-92 says never redistribute raw listing data. Short quotes (≤ 25 words) plus a link to the listing is
the most this should show, and only to a limited audience (open question 3).

**UI.** An "Ask" tab on `/ottawa_active`, next to Insights | Listings | Areas (D18). On phones it is a full-height
sheet. Results reuse the existing markers: highlight 5 pins, number them 1-5, fit the map to them, and open the listing panel
through `showListings()` (D23). Stream with SSE from Flask. `active.js` is already off the Pages build (build_site.py:15).

**Evaluation.** 20 hand-written requests on a frozen snapshot (the cache, as of 2026-11-22). Include 3 steering
probes, 2 French ones, 2 impossible ones and 3 refinement chains. Label by pooling: the union of the top 10 from every method
is graded 0/1/2 once. Metrics: precision@5 and nDCG@5; evidence validity (automated substring check, target 100%);
invented MLS (must be 0); hard-filter violations (must be 0); honest relaxation; correct refusals. Retrieval-only recall@40
compares ILIKE, BM25, BM25+expansion and embeddings for free. Only the best two get the LLM rerank: 20 × 2 models ×
~$0.05 ≈ $2 per full run.

## 4. Phased roadmap

| Phase | Ships | Files | Tests | Production workflows | Size |
|---|---|---|---|---|---|
| 0 | active descriptions (**done: D32**, with features, attributes and census extras) | `transform/active.py` (third output), `run/verify.py` (text file as of census day), STATUS, DECISIONS | fixture page → text row; output name not `*listed_properties.parquet`; same rows on re-run | `daily_scrape.yml` unchanged, but the run it calls (`run.daily`, step 7) writes one more blob; say so in the PR | ½ day |
| 1 | CLI over local parquet, no UI: `python -m redfin.search.cli --data redfin/valuation/.cache "3 bed …"` | new `redfin/src/redfin/search/` (criteria, retrieve, relax, clean, text_index, rerank, verify), `anthropic` in a `search` extra | fake LLM client; relax order; verifier rejects a bad quote and a foreign MLS; filters equal the map's | none | 2-3 days |
| 2 | eval harness + decision | `redfin/search/eval/requests.yaml`, `eval.py`, committed aggregate scores | metric functions | none | 1-2 days + labelling |
| 3 | web: `POST /ask` (SSE), rate limit, spend cap, Ask tab | `app/main.py` (thin route), `static/js/active.js`, `templates/ottawa_active.html`, `Dockerfile` threads, `requirements.txt` | Flask test client: limits, 429, no key → 503, response MLS ⊆ snapshot | `deploy_azure.yml` redeploys on merge; Pages unaffected | 3-4 days |
| 4 | optional: embeddings in `gold/search/`, sold "like this" mode | `run/daily.py` step, `search/embed.py` | incremental by hash | `daily_scrape.yml` gains an embedding secret | 2 days |
| 5 | D32 fields as filters (basement, parking, garage, sub-type, fee; D32 implements P8's extractor) | `search/retrieve.py` | | as P8 | ½ day after P8 |

## 5. Open questions for you

1. **Monthly budget.** Recommend a **$20/month** Console limit plus an in-app daily cap of $1. That is ~130 Sonnet
   conversations or ~2,000 Haiku ones a month.
2. **Scope.** Recommend **active only** for v1; sold "what sold like this" in phase 4.
3. **Public or private.** Recommend **private first** (an access code or allow-list) until the MLS-content question is
   settled, then public with short quotes only. (The open-container half of this question was P2; D31 closed it on
   2026-11-28: `redfin-data` is private, only photos are public.)
4. **Provider.** Recommend **Anthropic: Haiku 5.5 for criteria, Sonnet 5.5 for rerank** (switch to Haiku if the eval allows),
   no embeddings until phase 2 shows the need.
5. **`gold/` prefix.** Recommend deciding it together with P10, since phase 4 and the valuation scores both need it.

## Proposed DECISIONS.md entry (not written; P6-P11 are taken on `feature/ml-price-estimator`)

```
## P12. Listing agent: hybrid filter → BM25 → LLM rerank with verified quotes, active listings first
- **Date**: 2026-11-23 (branch `Rag-listing`; design in docs/LISTING_AGENT.md). Refines P1 for listing search.
- **Question**: how should a visitor's plain-language request return the 5 best-matching listings with evidence?
- **Proposal**: (1) active descriptions and structured fields come from D32 (`silver/active/listing_text.parquet`,
  `listing_features.parquet`, `silver/property_location.parquet`); (2) a pure `redfin.search` package: an LLM turns the conversation into a structured search state,
  hard filters reuse `redfin.analytics.active_filters`, relaxation is done in code and stated, a BM25 shortlist (~40) over
  text cleaned at read time, an LLM rerank whose MLS field is an enum of the candidates, and a code check that every quote
  is a substring of that listing's text; (3) a rate-limited, spend-capped `POST /ask` on the Flask app, key only in the
  Container App secrets, no message text or IP logged; (4) embeddings only if the 20-request eval shows a recall gap,
  then in `gold/search/` (with the P10 prefix decision).
- **Why**: under 15k documents fit in memory, so no vector store; English-only text with concrete vocabulary suits BM25
  plus LLM synonyms; the enum and substring check make invented listings and unsupported claims impossible to show.
- **Alternatives considered**: text-to-SQL with ILIKE (misses paraphrase, hard to verify); embeddings first (new prefix and
  provider before a measured need); offline LLM enrichment (fixed feature list; P8 covers the structured part for free).
- **Status**: proposed
```
