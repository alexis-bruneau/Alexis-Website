# Redfin pipeline architecture

Module names are relative to the `redfin` package (`redfin/src/redfin/`). Commands: [../CLAUDE.md](../CLAUDE.md). Current state: [STATUS.md](STATUS.md).

## Data flow

```mermaid
flowchart LR
    RF[redfin.ca] -->|extract.discover_sold| Q[data/queue/property_urls.txt<br/>pending URLs]
    Q --> EX[extract.fetch_sold<br/>EXTRACT]
    RF -->|listing pages| EX
    EX -->|raw HTML, write-once| BR[(bronze/<br/>day/MLS.html.gz)]
    BR --> TR[transform.sold<br/>TRANSFORM<br/>transform.parsing - pure, no network]
    TR --> SL[(silver/<br/>listed_properties.parquet)]
    TR --> SH[(silver/<br/>sale_history.parquet)]
    TR -->|photo URL from page| IM[(images/)]
    BR --> TX[transform.text] --> LT[(silver/<br/>listing_text.parquet)]
    BR --> DT[transform.details] --> LF[(silver/<br/>listing_features + property_location)]
    SL --> APP[Flask app / DuckDB]
    SH -.->|next: gold models| GD[(gold/<br/>insights)]
    SL -.-> GD
    IM --> APP
    APP --> MAP[Ottawa map]
```

Bronze is the source of truth. Silver and gold can always be rebuilt from it without contacting redfin.ca.

## Tables and keys

```mermaid
erDiagram
    PROPERTY ||--o{ LISTING : "has (property_id)"
    PROPERTY ||--o{ SALE_HISTORY_EVENT : "has (property_id)"
    LISTING  ||--o{ SALE_HISTORY_EVENT : "own events (property_id + mls)"
    LISTING  ||--o| PHOTO : "images/key_1.jpg"

    LISTING {
        string property_id PK "from the URL: /home/149231176"
        string MLS PK "real MLS number, NULL if the page has none"
        string url
        float  sold_price
        string sold_date
        string address
        string property_type "raw Redfin value"
        float  latitude
        float  longitude
        int    sold_vs_last_list
        int    sold_vs_original_list
        int    days_on_market
        int    cumulative_dom
        string photo_blob
    }
    SALE_HISTORY_EVENT {
        string property_id FK
        int    event_seq
        date   event_date
        string event_type "Listed, Price Changed, Pending, Sold (MLS), Delisted, Relisted"
        int    price
        string source "TREB or CREA"
        string source_id "raw id from Redfin"
        string mls "FK to LISTING.MLS, NULL for CREA events"
        string status
    }
    PHOTO {
        string key "MLS, or P+property_id when no MLS"
    }
```

* A **property** is a physical home (`property_id`). It can have several **listings** over the years, each with its
  own MLS number. One Redfin page shows the events of *all* of them, which is why sale history is keyed by
  `property_id` and carries an `mls` per event.
* Join events to the listing they belong to with `property_id` **and** `mls`. Join on `property_id` alone to get
  the whole life of the home.
* Event identity: `(property_id, event_date, event_type, source_id, price)`.

## Sale metrics (transform/metrics.py)

Computed per listing from the sold listing's **own** events (matched by MLS), never from earlier listings of the
same home. Unit-tested in `redfin/tests/test_metrics.py`.

| Column | Definition |
|---|---|
| `sold_vs_last_list` | sold price - last Listed / Price Changed price of that MLS on or before the sale (sale-to-list) |
| `sold_vs_original_list` | sold price - first Listed price of that MLS |
| `days_on_market` | sold date - first Listed date of that MLS |
| `cumulative_dom` | days on market plus the earlier unsold listings of the same home, back to the previous sale (a relist does not reset it) |

The map's legacy columns `Days On Market` and `Sold Price Difference` hold `days_on_market` and `sold_vs_last_list`
until the app reads the new names. Listings whose sold event has no MLS (e.g. Sold (Public Records) only) have no metrics.

## Layers

| Layer | Location | Written by | Mutable? |
|---|---|---|---|
| bronze | `bronze/<day>/<MLS or P+property_id>.html.gz` | extract | never (write-once) |
| silver | `silver/<YYYY-MM>/listed_properties.parquet`, `silver/sale_history.parquet`, `silver/listing_text.parquet`, `silver/listing_features.parquet` and `silver/property_location.parquet` (D32, once switched) | transform | rebuilt from bronze |
| silver_v2 | same layout as silver | full rebuilds, for comparison (DECISIONS D3) | scratch |
| images | `images/<key>_1.jpg` / `_sv.jpg`, in the `redfin-images` container | transform | idempotent |
| gold | not built yet | | |

Two containers (DECISIONS D31): `redfin-data` holds bronze and silver and is private (read with the storage key only);
`redfin-images` holds the photos, which anyone may read by name because the map pages link to them.

Also in `redfin-data`: `silver_backup/<timestamp>/`, manual copies of silver made before full rewrites (read by nothing).

## Active listings (listings still for sale)

Sold listings are final, so one fetch is the whole truth. Active ones change, so they get their own prefixes and are
never mixed into the sold path: the sold transform reads every `bronze/<day>/*.html.gz`, and an active page parsed
there would become a fake sale. Design and planned tables: [ACTIVE_LISTINGS.md](ACTIVE_LISTINGS.md).

```
extract.census     for-sale search, sliced by price (a page embeds at most 350 homes)  -> bronze/search/<day>/*.json.gz + manifest.json
extract.fetch_active detail pages of census listings: never fetched first, then stalest (price history) -> bronze/active/<day>/<MLS>.html.gz
transform.active   census row (identity, price, coordinates) + the NEWEST page of that MLS over all days
                   (events: metrics.active_metrics), minus homes already sold (matched on MLS)
                                                                                       -> silver/active/listings.parquet
                                                                                       -> silver/active/reconciled_out.parquet (mls, sold_date, reason)
                   + the D32 detail tables from the same pages (below)                 -> silver/active/listing_features, listing_attributes,
                                                                                          listing_text, census_extras (.parquet)
app/main.py        /ottawa_active page, POST /active-points (circle + filters + insights)
```

* The census row is the identity of a listing (MLS, listingId, price, status); the detail page is only used for its events.
  A page can name several MLS numbers (relists), so `extract.fetch_active` checks the page contains the census row's `listingId`.
* Active listings are keyed by MLS. Redfin sometimes holds one MLS listing under two propertyIds; `census.read_census` keeps
  the lowest and records the others in `alt_property_ids`.
* Days on market and price changes are computed from the events as of the census day (never the clock), with the same
  definitions as the sold metrics. Redfin's own `dom` restarts on a relist, so it is kept only as `dom_redfin`.
* `silver/active/listings.parquet` is a snapshot as of the census day (`as_of`), rebuilt from bronze: one row per census MLS that
  has a detail page, built from that MLS's newest page (`page_day`). Neither it nor `reconciled_out.parquet` ends in
  `listed_properties.parquet`, so the sold map never loads them. Reconcile rule (D14): matched on MLS only; a silver row is a
  sale only with a Sold/Closed event for its MLS in `sale_history`, or a sale metric on the row; `Sold Date` alone is not proof.
* `python -m redfin.run.daily` runs the whole chain (incl. `transform.details --incremental --out-prefix silver` after
  `transform.active`, D34), then `redfin.run.verify` (silver is as new as bronze and the census) and a reload of
  the running app; the maps read silver and the app caches it in memory. See [../CLAUDE.md](../CLAUDE.md), Commands, and D15.

### Listing details from the embedded page data (D32)

Detail pages embed Redfin's API cache (`root.__reactServerState.InitialContext`): `transform.details.page_payloads` decodes it to
{API path: payload} and `transform.details.extract` turns it into sections shared by sold and active pages. Older pages
(before 2026-11) keep amenities and schools in `/stingray/api/home/details/belowTheFold`; newer ones in the `v1` paths.
Fields are read by their `referenceName` code (e.g. `TAX_ANNUAL_AMOUNT`), not their display label. Never stored: agent/broker
fields, virtual-tour HTML, MoreInformationLink, user/session data, anything that looks like HTML or a URL.

| Table | Key | Written by | What |
|---|---|---|---|
| `silver/active/listing_features.parquet` | `mls` | transform.active, every run | typed columns (tax, sub-type, basement, parking, garage, stories, heating, cooling, lot, pool, fee, ...) with the raw text next to each number; `*_source` says page / census / listing_info |
| `silver/active/listing_attributes.parquet` | `mls` + one row per value | transform.active | every amenity entry: `super_group, group, ref, label, value_raw, value_num` |
| `silver/active/listing_text.parquet` | `mls` | transform.active | full `description` (census preview when the page has none, `is_preview`), `highlight_tags`, census `key_facts` / `listing_tags`, and `ai_summary` / `ai_details` (**Redfin machine-written: never evidence**) |
| `silver/active/census_extras.parquet` | `mls` | transform.active | for every census home: remarks preview, key facts, tags, parking, stories, open house, tour flags; `as_of` = census day |
| `silver/listing_features.parquet` | `(property_id, MLS)` | transform.details (sold) | same columns as the active one, `bronze_day` |
| `silver/property_location.parquet` | `property_id` | transform.details, from sold and active pages | walk/transit/bike scores, `nearest_rail_km` (from stop coordinates), `nearest_grocery_km` / `nearest_park_km` (Redfin's capped place list, miles converted: None means not in the list, not none nearby), `transit_stop_count_1km`, `schools` (list of name, grades, km, level, type; ratings are empty, data from 2021) |

Pools (D60), in both `listing_features` tables: `pool` is a private pool (True / False / None) from Pool Features, or
from `POOL_YN` on a home with no association fee; `shared_pool` is a building or community pool (True / None) from
`ASSOCIATION_AMENITIES`, `COMMUNITY_FEATURES`, `BLDG_AMEN*`, "Community" in Pool Features, and Pool Features or
`POOL_YN` on a condo. Descriptions are never read. The chat's "pool" filter matches either (`any_pool`, derived at load)
and says which.

Rules: the detail page wins over the census; the census fills parking and stories only when the page lacks them. Lot area:
Lot Size Area with its unit > Lot Size Acres > width x depth (feet unless the unit is Square Meters, where it is left out) >
Redfin's `lotSqFt`; never a guessed unit. The active tables are written every run and hold only rows in
`listings.parquet`, so delisted and sold homes disappear. `run.verify` fails when a checked field's fill rate drops below
half the rate measured on 2026-11-28 (a Redfin label rename).

### Insight charts on /ottawa_active (read time, nothing stored)

Computed in the browser (`static/js/active.js`) from the points `/active-points` returns, plus one server-side curve:

| Chart | Definition |
|---|---|
| Days-on-market buckets | `days_on_market` in under 7 / 7-30 / 30-60 / 60-90 / 90+ (lower bound included: 7 is in "7-30") |
| Cut-depth buckets | `(original_price - list_price) / original_price`, the **total** cut since the first asking price (not `last_change_pct`, which is only the latest change): no cut (zero or priced above the first ask) / under 3% / 3-5% / 5-10% / 10%+ |
| Sell-time curve | `redfin.analytics.sale_curve`: for N = 0..180, the share of sales whose `days_on_market <= N`. Sales = rows of the sold `properties` view inside the search circle and passing the price / beds / property-type filters, sold in the 180 days ending on the **latest sale in the data** (not today's date). `null` below 20 sales. Counts sales only, so it is survivorship-biased: withdrawn and unsold listings are not in the data |

## Neighbourhoods on the sold and the active map (read time, nothing stored)

`/ottawa_map` and `/ottawa_active` can pick their area by a circle or by one of Ottawa's 116 ONS neighbourhoods (D17, D18). Silver,
bronze and every blob name are unchanged: the app places each sale and each active listing on a polygon when it loads the data.

```
redfin/data/neighbourhoods/ottawa_neighbourhoods.geojson   committed; id + name + geometry; built by scripts/build_neighbourhoods.py
analytics/neighbourhoods.py   load_neighbourhoods, assign (vectorized point-in-polygon), aggregate / aggregate_active (rows per neighbourhood)
analytics/sale_filters.py     apply_sale_filters: the sold map's date / price / beds / property-type filters, one function
analytics/active_filters.py   prepare_active_frame, apply_active_filters (price / days on market / beds / type / price changes), beds_mask
app/main.py                   sold_frame(), active_frame() (cached per load: numbers, dates, diffs, neighbourhood_id)
                              POST /filtered-points   {area: circle | neighbourhood, filters}  (old center/radius_km = circle)
                              POST /active-points     the same area, for the active listings (+ the sell-time curve of that area)
                              POST /neighbourhood-summary, /active-neighbourhood-summary {filters} -> rows + min_sample + total + no_coordinates
                              GET  /neighbourhood-boundaries.geojson
static/js/neighbourhoods.js   one file for both pages (an NB object per page): polygons (fetched once), hover glow, choropleth +
                              legend, sortable table, selection, mode switch; map.js and active.js call into it
```

| Column of a summary row | Definition |
|---|---|
| `id`, `name` | the ONS id (3001-3117) and title-case name; `0` = "Outside Ottawa / unassigned" (always the last row) |
| `n` | sales in the area that pass the filters; `low_sample` is true when `n` < `MIN_SAMPLE` (10; the active map uses `ACTIVE_MIN_SAMPLE`, 5) |
| `median_price` | median sold price (right-skewed, so not the mean) |
| `avg_dom`, `median_dom` | mean and median `days_on_market`; sales without it are skipped, not counted as 0 |
| `avg_diff_pct_last`, `avg_diff_pct_original` | mean % over (+) / under (-) the final / first asking price, after the plausibility limit of `add_asking_diffs` |

The rows always add up: the sum of `n` over every row equals the number of sales with coordinates that pass the filters, which is
also the `count` of `/filtered-points` for a circle covering the city. Sales with no coordinates are not in the frame and are
reported once as `no_coordinates`. A point on a border shared by two neighbourhoods goes to the lower id.

Active summary rows (`/active-neighbourhood-summary`) have `id`, `name`, `n` (listings for sale that pass the filters, always exact),
`low_sample` (`n` < `ACTIVE_MIN_SAMPLE`), `median_price` (median asking price), `avg_dom` / `median_dom` (days on market so far),
`with_cut` and `cut_pct` (listings whose last change was a cut, and their share of `n` in %; no share when `n` is 0). The rows add
up the same way: the sum of `n` equals the `count` of `/active-points` for a circle covering the city.
