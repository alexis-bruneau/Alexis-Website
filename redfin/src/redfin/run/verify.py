#!/usr/bin/env python3
"""VERIFY: is silver up to date with bronze and the census, so the maps show today's data? Read-only; never contacts redfin.ca.

The maps read silver, never bronze. A fetch that was not followed by its transform leaves the maps on old data without any
error, so this check compares what the fetch steps saved with what silver holds:

  sold    the newest bronze day (bronze/<day>/) has N pages; how many are not in silver/<month>/listed_properties.parquet
          yet? Stale when more than max(3 pages, 5%) are missing (a few pages are legitimately unreadable or out of scope).
  active  silver/active/listings.parquet must be as of the latest census day (its `as_of`), and must not be empty.
  details silver/active/listing_features.parquet and silver/listing_features.parquet (D32; both written by the daily run,
          so a missing one is stale): each checked field must be filled on at least half the share measured on 2026-11-28
          (FILL_MIN). A Redfin label rename shows up as a field that drops to almost nothing; checked only with at least
          MIN_ROWS rows. The sold table is judged on its newest bronze month only (older pages lack tax, D32).
  location silver/property_location.parquet: at least LOCATION_MIN_SHARE % of today's active listings have a row (99.9%
          measured on 2026-11-28; transform.details --incremental adds new homes every run), and their walk/transit scores
          are filled on at least half the share measured (FILL_MIN["location"]).

Exit code 1 when anything is stale. redfin.run.daily runs it as its last step.

    python -m redfin.run.verify                 # sold and active
    python -m redfin.run.verify --sold          # only the sold side (and its detail table, when it exists)
"""
import argparse
import math
import sys

import pandas as pd

from redfin import runstats
from redfin.storage import azure_store as store
from redfin.transform import active, sold

TOLERANCE_PAGES = 3
TOLERANCE_SHARE = 0.05
# Minimum % of rows with a value: half the fill measured on 2026-11-28 (300 active, 100 sold pages; D32).
FILL_MIN = {
    "active": {"tax_annual": 42, "sub_type": 46, "parking_total": 43, "heating": 45, "basement_raw": 45},
    "sold": {"tax_annual": 47, "sub_type": 46, "parking_total": 43, "heating": 45, "basement_raw": 45},
    "location": {"walk_score": 50, "transit_score": 50},   # 100% / 100% of active listings on 2026-11-28
}
LOCATION_MIN_SHARE = 95.0   # % of active listings with a location row
LOCATION_BLOB = "silver/property_location.parquet"
MIN_ROWS = 50


def sold_report(entries, pending):
    """Pure. entries: the newest bronze page per listing name [(day, name, blob)]; pending: those not in silver.
    -> {newest_day, pages, pending_newest, pending_total, fresh}."""
    newest_day = max((day for day, _, _ in entries), default=None)
    pages = sum(day == newest_day for day, _, _ in entries)
    pending_newest = sum(day == newest_day for day, _, _ in pending)
    allowed = max(TOLERANCE_PAGES, math.ceil(TOLERANCE_SHARE * pages))
    return {"newest_day": newest_day, "pages": pages, "pending_newest": pending_newest,
            "pending_total": len(pending), "fresh": pending_newest <= allowed}


def active_report(census_day, as_of, rows):
    """Pure. as_of / rows describe silver/active/listings.parquet (None / 0 when it does not exist).
    Fresh when the snapshot is as of the latest census day and not empty."""
    return {"census_day": census_day, "as_of": None if as_of is None else str(as_of), "rows": rows,
            "fresh": census_day is not None and as_of is not None and str(as_of) == census_day and rows > 0}


def fill_report(df, minimums):
    """Pure. {fresh, rows, low: {column: % filled}} -- low lists the columns below their minimum (a missing column is 0%).
    Fewer than MIN_ROWS rows are not judged (fresh)."""
    rows = 0 if df is None else len(df)
    if rows < MIN_ROWS:
        return {"fresh": True, "rows": rows, "low": {}}
    filled = {c: (round(100 * df[c].notna().mean(), 1) if c in df.columns else 0.0) for c in minimums}
    low = {c: v for c, v in filled.items() if v < minimums[c]}
    return {"fresh": not low, "rows": rows, "low": low}


def location_report(active_ids, location):
    """Pure. active_ids: property ids of silver/active/listings.parquet; location: silver/property_location.parquet (None
    when missing). -> {active, covered, share, fresh, low}. Fresh when at least LOCATION_MIN_SHARE % of the active listings
    have a row and the scores of those rows are not below FILL_MIN["location"]. No active listings: fresh (the active
    check reports that)."""
    ids = pd.Series(list(active_ids), dtype="object").dropna().astype(str)
    if ids.empty:
        return {"active": 0, "covered": 0, "share": None, "fresh": True, "low": {}}
    if location is None or location.empty or "property_id" not in location.columns:
        return {"active": len(ids), "covered": 0, "share": 0.0, "fresh": False, "low": {}}
    wanted = set(ids)
    loc = location[location["property_id"].astype(str).isin(wanted)]
    covered = int(ids.isin(set(loc["property_id"].astype(str))).sum())
    share = round(100 * covered / len(ids), 1)
    low = fill_report(loc, FILL_MIN["location"])["low"]
    return {"active": len(ids), "covered": covered, "share": share, "fresh": share >= LOCATION_MIN_SHARE and not low,
            "low": low}


def newest_month(df, day_col="bronze_day"):
    """Pure. The rows whose day is in the table's newest month. Sold pages fetched in 2026-02/03 carry no tax at all (D32),
    so the sold table is judged on what arrived recently: that is where a label rename would show."""
    if df is None or df.empty or day_col not in df.columns:
        return df
    month = df[day_col].astype(str).str[:7]
    return df[month == month.max()]


def check_details(kind, blob, required):
    """kind 'active' or 'sold'. A missing file is stale only when required (the active one is written every run)."""
    if not _exists(blob):
        if required:
            fix = "redfin.transform.active" if kind == "active" else "redfin.transform.details --out-prefix silver"
            print(f"details STALE  {blob} does not exist\n        -> python -m {fix}")
        runstats.report("verify", **{f"{kind}_details_fresh": not required, f"{kind}_details_rows": 0})
        return not required
    df = store.read_parquet(blob)
    r = fill_report(newest_month(df) if kind == "sold" else df, FILL_MIN[kind])
    if r["fresh"]:
        print(f"details OK     {blob}: {r['rows']} rows, fill rates above their minimum")
    else:
        low = ", ".join(f"{c} {v}% (min {FILL_MIN[kind][c]}%)" for c, v in r["low"].items())
        print(f"details STALE  {blob}: {low}\n        -> did Redfin rename a label? see transform/details.py")
    runstats.report("verify", **{f"{kind}_details_fresh": r["fresh"], f"{kind}_details_rows": r["rows"]})
    return r["fresh"]


def check_location():
    """Every active listing should have a location row: transform.details --incremental adds new homes each run."""
    act = store.read_parquet(active.OUT_BLOB) if _exists(active.OUT_BLOB) else None
    loc = store.read_parquet(LOCATION_BLOB) if _exists(LOCATION_BLOB) else None
    r = location_report([] if act is None else act["property_id"], loc)
    detail = f"{r['covered']} of {r['active']} active listings have a row in {LOCATION_BLOB}"
    if r["fresh"]:
        print(f"location OK    {detail}")
    else:
        low = "".join(f", {c} {v}% (min {FILL_MIN['location'][c]}%)" for c, v in r["low"].items())
        print(f"location STALE {detail} (min {LOCATION_MIN_SHARE}%){low}\n"
              f"        -> python -m redfin.transform.details --incremental --out-prefix silver")
    runstats.report("verify", location_fresh=r["fresh"], location_covered=r["covered"], location_active=r["active"])
    return r["fresh"]


def _exists(blob):
    return store.container().get_blob_client(blob).exists()


def check_sold(prefix):
    entries = sold.latest_bronze_per_name(store.list_bronze())
    pending = sold.pending_entries(entries, sold.done_keys(sold.load_existing_output(prefix)))
    r = sold_report(entries, pending)
    detail = f"newest bronze day {r['newest_day']}: {r['pages']} pages, {r['pending_newest']} not in {prefix}/ yet"
    if r["fresh"]:
        print(f"sold    OK     {detail}")
    else:
        print(f"sold    STALE  {detail}\n        -> python -m redfin.transform.sold --incremental --out-prefix {prefix}")
    runstats.report("verify", sold_fresh=r["fresh"], sold_pages=r["pages"], sold_pending=r["pending_newest"],
                    sold_day=r["newest_day"])
    return r["fresh"]


def check_active():
    days = store.list_search_days()
    blob = store.container().get_blob_client(active.OUT_BLOB)
    as_of, rows = None, 0
    if blob.exists():
        df = store.read_parquet(active.OUT_BLOB)
        rows, as_of = len(df), (df["as_of"].max() if len(df) and df["as_of"].notna().any() else None)
    r = active_report(days[-1] if days else None, as_of, rows)
    detail = f"snapshot as of {r['as_of']} with {rows} rows, latest census {r['census_day']}"
    if r["fresh"]:
        print(f"active  OK     {detail}")
    else:
        print(f"active  STALE  {detail}\n        -> python -m redfin.transform.active")
    runstats.report("verify", active_fresh=r["fresh"], active_rows=rows, active_as_of=r["as_of"],
                    census_day=r["census_day"])
    return r["fresh"]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sold", action="store_true", help="check only the sold side")
    ap.add_argument("--active", action="store_true", help="check only the active side")
    ap.add_argument("--silver-prefix", default="silver", help="the silver prefix the sold maps read (default silver)")
    args = ap.parse_args(argv)
    both = not args.sold and not args.active

    results = []
    if args.sold or both:
        results.append(check_sold(args.silver_prefix))
        results.append(check_details("sold", f"{args.silver_prefix}/listing_features.parquet", required=True))
    if args.active or both:
        results.append(check_active())
        results.append(check_details("active", f"silver/{active.FEATURES_BLOB}", required=True))
        results.append(check_location())
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
