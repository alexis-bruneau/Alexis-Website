#!/usr/bin/env python3
"""Compare a rebuilt silver (default silver_v2/) against the live silver/, joined on (property_id, MLS).

Read-only. Use it after `python -m redfin.transform.sold` to see whether the rebuild reproduces what the old scraper
wrote, column by column:
    python redfin/scripts/compare_silver.py
    python redfin/scripts/compare_silver.py --new silver_v2 --old silver --show 5
    python redfin/scripts/compare_silver.py --table listing_features.parquet     # after transform.details
"""
import argparse
import sys

import pandas as pd

from redfin.storage import azure_store as store
from redfin.transform import parsing


def load(prefix, table=None):
    """The month files of listed_properties under `prefix`, or the one table `<prefix>/<table>`."""
    blobs = [f"{prefix}/{table}"] if table else store.list_silver(prefix + "/")
    frames = [store.read_parquet(b) for b in blobs]
    if not frames:
        sys.exit(f"No parquet files under {prefix}/")
    df = pd.concat(frames, ignore_index=True)
    if "property_id" not in df.columns:  # silver written before the key existed
        df["property_id"] = df["url"].map(parsing.property_id)
    df["key"] = df["property_id"].astype(str) + "|" + df["MLS"].fillna("").astype(str)
    return df


def same(a, b):
    """Equal, treating NaN/None/'N/A'/'None' as the same 'missing'."""
    def norm(v):
        return None if v is None or pd.isna(v) or str(v) in ("N/A", "None", "nan", "") else v
    return norm(a) == norm(b)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--new", default="silver_v2")
    ap.add_argument("--old", default="silver")
    ap.add_argument("--show", type=int, default=3, help="example differing rows per column")
    ap.add_argument("--table", help="compare one (property_id, MLS) table instead, e.g. listing_features.parquet")
    args = ap.parse_args()

    new, old = load(args.new, args.table), load(args.old, args.table)
    for name, df in (("new", new), ("old", old)):
        print(f"{name}: {len(df)} rows, {df['key'].nunique()} distinct listings, {df['key'].duplicated().sum()} duplicate keys")

    old = old.drop_duplicates("key", keep="last").set_index("key")
    new = new.drop_duplicates("key", keep="last").set_index("key")
    both = new.index.intersection(old.index)
    print(f"in both: {len(both)} | only in new: {len(new.index.difference(old.index))} | only in old: {len(old.index.difference(new.index))}")

    print("\ncolumn differences on shared listings:")
    for col in [c for c in new.columns if c in old.columns]:
        diffs = [m for m in both if not same(new.at[m, col], old.at[m, col])]
        print(f"  {col:<24} {len(diffs):>6} differ")
        for m in diffs[: args.show]:
            print(f"      {m}: new={new.at[m, col]!r}  old={old.at[m, col]!r}")
    print("\ncolumns only in new:", [c for c in new.columns if c not in old.columns])
    print("columns only in old:", [c for c in old.columns if c not in new.columns])


if __name__ == "__main__":
    main()
