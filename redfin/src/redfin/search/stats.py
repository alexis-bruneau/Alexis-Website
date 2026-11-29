"""Market statistics over SOLD listings ("what's the average sale price this year?"), computed in code. Pure.

The criteria call only recognises the question (state["market"] = {"metrics": [...], "period": ...}) and the usual
filters (type, bedrooms, price, areas); every number here comes from the sold silver frame, never from a model.
Periods resolve against the snapshot day (corpus.as_of), never the clock, so the same data gives the same answer.

Honest limits, stated in every answer: these are the sales this project collected from Redfin (not the board's official
statistics), so counts are "sales collected", never "homes sold"; months inside the period with fewer than
MIN_MONTH_SALES collected sales (all of them) are named as gaps, because a missing season biases an average (on
2026-11-28: nothing collected for 2026-03 to 2026-07, and only stray records before 2025-06); under 10 sales is flagged
as rough. Areas: sold rows carry only coordinates, so an area name is resolved to City of Ottawa neighbourhoods
(by name, and through the neighbourhoods of the active listings Redfin files under that name).
"""
from datetime import date, timedelta

import pandas as pd

from redfin.analytics.property_types import property_group
from redfin.search.retrieve import fold

METRICS = ["average_price", "median_price", "count", "median_days_on_market", "sold_vs_asking"]
PERIODS = ["this_year", "last_year", "last_12_months", "last_6_months", "last_3_months", "this_month", "last_month",
           "all_time"]
MIN_SAMPLE = 10
MIN_MONTH_SALES = 200    # a month with fewer collected sales (over all types and areas) counts as a collection gap


def _ranges(months):
    """['2026-03', '2026-04', '2026-06'] -> 'March 2026 to April 2026, June 2026' (consecutive months joined)."""
    out, run = [], []
    for m in months:
        if run and (m - run[-1]).n != 1:
            out.append(run)
            run = []
        run.append(m)
    if run:
        out.append(run)
    fmt = (lambda p: p.strftime("%B %Y"))
    return ", ".join(fmt(r[0]) if len(r) == 1 else f"{fmt(r[0])} to {fmt(r[-1])}" for r in out)


def coverage_gaps(sold, start, end):
    """Months in [start, end] whose collected sales (whole frame, before filters) fall below MIN_MONTH_SALES.
    With no start, the period begins at the first month that reaches it."""
    counts = sold["sold_date"].dropna().dt.to_period("M").value_counts()
    full = sorted(counts[counts >= MIN_MONTH_SALES].index)
    if not full:
        return []
    first = pd.Period(start, "M") if start else full[0]
    last = pd.Period(end, "M")
    months = pd.period_range(first, last, freq="M")
    # the snapshot's own month is still in progress: judge it pro rata
    def enough(m):
        need = MIN_MONTH_SALES * (end.day / 31 if m == last else 1)
        return counts.get(m, 0) >= need
    return [m for m in months if not enough(m)]


def _months_back(day, months):
    y, m = divmod(day.year * 12 + day.month - 1 - months, 12)
    return date(y, m + 1, min(day.day, 28))


def resolve_period(period, as_of):
    """(start, end, label) as dates, inclusive. `as_of` is the snapshot day (YYYY-MM-DD)."""
    end = date.fromisoformat(str(as_of)[:10])
    if period == "this_year":
        return date(end.year, 1, 1), end, f"{end.year} so far"
    if period == "last_year":
        return date(end.year - 1, 1, 1), date(end.year - 1, 12, 31), str(end.year - 1)
    if period == "this_month":
        return end.replace(day=1), end, f"{end:%B %Y} so far"
    if period == "last_month":
        last = end.replace(day=1) - timedelta(days=1)
        return last.replace(day=1), last, f"{last:%B %Y}"
    for months in (12, 6, 3):
        if period == f"last_{months}_months":
            return _months_back(end, months) + timedelta(days=1), end, f"the last {months} months"
    return None, end, "all the sales collected"


def build_sold_frame(raw, neighbourhoods):
    """The sold silver rows -> the frame stats need: one row per (property id, MLS), the newest file wins (as the map)."""
    from redfin.analytics import neighbourhoods as nbh
    df = raw.copy()
    pid = df["url"].astype(str).str.extract(r"/home/(\d+)", expand=False)
    df = df[~pd.concat([pid, df["MLS"]], axis=1).duplicated(keep="last")]
    dom = df["Days On Market"] if "Days On Market" in df else df.get("days_on_market")
    out = pd.DataFrame({
        "price": pd.to_numeric(df["Sold Price"], errors="coerce"),
        "sold_date": pd.to_datetime(df["Sold Date"], format="mixed", errors="coerce"),
        "beds": pd.to_numeric(df["Number Beds"], errors="coerce"),
        "ptype": df["Property Type"],
        "dom": pd.to_numeric(dom, errors="coerce"),
        "diff_last": pd.to_numeric(df.get("sold_vs_last_list"), errors="coerce"),
        "latitude": pd.to_numeric(df["latitude"], errors="coerce"),
        "longitude": pd.to_numeric(df["longitude"], errors="coerce"),
    }).reset_index(drop=True)
    out["group"] = out["ptype"].map(property_group)
    return nbh.with_neighbourhood(out, neighbourhoods)


def area_ids(corpus, areas):
    """({neighbourhood ids}, [unresolved names]) for area names, via ONS names and the active listings' names."""
    nb, frame = corpus.neighbourhoods, corpus.frame
    haystack = frame["neighbourhood_name"].map(fold) + " | " + frame["neighbourhood"].map(fold) + " | " + frame[
        "city"].map(fold)
    ids, unresolved = set(), []
    for area in areas:
        key = fold(area)
        found = {int(i) for i, name in zip(nb.ids, nb.names) if key and key in fold(name)}
        found |= set(frame.loc[haystack.str.contains(key, regex=False), "neighbourhood_id"].astype(int)) if key else set()
        found.discard(0)
        if not found:
            unresolved.append(area)
        ids |= found
    return ids, unresolved


def compute(corpus, state):
    """{"stats": {...}, "summary": str, "notes": [...], "question": str|None}."""
    sold = corpus.sold
    market = state.get("market") or {}
    notes = ["Based on the sales this site collected from Redfin, not the real estate board's official statistics."]
    if sold is None or sold.empty:
        return {"stats": None, "summary": "Sold data isn't loaded, so I can't answer that right now.", "notes": [],
                "question": None}
    start, end, label = resolve_period(market.get("period") or "this_year", corpus.as_of)
    mask = sold["sold_date"].notna() & (sold["sold_date"] <= pd.Timestamp(end))
    if start:
        mask &= sold["sold_date"] >= pd.Timestamp(start)
    gaps = coverage_gaps(sold, start, end)
    if start is None:
        counts = sold["sold_date"].dropna().dt.to_period("M").value_counts()
        full = sorted(counts[counts >= MIN_MONTH_SALES].index)
        if full:
            start = full[0].to_timestamp().date()
            mask &= sold["sold_date"] >= pd.Timestamp(start)
            label = f"all the sales collected since {start:%B %Y}"
    if gaps:
        those = "that month is" if len(gaps) == 1 else "those months are"
        notes.append(f"Few or no sales were collected for {_ranges(gaps)}, so {those} missing or "
                     f"under-represented and the figures lean on the other months.")
    if state.get("ptypes"):
        mask &= sold["group"].isin(state["ptypes"])
    if state.get("beds_min") is not None:
        mask &= sold["beds"] >= state["beds_min"]
    if state.get("beds_max") is not None:
        mask &= sold["beds"] <= state["beds_max"]
    if state.get("min_price") is not None:
        mask &= sold["price"] >= state["min_price"]
    if state.get("max_price") is not None:
        mask &= sold["price"] <= state["max_price"]
    where = "Ottawa"
    if state.get("areas"):
        ids, unresolved = area_ids(corpus, state["areas"])
        if not ids:
            return {"stats": None, "summary": "", "notes": [],
                    "question": f"I couldn't find {', '.join(unresolved)} in Ottawa. Which neighbourhood do you mean?"}
        if unresolved:
            notes.append(f"I couldn't find {', '.join(unresolved)}; used the other areas.")
        mask &= sold["neighbourhood_id"].isin(ids)
        where = ", ".join(a for a in state["areas"] if a not in unresolved)
        notes.append("Areas follow the City of Ottawa's neighbourhood boundaries, so they can differ a little from "
                     "the name you used.")

    rows = sold[mask]
    n = int(len(rows))
    asking = rows["price"] - rows["diff_last"]
    pct = (rows["diff_last"] / asking * 100).where(asking > 0)
    stats = {
        "period": market.get("period") or "this_year", "label": label,
        "start": start.isoformat() if start else None, "end": end.isoformat(), "count": n,
        "gap_months": [str(m) for m in gaps],
        "average_price": round(float(rows["price"].mean()), -2) if n else None,
        "median_price": round(float(rows["price"].median()), -2) if n else None,
        "median_days_on_market": float(rows["dom"].median()) if rows["dom"].notna().any() else None,
        "sold_vs_asking_pct": round(float(pct.median()), 1) if pct.notna().any() else None,
    }
    if n == 0:
        return {"stats": stats, "summary": f"No sales match that in {label}.", "notes": notes, "question": None}
    if n < MIN_SAMPLE:
        notes.append(f"Only {n} sales match, so treat these numbers as rough.")
    kind = " / ".join(state["ptypes"]).lower() + " " if state.get("ptypes") else ""
    parts = [f"{(kind + 'sales').capitalize()} in {where}, {label} ({n:,} sales collected): average "
             f"${stats['average_price']:,.0f}, median ${stats['median_price']:,.0f}"]
    if stats["median_days_on_market"] is not None:
        parts.append(f"median {stats['median_days_on_market']:.0f} days on market")
    if stats["sold_vs_asking_pct"] is not None:
        v = stats["sold_vs_asking_pct"]
        parts.append("typically at the asking price" if v == 0 else
                     f"typically {abs(v):.1f}% {'over' if v > 0 else 'under'} the last asking price")
    return {"stats": stats, "summary": "; ".join(parts) + ".", "notes": notes, "question": None}
