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

from redfin.analytics.drawn_area import inside
from redfin.analytics.property_types import property_group
from redfin.analytics.sale_filters import add_asking_diffs
from redfin.search import text
from redfin.search.percent import has_diff, pct_matches
from redfin.search.retrieve import fold, months_back, sold_window

METRICS = ["average_price", "median_price", "count", "median_days_on_market", "sold_vs_asking"]
PERIODS = ["this_year", "last_year", "last_12_months", "last_6_months", "last_3_months", "this_month", "last_month",
           "all_time"]
MIN_SAMPLE = 10
MIN_MONTH_SALES = 200    # a month with fewer collected sales (over all types and areas) counts as a collection gap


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
            return months_back(end, months) + timedelta(days=1), end, f"the last {months} months"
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
        "diff_original": pd.to_numeric(df.get("sold_vs_original_list"), errors="coerce"),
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


def period_label(period, start, end, lang="en"):
    """The period in words, in `lang`."""
    fr = lang == "fr"
    if period == "this_year":
        return f"{end.year} jusqu'ici" if fr else f"{end.year} so far"
    if period == "last_year":
        return str(start.year)
    if period == "this_month":
        return f"{text.month(end, lang)} jusqu'ici" if fr else f"{text.month(end, lang)} so far"
    if period == "last_month":
        return text.month(start, lang)
    for months in (12, 6, 3):
        if period == f"last_{months}_months":
            return f"les {months} derniers mois" if fr else f"the last {months} months"
    since = text.month(start, lang) if start else ""
    return f"toutes les ventes recueillies depuis {since}" if fr else f"all the sales collected since {since}"


def dates_label(start, end, lang="en"):
    """A period given as dates, in words."""
    if lang == "fr":
        return f"du {text.day(start, lang)} au {text.day(end, lang)}" if start else f"jusqu'au {text.day(end, lang)}"
    return f"{text.day(start, lang)} to {text.day(end, lang)}" if start else f"up to {text.day(end, lang)}"


def month_ranges(months, lang="en"):
    """Consecutive months joined: 'March 2026 to August 2026, October 2026' (or in French)."""
    out, run = [], []
    for m in months:
        if run and (m - run[-1]).n != 1:
            out.append(run)
            run = []
        run.append(m)
    if run:
        out.append(run)
    joiner = " à " if lang == "fr" else " to "
    return ", ".join(text.month(r[0], lang) if len(r) == 1 else
                     f"{text.month(r[0], lang)}{joiner}{text.month(r[-1], lang)}" for r in out)


def compute(corpus, state):
    """{"stats": {...}, "summary": str, "notes": [note dicts for text.render], "question": str|None}.
    The summary and question are in state["language"]."""
    lang = state.get("language") or "en"
    fr = lang == "fr"
    sold = corpus.sold
    market = state.get("market") or {}
    period = market.get("period") or "this_year"
    notes = [{"key": "market_based_on"}]
    if sold is None or sold.empty:
        return {"stats": None, "summary": text.render({"key": "market_unavailable"}, lang), "notes": [],
                "question": None}
    start, end, _ = resolve_period(period, corpus.as_of)
    # a sold-map question can name its own dates ("median price in June 2025"): those are the period (D48)
    dates = state.get("sold_after") or state.get("sold_before")
    if dates:
        after, before = sold_window(state, corpus.as_of)
        start = date.fromisoformat(after) if after else None
        end = date.fromisoformat(before) if before else end
        period = "dates"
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
    label = dates_label(start, end, lang) if period == "dates" else period_label(period, start, end, lang)
    if gaps:
        notes.append({"key": "market_gaps", "ranges": month_ranges(gaps, lang), "single": len(gaps) == 1})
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
    if state.get("sold_vs_ask"):
        sign = {"over": 1, "under": -1, "at": 0}[state["sold_vs_ask"]]
        mask &= sold["diff_last"].notna() & (sold["diff_last"].apply(lambda v: (v > 0) - (v < 0)) == sign)
    where = "Ottawa"
    drawn = state.get("drawn_area")
    if drawn:                                          # the drawn shape wins over any name (D59)
        mask &= inside(drawn, sold["latitude"], sold["longitude"])
        where = "votre zone dessinée" if fr else "your drawn area"
    elif state.get("areas"):
        ids, unresolved = area_ids(corpus, state["areas"])
        if not ids:
            return {"stats": None, "summary": "", "notes": [],
                    "question": text.render({"key": "area_unknown", "names": ", ".join(unresolved)}, lang)}
        if unresolved:
            notes.append({"key": "area_partial", "names": ", ".join(unresolved)})
        mask &= sold["neighbourhood_id"].isin(ids)
        where = ", ".join(a for a in state["areas"] if a not in unresolved)
        notes.append({"key": "market_areas"})
    phrase = ""
    if has_diff(state) or state.get("price_cut") is True:
        # the sold search's rules (D50): differences beyond 50% are bad data, as on the sold map
        tried = sold.loc[mask, ["price", "diff_last", "diff_original"]].copy()
        add_asking_diffs(tried)
        keep = pd.Series(True, index=tried.index)
        if state.get("price_cut") is True:             # sold below the first asking price
            keep &= tried["diff_original"] < 0
        if has_diff(state):                            # "how many sold 10% under asking?"
            percent = tried[f"diff_pct_{state.get('diff_basis') or 'original'}"]
            if percent.isna().any():
                notes.append({"key": "unknown_dropped", "filter": "sold_diff_pct", "n": int(percent.isna().sum())})
            keep &= pct_matches(percent, state)
            phrase = text.diff_phrase(state, lang)
        mask = pd.Series(sold.index.isin(keep.index[keep]), index=sold.index)

    rows = sold[mask]
    n = int(len(rows))
    asking = rows["price"] - rows["diff_last"]
    pct = (rows["diff_last"] / asking * 100).where(asking > 0)
    stats = {
        "period": period, "label": label,
        "start": start.isoformat() if start else None, "end": end.isoformat(), "count": n,
        "gap_months": [str(m) for m in gaps],
        "average_price": round(float(rows["price"].mean()), -2) if n else None,
        "median_price": round(float(rows["price"].median()), -2) if n else None,
        "median_days_on_market": float(rows["dom"].median()) if rows["dom"].notna().any() else None,
        "sold_vs_asking_pct": round(float(pct.median()), 1) if pct.notna().any() else None,
    }
    if n == 0:
        return {"stats": stats, "summary": text.render({"key": "market_none", "label": label}, lang), "notes": notes,
                "question": None}
    if n < MIN_SAMPLE:
        notes.append({"key": "market_rough", "n": n})
    avg, med = text.money(stats["average_price"], lang), text.money(stats["median_price"], lang)
    count = f"{n:,}".replace(",", "\u202f") if fr else f"{n:,}"
    if fr:
        kind = " (" + ", ".join(state["ptypes"]) + ")" if state.get("ptypes") else ""
        kind += f" {phrase}," if phrase else ""
        parts = [f"Ventes{kind} {'dans' if drawn else 'à'} {where}, {label} ({count} ventes recueillies) : moyenne {avg}, médiane {med}"]
    else:
        kind = " / ".join(state["ptypes"]).lower() + " " if state.get("ptypes") else ""
        went = f" that went {phrase}," if phrase else ""
        parts = [f"{(kind + 'sales').capitalize()}{went} in {where}, {label} ({count} sales collected): average {avg}, "
                 f"median {med}"]
    if stats["median_days_on_market"] is not None:
        d = stats["median_days_on_market"]
        parts.append(f"médiane de {d:.0f} jours sur le marché" if fr else f"median {d:.0f} days on market")
    if stats["sold_vs_asking_pct"] is not None:
        v = stats["sold_vs_asking_pct"]
        if fr:
            parts.append("généralement au prix demandé" if v == 0 else
                         f"généralement {abs(v):.1f} % {'au-dessus' if v > 0 else 'sous'} le dernier prix demandé"
                         .replace(".", ","))
        else:
            parts.append("typically at the asking price" if v == 0 else
                         f"typically {abs(v):.1f}% {'over' if v > 0 else 'under'} the last asking price")
    return {"stats": stats, "summary": "; ".join(parts) + ".", "notes": notes, "question": None}
