"""Hard filters over the corpus: the map's filters first (analytics.active_filters, so the chat and the map agree), then
the D32 fields the map does not have.

"Pool" means a private or a shared (building/community) pool; "no pool" means neither (D60). Cards say which.

D32 tri-state: a filter on a field that can be None ("not stated or unclear": garage, basement, fireplace, pool, rail
distance, scores, tax, parking, storeys) keeps only rows where the value is known and passes. The rows it drops ONLY
because the value is unknown are counted per filter, so the answer can say "12 listings don't state a garage".

A percentage (D50: how much a price differs) is applied the same way on both: homes whose percentage cannot be
computed never match, and are counted. The model only supplies the size, the direction and the basis.

A sold corpus (D48) goes through the sold map's filters instead (analytics.sale_filters: sold price, sold date, property
type), then the fields only a sale has: days to sell, sold vs the asking price, sold below the first asking price. The
home's own fields (beds, baths, garage, areas...) work the same on both.

A drawn area (D59, state "drawn_area") replaces the names: the listings inside the shape, never widened.

Areas are names the visitor typed, matched (accent- and case-insensitive substring) against the City of Ottawa
neighbourhood (ONS), Redfin's neighbourhood and the city of each listing. `area_buffer_deg` > 0 widens a matched area to
the listings within that distance of its neighbourhoods' polygons (relax.py).
"""
import unicodedata
from dataclasses import dataclass, field
from datetime import date, timedelta

import numpy as np
import pandas as pd
import shapely

from redfin.analytics.active_filters import active_change, apply_active_filters
from redfin.analytics.drawn_area import inside
from redfin.analytics.sale_filters import apply_sale_filters
from redfin.search.percent import has_diff, pct_matches

AREA_BUFFER_DEG = 0.02     # about 2 km in latitude (1.6 km in longitude) at Ottawa


def fold(text):
    text = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(text.replace("-", " ").split())


def map_filters(state):
    """The subset of the state the map's filter function understands, in its own format."""
    out = {}
    if state.get("min_price") is not None:
        out["min_price"] = state["min_price"]
    if state.get("max_price") is not None:
        out["max_price"] = state["max_price"]
    if state.get("max_dom") is not None:
        out["max_dom"] = state["max_dom"]
    lo, hi = state.get("beds_min"), state.get("beds_max")
    if lo is not None or hi is not None:
        lo = lo or 0
        top = 5 if hi is None else min(hi, 5)            # the map's 5 means "5 or more"
        out["beds"] = list(range(min(lo, 5), top + 1)) or [5]
    if state.get("ptypes"):
        out["ptypes"] = list(state["ptypes"])
    if state.get("price_cut") is True:          # the map's "▼ Price cut" button
        out["changes"] = ["down"]
    return out


def months_back(day, months):
    y, m = divmod(day.year * 12 + day.month - 1 - months, 12)
    return date(y, m + 1, min(day.day, 28))


def sold_window(state, as_of):
    """(start, end) ISO dates of the period a sold search asks for, None for an open end. "The last N months" counts
    back from `as_of`, the latest sale in the data (never the clock), like the sold map's period buttons."""
    months = state.get("sold_within_months")
    if months:
        end = date.fromisoformat(str(as_of)[:10])
        return (months_back(end, months) + timedelta(days=1)).isoformat(), end.isoformat()
    return state.get("sold_after"), state.get("sold_before")


def sold_map_filters(state, as_of):
    """The subset of a sold state the sold map's filter function understands, in its own format. Bedrooms are not here:
    the sold map's "5+" button means exactly 5, and the chat's "5 bedrooms or more" must not."""
    out = {}
    if state.get("min_price") is not None:
        out["min_price"] = state["min_price"]
    if state.get("max_price") is not None:
        out["max_price"] = state["max_price"]
    start, end = sold_window(state, as_of)
    if start:
        out["sold_start"] = start
    if end:
        out["sold_end"] = end
    if state.get("ptypes"):
        out["ptypes"] = list(state["ptypes"])
    return out


def _sold_checks(state):
    """(state key, column, test) of the filters only sales have; an unknown value is counted, never passed."""
    out = []
    if state.get("max_dom") is not None:
        out.append(("max_dom", "days_on_market", lambda v, x=state["max_dom"]: v <= x))
    if state.get("sold_vs_ask"):
        test = {"over": lambda v: v > 0, "under": lambda v: v < 0, "at": lambda v: v == 0}[state["sold_vs_ask"]]
        out.append(("sold_vs_ask", "diff_last", test))
    if state.get("price_cut") is True:
        out.append(("price_cut", "diff_original", lambda v: v < 0))
    return out


def diff_percent(frame, basis, sold):
    """(signed percent, unknown) per row for one basis. Sold: the columns the sold map uses (sale_filters.
    add_asking_diffs, already blank beyond 50%). Active: analytics.active_filters.active_change."""
    if sold:
        percent = frame[f"diff_pct_{basis}"]
        return percent, percent.isna()
    _, percent, unknown = active_change(frame, basis)
    return percent, unknown


@dataclass
class Retrieved:
    positions: list                       # corpus row positions that pass, in corpus order (newest first)
    searched: int                         # listings searched (the whole corpus)
    unknown_dropped: dict = field(default_factory=dict)   # filter -> rows dropped only because the value is unknown
    unresolved_areas: list = field(default_factory=list)

    @property
    def matched(self):
        return len(self.positions)


def _area_mask(frame, corpus, areas, buffer_deg):
    """(mask, unresolved area names)."""
    keys = [fold(a) for a in areas]
    haystack = (frame["neighbourhood_name"].map(fold) + " | " + frame["neighbourhood"].map(fold) + " | "
                + frame["city"].map(fold))
    mask = pd.Series(False, index=frame.index)
    unresolved = []
    for area, key in zip(areas, keys):
        hit = haystack.str.contains(key, regex=False) if key else pd.Series(False, index=frame.index)
        if not hit.any():
            unresolved.append(area)
        mask |= hit
    if buffer_deg > 0 and mask.any():
        nb = corpus.neighbourhoods
        ids = set(frame.loc[mask, "neighbourhood_id"].astype(int)) - {0}
        geoms = [g for nid, g in zip(nb.ids, nb.geoms) if int(nid) in ids]
        if geoms:
            zone = shapely.union_all(geoms).buffer(buffer_deg)
            mask |= pd.Series(shapely.contains_xy(zone, frame["longitude"].to_numpy(), frame["latitude"].to_numpy()),
                              index=frame.index)
    return mask, unresolved


def _known_filter(frame, mask, column, test, name, unknown):
    """Apply `test` on a column that may be unknown; count the rows dropped only for being unknown."""
    values = frame[column]
    known = values.notna() & values.map(lambda v: v is not None)
    unknown[name] = int((mask & ~known).sum())
    return mask & known & values.where(known).map(lambda v: bool(test(v)) if v is not None and v == v else False)


def retrieve(corpus, state, area_buffer_deg=0.0):
    frame = corpus.frame
    sold = corpus.map == "sold"
    if sold:
        passed = apply_sale_filters(frame, sold_map_filters(state, corpus.as_of))
    else:
        passed = apply_active_filters(frame, map_filters(state))
    mask = pd.Series(False, index=frame.index)
    mask[passed.index] = True
    if state.get("beds_min") is not None:                  # the map's "5" is 5+: exact bounds beyond it
        mask &= frame["beds"] >= state["beds_min"]
    if state.get("beds_max") is not None:
        mask &= frame["beds"] <= state["beds_max"]
    if state.get("baths_min") is not None:
        mask &= frame["baths"] >= state["baths_min"]
    if state.get("sub_types"):
        mask &= frame["sub_type"].isin(state["sub_types"])

    unresolved = []
    if state.get("drawn_area"):                            # the drawn shape wins over any name (D59)
        mask &= inside(state["drawn_area"], frame["latitude"], frame["longitude"])
    elif state.get("areas"):
        area, unresolved = _area_mask(frame, corpus, state["areas"], area_buffer_deg)
        mask &= area

    unknown = {}
    checks = [
        ("garage", "has_garage", lambda want: (lambda v: bool(v) == want)),
        ("basement_finished", "basement_finished", lambda want: (lambda v: bool(v) == want)),
        ("pool", "any_pool", lambda want: (lambda v: bool(v) == want)),      # private or shared (D60)
        ("fireplace", "has_fireplace", lambda want: (lambda v: bool(v) == want)),
        ("max_tax", "tax_annual", lambda x: (lambda v: v <= x)),
        ("max_fee", "assoc_fee", lambda x: (lambda v: v <= x)),
        ("min_parking", "parking_total", lambda x: (lambda v: v >= x)),
        ("min_stories", "stories", lambda x: (lambda v: v >= x)),
        ("max_stories", "stories", lambda x: (lambda v: v <= x)),
        ("max_rail_km", "nearest_rail_km", lambda x: (lambda v: v <= x)),
        ("min_walk_score", "walk_score", lambda x: (lambda v: v >= x)),
        ("min_transit_score", "transit_score", lambda x: (lambda v: v >= x)),
    ]
    for key, column, make_test in checks:
        want = state.get(key)
        if want is None:
            continue
        if key == "garage" and want is False:
            # D32: the page states a garage or says nothing; "no garage" is never stated, so nothing can match
            unknown["garage"] = int(mask.sum())
            mask &= False
            continue
        if key == "max_fee":
            # a freehold home has no fee: treat a missing fee as 0 outside condos
            fee = frame["assoc_fee"].where(frame["assoc_fee"].notna(),
                                           np.where(frame["property_type_name"].str.contains("Condo", na=False),
                                                    np.nan, 0.0))
            known = fee.notna()
            unknown["max_fee"] = int((mask & ~known).sum())
            mask &= known & (fee <= want)
            continue
        mask = _known_filter(frame, mask, column, make_test(want), key, unknown)

    if sold:
        for key, column, test in _sold_checks(state):
            mask = _known_filter(frame, mask, column, test, key, unknown)

    if has_diff(state):
        percent, missing = diff_percent(frame, state.get("diff_basis") or "original", sold)
        unknown["sold_diff_pct" if sold else "diff_pct"] = int((mask & missing).sum())
        mask &= pct_matches(percent, state)

    if state.get("school"):
        key = fold(state["school"])
        has = frame["school_list"].map(lambda schools: any(key in fold(s.get("name")) for s in schools))
        known = frame["school_list"].map(len) > 0
        unknown["school"] = int((mask & ~known).sum())
        mask &= has

    positions = [int(i) for i in np.flatnonzero(mask.to_numpy())]
    return Retrieved(positions=positions, searched=corpus.size, unknown_dropped={k: v for k, v in unknown.items() if v},
                     unresolved_areas=unresolved)
