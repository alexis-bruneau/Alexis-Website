"""Hard filters over the corpus: the map's filters first (analytics.active_filters, so the chat and the map agree), then
the D32 fields the map does not have.

D32 tri-state: a filter on a field that can be None ("not stated or unclear": garage, basement, fireplace, pool, rail
distance, scores, tax, parking, storeys) keeps only rows where the value is known and passes. The rows it drops ONLY
because the value is unknown are counted per filter, so the answer can say "12 listings don't state a garage".

Areas are names the visitor typed, matched (accent- and case-insensitive substring) against the City of Ottawa
neighbourhood (ONS), Redfin's neighbourhood and the city of each listing. `area_buffer_deg` > 0 widens a matched area to
the listings within that distance of its neighbourhoods' polygons (relax.py).
"""
import unicodedata
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import shapely

from redfin.analytics.active_filters import apply_active_filters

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
    if state.get("areas"):
        area, unresolved = _area_mask(frame, corpus, state["areas"], area_buffer_deg)
        mask &= area

    unknown = {}
    checks = [
        ("garage", "has_garage", lambda want: (lambda v: bool(v) == want)),
        ("basement_finished", "basement_finished", lambda want: (lambda v: bool(v) == want)),
        ("pool", "pool", lambda want: (lambda v: bool(v) == want)),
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

    if state.get("school"):
        key = fold(state["school"])
        has = frame["school_list"].map(lambda schools: any(key in fold(s.get("name")) for s in schools))
        known = frame["school_list"].map(len) > 0
        unknown["school"] = int((mask & ~known).sum())
        mask &= has

    positions = [int(i) for i in np.flatnonzero(mask.to_numpy())]
    return Retrieved(positions=positions, searched=corpus.size, unknown_dropped={k: v for k, v in unknown.items() if v},
                     unresolved_areas=unresolved)
