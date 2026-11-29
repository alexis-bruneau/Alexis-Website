"""Listing cards: the text the reranker reads for each candidate, rendered in code from silver columns (~450 tokens).

A card states facts from columns only; the description is the cleaned full text (clean.py), which is also what quotes
are checked against. Unknown values are written "not stated", never "no" (D32: None means not stated or unclear).
`ai_summary` / `ai_details` (Redfin's machine-written text) are never shown: they are not evidence.

`facts(row)` and `column_reason(row, state)` give the structured part of an answer, so prices, beds and scores in an
answer always come from the row, never from a model.
"""
import numpy as np
import pandas as pd


def finite(value):
    """A float, or None for NaN / None / pandas NA / text."""
    try:
        if value is None or pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if np.isfinite(out) else None


def _money(value):
    v = finite(value)
    return f"${v:,.0f}" if v is not None else "not stated"


def _num(value, digits=0):
    v = finite(value)
    if v is None:
        return "not stated"
    return f"{v:.{digits}f}" if digits else f"{v:.0f}"


def _tri(value):
    return {True: "yes", False: "no"}.get(value, "not stated")


def _km(value):
    v = finite(value)
    return f"{v:.1f} km" if v is not None else "not stated"


def property_label(row):
    sub = row.get("sub_type")
    base = row.get("property_type_name") or "Home"
    return f"{base} ({sub})" if sub and sub == sub else str(base)


def price_history(row):
    changes = finite(row.get("price_changes")) or 0
    vs_orig = finite(row.get("price_vs_original"))
    if not changes:
        return "no price change"
    text = f"{changes:.0f} price change{'s' if changes != 1 else ''}"
    if vs_orig:
        text += f", {'down' if vs_orig < 0 else 'up'} {_money(abs(vs_orig))} from the original price"
    return text


def basement_text(row):
    if row.get("basement_finished") is True:
        return "finished"
    if row.get("basement_finished") is False:
        return "unfinished" if row.get("has_basement") is not False else "none"
    if row.get("has_basement") is False:
        return "none"
    return "not stated"


def schools_text(row, limit=3):
    schools = sorted(row.get("school_list") or [], key=lambda s: finite(s.get("km")) or 99)[:limit]
    return "; ".join(f"{s.get('name')} ({s.get('level')}, {_km(s.get('km'))})" for s in schools) or "not stated"


def render(row):
    """The card body for one listing (the reranker prefixes its position). Deterministic for a given row."""
    lines = [
        f"{row.get('address') or 'Address not stated'} | MLS {row.get('mls')} | as of {row.get('page_day') or row.get('as_of')}",
        f"Asking {_money(row.get('list_price'))} | {_num(row.get('beds'))} bed | {_num(row.get('baths'))} bath | "
        f"{property_label(row)} | {_num(row.get('days_on_market'))} days on market | {price_history(row)}",
        f"Neighbourhood: {row.get('neighbourhood_name') or 'not stated'} | Tax {_money(row.get('tax_annual'))}/yr | "
        f"Condo/assoc. fee {_money(row.get('assoc_fee'))}/mo | Basement: {basement_text(row)} | "
        f"Garage: {_tri(row.get('has_garage'))} | Parking spaces: {_num(row.get('parking_total'))} | "
        f"Storeys: {_num(row.get('stories'))} | Fireplace: {_tri(row.get('has_fireplace'))} | Pool: {_tri(row.get('pool'))}",
        f"Walk score {_num(row.get('walk_score'))} | Transit score {_num(row.get('transit_score'))} | "
        f"Nearest rail station {_km(row.get('nearest_rail_km'))} | Grocery {_km(row.get('nearest_grocery_km'))} | "
        f"Park {_km(row.get('nearest_park_km'))}",
        f"Nearby schools (distance only): {schools_text(row)}",
    ]
    if row.get("highlights"):
        lines.append("Listing tags: " + ", ".join(t.title() for t in row["highlights"][:12]))
    lines.append("Description: " + (row.get("clean_description") or "(no description on the page)"))
    return "\n".join(lines)


def facts(row):
    """The structured fields an answer shows for a listing (JSON-friendly)."""
    return {
        "mls": str(row.get("mls")), "address": row.get("address"), "url": row.get("url"),
        "photo_blob": row.get("photo_blob") if isinstance(row.get("photo_blob"), str) else None,
        "list_price": finite(row.get("list_price")), "beds": finite(row.get("beds")), "baths": finite(row.get("baths")),
        "property_type": property_label(row), "days_on_market": finite(row.get("days_on_market")),
        "neighbourhood": row.get("neighbourhood_name"), "latitude": finite(row.get("latitude")),
        "longitude": finite(row.get("longitude")), "as_of": row.get("page_day") or row.get("as_of"),
    }


def column_reason(row, state):
    """A reason built only from columns, naming the hard criteria the listing meets. Used when no soft wish was
    checked, or when the model's reason was dropped."""
    parts = [f"{_money(row.get('list_price'))}, {_num(row.get('beds'))} bed, {_num(row.get('baths'))} bath "
             f"{property_label(row).lower()}"]
    if state.get("garage") is True:
        parts.append("garage")
    if state.get("basement_finished") is True:
        parts.append("finished basement")
    if state.get("min_parking"):
        parts.append(f"{_num(row.get('parking_total'))} parking spaces")
    if state.get("max_rail_km") is not None:
        parts.append(f"rail station {_km(row.get('nearest_rail_km'))} away")
    if state.get("min_walk_score") is not None:
        parts.append(f"walk score {_num(row.get('walk_score'))}")
    if state.get("min_transit_score") is not None:
        parts.append(f"transit score {_num(row.get('transit_score'))}")
    if state.get("max_tax") is not None:
        parts.append(f"tax {_money(row.get('tax_annual'))}/yr")
    dom = finite(row.get("days_on_market"))
    if dom is not None:
        parts.append("listed today" if dom == 0 else f"listed {dom:.0f} day{'s' if dom != 1 else ''} ago")
    return "; ".join(parts) + "."
