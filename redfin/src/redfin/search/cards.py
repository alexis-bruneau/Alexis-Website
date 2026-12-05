"""Listing cards: the text the reranker reads for each candidate, rendered in code from silver columns (~450 tokens).

A card states facts from columns only; the description is the cleaned full text (clean.py), which is also what quotes
are checked against. Unknown values are written "not stated", never "no" (D32: None means not stated or unclear).
`ai_summary` / `ai_details` (Redfin's machine-written text) are never shown: they are not evidence.

`facts(row)` and `column_reason(row, state)` give the structured part of an answer, so prices, beds and scores in an
answer always come from the row, never from a model. `render_sold`, `facts_sold` and `column_reason_sold` are their
twins for a sold home (D48): sold price and date, the asking price when it sold and days to sell.
"""
import numpy as np
import pandas as pd

from redfin.analytics.active_filters import active_change
from redfin.search import text as words
from redfin.search.percent import has_diff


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


POOL_LABELS = {"private": ("private pool", "piscine privée"),
               "shared": ("shared pool (building or community)", "piscine partagée (immeuble ou quartier)"),
               "both": ("private and shared pools", "piscines privée et partagée")}


def _yes(value):
    """True for a True column value (also numpy's); None, NaN and False are not."""
    return value is not None and value == value and bool(value)


def pool_kind(row):
    """"private", "shared" (building or community only), "both", or None when the home has no known pool (D60)."""
    private, shared = _yes(row.get("pool")), _yes(row.get("shared_pool"))
    if private and shared:
        return "both"
    return "private" if private else "shared" if shared else None


def pool_text(row):
    """The card's pool value: always says whose pool it is, so a building pool never reads as a private one."""
    kind = pool_kind(row)
    if kind == "private":
        return "private"
    if kind == "both":
        return "private, and a shared (building or community) one"
    if kind == "shared":
        none_private = ", no private pool" if row.get("pool") is not None and row.get("pool") == False else ""  # noqa: E712
        return "shared (building or community)" + none_private
    return _tri(row.get("pool"))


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
    return "\n".join([
        f"{row.get('address') or 'Address not stated'} | MLS {row.get('mls')} | as of {row.get('page_day') or row.get('as_of')}",
        f"Asking {_money(row.get('list_price'))} | {_num(row.get('beds'))} bed | {_num(row.get('baths'))} bath | "
        f"{property_label(row)} | {_num(row.get('days_on_market'))} days on market | {price_history(row)}",
        *_home_lines(row)])


def _home_lines(row):
    """The lines about the home itself, the same on an active and a sold card."""
    lines = [
        f"Neighbourhood: {row.get('neighbourhood_name') or 'not stated'} | Tax {_money(row.get('tax_annual'))}/yr | "
        f"Condo/assoc. fee {_money(row.get('assoc_fee'))}/mo | Basement: {basement_text(row)} | "
        f"Garage: {_tri(row.get('has_garage'))} | Parking spaces: {_num(row.get('parking_total'))} | "
        f"Storeys: {_num(row.get('stories'))} | Fireplace: {_tri(row.get('has_fireplace'))} | Pool: {pool_text(row)}",
        f"Walk score {_num(row.get('walk_score'))} | Transit score {_num(row.get('transit_score'))} | "
        f"Nearest rail station {_km(row.get('nearest_rail_km'))} | Grocery {_km(row.get('nearest_grocery_km'))} | "
        f"Park {_km(row.get('nearest_park_km'))}",
        f"Nearby schools (distance only): {schools_text(row)}",
    ]
    if row.get("highlights"):
        lines.append("Listing tags: " + ", ".join(t.title() for t in row["highlights"][:12]))
    lines.append("Description: " + (row.get("clean_description") or "(no description on the page)"))
    return lines


def iso_day(value):
    """"2025-01-06" for a date or timestamp, None when unknown."""
    if value is None or pd.isna(value):
        return None
    return str(value)[:10]


def sold_day(row):
    """"Jan 6, 2025" or "not stated"."""
    day = iso_day(row.get("sold_date"))
    return words.day(day) if day else "not stated"


def signed_money(value):
    """"+$6,000", "−$4,900"; None when unknown."""
    v = finite(value)
    if v is None:
        return None
    return f"{'+' if v > 0 else '−' if v < 0 else ''}${abs(v):,.0f}"


def asking_at_sale(row):
    """The asking price when the home sold (sold price minus the difference), or None."""
    price, diff = finite(row.get("price")), finite(row.get("diff_last"))
    return None if price is None or diff is None else price - diff


def _asked(row):
    asking, diff = asking_at_sale(row), finite(row.get("diff_last"))
    if asking is None:
        return "asked not stated"
    out = f"asked {_money(asking)} ({signed_money(diff) if diff else 'sold at asking'})"
    original = finite(row.get("diff_original"))
    if original is not None and original != diff:          # the price was changed before it sold
        out += f", first asked {_money(finite(row.get('price')) - original)}"
    return out


def render_sold(row):
    """The card body for one sold home. Deterministic for a given row."""
    return "\n".join([
        f"{row.get('address') or 'Address not stated'} | MLS {row.get('mls')} | sold {sold_day(row)}",
        f"Sold {_money(row.get('price'))} on {sold_day(row)} | {_asked(row)} | {_num(row.get('days_on_market'))} days "
        f"to sell | {_num(row.get('beds'))} bed | {_num(row.get('baths'))} bath | {property_label(row)}",
        *_home_lines(row)])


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


def facts_sold(row):
    """The structured fields a sold answer shows for a home (JSON-friendly): every price and date from the columns."""
    return {
        "mls": str(row.get("mls")), "address": row.get("address"), "url": row.get("url"),
        "photo_blob": row.get("photo_blob") if isinstance(row.get("photo_blob"), str) else None,
        "sold_price": finite(row.get("price")), "sold_date": iso_day(row.get("sold_date")),
        "list_price_at_sale": asking_at_sale(row), "diff_vs_ask": finite(row.get("diff_last")),
        "diff_vs_original": finite(row.get("diff_original")), "beds": finite(row.get("beds")),
        "baths": finite(row.get("baths")), "property_type": property_label(row),
        "days_on_market": finite(row.get("days_on_market")), "neighbourhood": row.get("neighbourhood_name"),
        "latitude": finite(row.get("latitude")), "longitude": finite(row.get("longitude")), "as_of": row.get("as_of"),
    }


def price_change(row, basis, map="active"):
    """{"basis", "amount", "pct"}: the signed dollars and percent a percentage search compares, for one home, from the
    same columns and rules as the filter (retrieve.diff_percent); None when they cannot be computed."""
    if map == "sold":
        amount, pct = finite(row.get(f"diff_{basis}")), finite(row.get(f"diff_pct_{basis}"))
    else:
        columns = ("list_price", "original_price", "last_change_amount", "last_change_pct", "price_changes")
        amounts, pcts, _ = active_change(pd.DataFrame([{c: row.get(c) for c in columns}]), basis)
        amount, pct = finite(amounts.iloc[0]), finite(pcts.iloc[0])
    return None if amount is None or pct is None else {"basis": basis, "amount": amount, "pct": round(pct, 2)}


def change_words(change, map="active"):
    """"$60,000 (10.0%) under asking", "$20,000 (3.8%) below the first asking price"."""
    amount, pct, last = change["amount"], abs(change["pct"]), change["basis"] == "last"
    size = f"{_money(abs(amount))} ({pct:.1f}%)"
    if map == "sold":
        against = "asking" if last else "the first asking price"
        if not amount:
            return f"at {'the asking price' if last else against} (0.0%)"
        return f"{size} {'over' if amount > 0 else 'under'} {against}"
    if last:
        return f"{size} {'up' if amount > 0 else 'down'} at the last price change"
    if not amount:
        return "still at the first asking price (0.0%)"
    return f"{size} {'above' if amount > 0 else 'below'} the first asking price"


def _asked_for(row, state):
    """The parts of a column reason that name the home-attribute criteria the listing meets."""
    parts = []
    if state.get("pool") is True and (kind := pool_kind(row)):
        parts.append(POOL_LABELS[kind][0])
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
    return parts


def column_reason(row, state):
    """A reason built only from columns, naming the hard criteria the listing meets. Used when no soft wish was
    checked, or when the model's reason was dropped."""
    parts = [f"{_money(row.get('list_price'))}, {_num(row.get('beds'))} bed, {_num(row.get('baths'))} bath "
             f"{property_label(row).lower()}", *_asked_for(row, state)]
    if has_diff(state) and (change := price_change(row, state["diff_basis"], "active")):
        parts.append(change_words(change, "active"))
    dom = finite(row.get("days_on_market"))
    if dom is not None:
        parts.append("listed today" if dom == 0 else f"listed {dom:.0f} day{'s' if dom != 1 else ''} ago")
    return "; ".join(parts) + "."


def column_reason_sold(row, state):
    """column_reason for a sold home."""
    parts = [f"{_money(row.get('price'))}, {_num(row.get('beds'))} bed, {_num(row.get('baths'))} bath "
             f"{property_label(row).lower()}", f"sold {sold_day(row)}"]
    diff = finite(row.get("diff_last"))
    change = price_change(row, state["diff_basis"], "sold") if has_diff(state) else None
    if change:                             # the basis the visitor asked about, with its percentage
        parts.append(change_words(change, "sold"))
    elif diff is not None:
        parts.append("at the asking price" if not diff else
                     f"{_money(abs(diff))} {'over' if diff > 0 else 'under'} asking")
    dom = finite(row.get("days_on_market"))
    if dom is not None:
        parts.append(f"{dom:.0f} day{'s' if dom != 1 else ''} to sell")
    return "; ".join([*parts, *_asked_for(row, state)]) + "."
