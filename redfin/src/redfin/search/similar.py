"""Which recent sales are most like one home for sale ("Sold nearby", D38). Pure: no model, no clock, no Flask.

`pick_similar(sold, home)` is the one function behind the chat's offer line, the block it opens and the typed question
"what did similar homes sell for?", so the offer never promises more than the block holds.

Tiers, in order (the property group, analytics.property_types, is a hard filter in all of them):
    1  condos only: the same building (the address without its unit matches, or within 25 m)
    2  within 500 m
    3  the same City of Ottawa neighbourhood, bedrooms within 1
    4  within 3 km, bedrooms within 1; only in the widened window
Window: the 6 months ending on the latest sale in the data (not today's date), widened to 12 months when fewer than 3
sales match. Within a tier: distance, then bedroom and bathroom difference, then the age of the sale. Nothing else is ever
added to fill the list.

A matching address counts as the same building only within 300 m: two Ottawa areas can share a street address.
"""
import math
import re
import unicodedata

import numpy as np
import pandas as pd

from redfin.analytics.property_types import CONDO, OTHER, property_group

SAME_BUILDING_M = 25         # closer than this is the same building whatever the address says
SAME_KEY_M = 300             # the same address text farther apart than this is another building
NEAR_M = 500
STREET_M = 1000              # "Same street" is said only this close (street names repeat across the city)
WIDE_M = 3000
MONTHS, WIDE_MONTHS = 6, 12
ENOUGH = 3                   # fewer matches than this in MONTHS widens the window
SHOWN = 3
MAX_PCT_OFF = 50             # as the sold map (app/main.py): a sale further from asking than this is bad data

# ---------------- building and street keys ---------------------------------------------------------------------------

_UNIT_WORD = r"(?:unit|apt|apartment|suite|ste|penthouse|ph)"
_UNIT_ID = r"[a-z0-9]+(?:\s*[/&]\s*[a-z0-9]+)*"
# "Unit 1203 90 X St", "#1203-90 X St", "PH 4 - 375 X St"
_LEADING_UNIT = re.compile(rf"^(?:{_UNIT_WORD}\b\s*#?|#)\s*{_UNIT_ID}\s*(?:-|\s)\s*(?=\d)")
# "90 X St #1203", "90 X St Unit 2F", "320 X St Ph 804", "22 X Ave Unit A/B"
_TRAILING_UNIT = re.compile(rf"(?:\s*#|\s+{_UNIT_WORD}\b\s*#?)\s*{_UNIT_ID}(?:\s*-\s*[a-z0-9]+)?\s*$")
# "1203-90 X St", "38 - 1520 X Dr", "PH4-375 X St"
_UNIT_CIVIC = re.compile(r"^([a-z]{0,2}\d+[a-z]?)\s*-\s*(\d+[a-z]?)\s+(.+)$")
_CIVIC = re.compile(r"^(\d+[a-z]?)\s+(.+)$")
_SUFFIXES = {"street": "st", "avenue": "ave", "road": "rd", "drive": "dr", "crescent": "cres", "boulevard": "blvd",
             "private": "pvt", "court": "crt", "place": "pl", "terrace": "terr", "circle": "cir"}
_RANGE_SPAN = 20             # "374-378 X St" is one property's civic range; "16-50 X Rd" is unit 16 of number 50


def split_address(address):
    """(civic number, street) with any unit removed, lower-case and without accents, or None when the text has no civic
    number. A civic range ("350-352 Gilmour St") stays whole."""
    if not isinstance(address, str):
        return None
    text = unicodedata.normalize("NFKD", address).encode("ascii", "ignore").decode().lower()
    text = " ".join(text.replace(".", "").replace(",", " ").split())
    text = _LEADING_UNIT.sub("", text)
    text = _TRAILING_UNIT.sub("", text).strip()
    civic = street = None
    if found := _UNIT_CIVIC.match(text):
        first, second, street = found.groups()
        ranged = first.isdigit() and second.isdigit() and abs(int(first) - int(second)) <= _RANGE_SPAN
        civic = f"{first}-{second}" if ranged else second
    elif found := _CIVIC.match(text):
        civic, street = found.groups()
    if not civic:
        return None
    return civic, " ".join(_SUFFIXES.get(word, word) for word in street.split())


def building_key(address):
    """The address without its unit ("1203-90 X St", "90 X St #1203" and "Unit 1203 90 X St" -> "90 x st"), or None."""
    parts = split_address(address)
    return f"{parts[0]} {parts[1]}" if parts else None


def street_key(address):
    parts = split_address(address)
    return parts[1] if parts else None


# ---------------- selection -------------------------------------------------------------------------------------------

def _number(value):
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def distances_m(frame, latitude, longitude):
    """Metres from a point to every row (the same haversine and radius as the maps)."""
    lat1, lng1 = math.radians(latitude), math.radians(longitude)
    lat2 = np.radians(frame["latitude"].astype("float64").to_numpy())
    lng2 = np.radians(frame["longitude"].astype("float64").to_numpy())
    a = np.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * np.cos(lat2) * np.sin((lng2 - lng1) / 2) ** 2
    return 6371000 * 2 * np.arcsin(np.sqrt(a))


def latest_sale(sold):
    """The day every window ends on: the newest sale in the data, or None."""
    if sold is None or sold.empty:
        return None
    day = sold["sold_date"].max()
    return None if pd.isna(day) else day.normalize()


def window_start(end, months):
    """The first day of the `months` months ending on `end`, as the sold map counts them."""
    return end - pd.DateOffset(months=months) + pd.Timedelta(days=1)


def pct_of_asking(price, diff_last):
    """Sold price as a percentage of the final asking price, or None when unknown or implausible."""
    price, diff = _number(price), _number(diff_last)
    if price is None or diff is None or price - diff <= 0:
        return None
    asking = price - diff
    return price / asking * 100 if abs(diff / asking * 100) <= MAX_PCT_OFF else None


def home_of(row):
    """The fields pick_similar needs from a row of the active corpus."""
    return {"mls": str(row.get("mls")), "address": row.get("address"), "latitude": _number(row.get("latitude")),
            "longitude": _number(row.get("longitude")), "beds": _number(row.get("beds")),
            "baths": _number(row.get("baths")), "group": property_group(row.get("property_type_name")),
            "neighbourhood_id": int(_number(row.get("neighbourhood_id")) or 0),
            "neighbourhood": row.get("neighbourhood_name")}


def _empty(reason, end=None):
    return {"rows": [], "matches": [], "widened": reason == "no_match", "months": WIDE_MONTHS, "start": None,
            "end": end, "why_none": reason, "area": None}


def pick_similar(sold, home, limit=SHOWN):
    """The sales most like `home` (see home_of). Returns
    {"rows": the best `limit`, "matches": every match ranked, "widened", "months", "start", "end",
     "why_none": None | "no_data" | "no_location" | "other_type" | "no_match",
     "area": the circle and dates that show the surroundings on the sold map, with their sale count}."""
    end = latest_sale(sold)
    if end is None:
        return _empty("no_data")
    if home.get("latitude") is None or home.get("longitude") is None:
        return _empty("no_location", end)
    group = home.get("group")
    if group in (None, OTHER):       # land, mobile homes and unknown types are not alike enough to compare
        return _empty("other_type", end)

    frame = sold[sold["latitude"].notna() & sold["longitude"].notna() & sold["sold_date"].notna()
                 & (sold["group"] == group)]
    frame = frame[(frame["sold_date"] <= end + pd.Timedelta(days=1))
                  & (frame["sold_date"] >= window_start(end, WIDE_MONTHS))]
    frame = frame.assign(distance=distances_m(frame, home["latitude"], home["longitude"]))
    cand = frame[(frame["price"] > 0)]
    if home.get("mls") and "mls" in cand:
        cand = cand[cand["mls"].astype(str) != str(home["mls"])]     # a stale snapshot: the home itself already sold

    key = building_key(home.get("address"))
    keys = (cand["building_key"] if "building_key" in cand
            else cand["address"].map(building_key) if "address" in cand else pd.Series(None, index=cand.index))
    same_key = (keys == key) if key else pd.Series(False, index=cand.index)
    distance = cand["distance"]
    building = ((same_key & (distance <= SAME_KEY_M)) | (distance <= SAME_BUILDING_M)) if group == CONDO \
        else pd.Series(False, index=cand.index)
    beds = home.get("beds")
    close_beds = ((cand["beds"] - beds).abs() <= 1) if beds is not None else pd.Series(False, index=cand.index)
    nid = home.get("neighbourhood_id") or 0
    same_area = (cand["neighbourhood_id"] == nid) & close_beds if nid else pd.Series(False, index=cand.index)
    tier = np.select([building, distance <= NEAR_M, same_area, (distance <= WIDE_M) & close_beds], [1, 2, 3, 4], 0)
    cand = cand.assign(tier=tier, same_key=same_key)

    for months in (MONTHS, WIDE_MONTHS):
        start = window_start(end, months)
        found = cand[(cand["sold_date"] >= start) & (cand["tier"] > 0)
                     & (cand["tier"] <= (3 if months == MONTHS else 4))]
        ranked = _rank(found, home, end)
        if len(ranked) >= ENOUGH:
            break
    widened = months == WIDE_MONTHS
    rows = ranked[:limit]
    out = {"rows": rows, "matches": ranked, "widened": widened, "months": months, "start": start, "end": end,
           "why_none": None if rows else "no_match", "area": None}
    if rows:
        radius = max(NEAR_M, math.ceil(max(r["distance_m"] for r in rows) / 100) * 100)
        # counted as the sold map counts it (every sale of this type in the circle and period), so "All N" is what it shows
        inside = frame[(frame["distance"] <= radius) & (frame["sold_date"] >= start)]
        out["area"] = {"latitude": home["latitude"], "longitude": home["longitude"], "radius_km": radius / 1000,
                       "group": group, "start": start, "end": end, "total": int(len(inside))}
    return out


def _rank(found, home, end):
    """Matching rows as dicts, best first, the same sale listed twice kept once."""
    def gap(value, mine):
        value = _number(value)
        return abs(value - mine) if value is not None and mine is not None else 99.0

    street = street_key(home.get("address"))
    rows = []
    for record in found.to_dict("records"):
        distance, tier = float(record["distance"]), int(record["tier"])
        address = record.get("address") if isinstance(record.get("address"), str) else None
        if tier == 1:
            why = "building"
        elif record.get("same_key") and distance <= SAME_BUILDING_M:
            why = "address"
        elif street and street_key(address) == street and distance <= STREET_M:
            why = "street"
        else:
            why = "distance"
        beds, baths = _number(record.get("beds")), _number(record.get("baths"))
        order = (tier, 0 if tier == 1 else round(distance / 10),
                 gap(beds, home.get("beds")) + gap(baths, home.get("baths")), (end - record["sold_date"]).days,
                 str(record.get("mls")))
        rows.append((order, {
            "price": float(record["price"]), "pct_of_asking": pct_of_asking(record["price"], record.get("diff_last")),
            "sold_date": record["sold_date"].date().isoformat(), "address": address, "beds": beds, "baths": baths,
            "distance_m": distance, "tier": tier, "why": why, "latitude": float(record["latitude"]),
            "longitude": float(record["longitude"])}))
    seen, out = set(), []
    for _, row in sorted(rows, key=lambda pair: pair[0]):
        sale = (str(row["address"]).lower(), row["sold_date"], row["price"])
        if sale not in seen:
            seen.add(sale)
            out.append(row)
    return out
