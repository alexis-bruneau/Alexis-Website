#!/usr/bin/env python3
"""TRANSFORM: listing details that bronze pages already hold but silver dropped. Never contacts redfin.ca. (D32)

A detail page (sold or active) embeds Redfin's API cache: `root.__reactServerState.InitialContext = {...}`, whose
["ReactServerAgent.cache"]["dataCache"] maps an API path (with its query string) to {"res": {"text": "{}&&{...}"}}.
`page_payloads` decodes it into {path without query: payload}; `extract` turns those payloads into plain sections that both
page kinds share, and the row builders below turn sections into silver rows. One extractor serves the listing search
(LISTING_AGENT.md) and the price model (P8 on feature/ml-price-estimator), so training and serving read the same fields.

Everything above `main` is pure: no clock, no network, no Azure. Never stored: agent/broker names or contacts, virtual-tour
HTML, MoreInformationLink, user or session fields (the raw pages carry the signed-in account's identifiers, D31).
`ai_summary` and `ai_details` are written by Redfin's model, not by the listing agent: store them, never use them as evidence.

The command below writes the SOLD tables (modelled on transform.text: same page-selection rule, the newest bronze page wins):
    <prefix>/listing_features.parquet    key (property_id, MLS)
    <prefix>/property_location.parquet   key property_id, from sold AND active pages (the newest page of a property wins)
The active tables are written by transform.active from the pages it already reads.

    python -m redfin.transform.details --limit 300               # quick trial into silver_v2/ (300 newest sold + 300 active pages)
    python -m redfin.transform.details                           # full rebuild into silver_v2/
    python -m redfin.transform.details --incremental --out-prefix silver   # daily, once the silver_v2 comparison is accepted
"""
import argparse
import html as html_lib
import json
import math
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

from redfin import runstats
from redfin.storage import azure_store as store
from redfin.transform import parsing

# ---------------- payloads ------------------------------------------------------------------------------------------

_MARKER = re.compile(r"root\.__reactServerState\.InitialContext\s*=\s*")
_PREFIX = "{}&&"

BELOW_THE_FOLD = ("/stingray/api/v1/home/details/belowTheFold", "/stingray/api/home/details/belowTheFold")  # new, old pages
MAIN_HOUSE = "/stingray/api/home/details/mainHouseInfoPanelInfo"
AROUND = "/stingray/api/home/details/aroundThisHomeSectionInfo"
SCHOOLS = "/stingray/api/v1/home/details/belowTheFold/schoolsAndDistrictsInfo"   # older pages nest it in belowTheFold
HIGHLIGHT_TAGS = "/stingray/api/v1/home/details/belowTheFold/homeHighlightTagsInfo"
AI_SUMMARY = "/stingray/api/home/details/aiSummary"
AI_DETAILS = "/stingray/api/v1/home/details/belowTheFold/aiPropertyDetailsInfo"
INITIAL_INFO = "/stingray/api/home/details/initialInfo"

MACHINE_WRITTEN = ("ai_summary", "ai_details")   # Redfin's own model wrote these: never evidence
MILE_KM = 1.609344
RAIL_ROUTE = "rail"
POI_GROCERY, POI_PARK = 7, 9                   # pointOfInterestList categories[].redfinCategory
MASKED = {"", "�", "—", "-", "–"}         # what Redfin shows where a value is hidden
# Amenity entries that are never stored: agent/broker details, links, tour HTML. Matched on referenceName or amenityName.
_DROP_ENTRY = re.compile(r"AGENT|BROKER|OFFICE|PHONE|EMAIL|CONTACT|MORE_?INFORMATION|VIRTUAL_?TOUR|LISTING_?URL", re.I)
_HTML_OR_URL = re.compile(r"<[a-z/!]|https?://|www\.", re.I)
_PUBLIC_FACTS = "Public facts"                  # public-record block: masked on 100% of pages (sqft, year built)


def page_payloads(html):
    """{API path without its query string: payload} from the embedded cache, or {} when the page has none. The first
    entry wins when two keys share a path. An entry whose text is not JSON is skipped. Pure."""
    m = _MARKER.search(html or "")
    if not m:
        return {}
    try:
        ctx, _ = json.JSONDecoder().raw_decode(html, m.end())
        cache = ctx["ReactServerAgent.cache"]["dataCache"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return {}
    out = {}
    for key, entry in cache.items():
        path = key.split("?", 1)[0]
        if path in out or not isinstance(entry, dict):
            continue
        text = (entry.get("res") or {}).get("text") or ""
        if text.startswith(_PREFIX):
            text = text[len(_PREFIX):]
        try:
            body = json.loads(text)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(body, dict) and body.get("payload") is not None:
            out[path] = body["payload"]
    return out


# ---------------- sections ------------------------------------------------------------------------------------------

def _clean_value(v):
    if not isinstance(v, str):
        v = "" if v is None else str(v)
    v = " ".join(html_lib.unescape(v).split())
    return None if v in MASKED or _HTML_OR_URL.search(v) else v


def _amenities(btf):
    """[{super_group, group, ref, label, values}] of every amenity entry with at least one usable value."""
    out = []
    for sg in ((btf or {}).get("amenitiesInfo") or {}).get("superGroups") or []:
        if sg.get("titleString") == _PUBLIC_FACTS:
            continue
        for group in sg.get("amenityGroups") or []:
            for e in group.get("amenityEntries") or []:
                ref, label = e.get("referenceName") or "", e.get("amenityName") or ""
                if _DROP_ENTRY.search(ref) or _DROP_ENTRY.search(label):
                    continue
                values = [c for c in (_clean_value(v) for v in e.get("amenityValues") or []) if c]
                if values and (ref or label):
                    out.append({"super_group": sg.get("titleString"), "group": group.get("groupTitle"),
                                "ref": ref or None, "label": label or ref, "values": values})
    return out


def _school(s):
    level = [lv for lv in ("elementary", "middle", "high") if s.get(lv)]
    return {"name": _clean_value(s.get("name")), "grades": _clean_value(s.get("gradeRanges")),
            "km": _km(s.get("distanceInMiles")), "level": ",".join(level) or None,
            "type": _clean_value(s.get("institutionType"))}


def _km(miles):
    try:
        return round(float(miles) * MILE_KM, 3)
    except (TypeError, ValueError):
        return None


def extract(html):
    """Plain sections of a detail page, shared by sold and active pages. Missing payloads give empty sections. Pure.

    amenities       [{super_group, group, ref, label, values}]
    listing_info    {beds, baths, num_stories, lot_sqft} (belowTheFold publicRecordsInfo.latestListingInfo)
    remarks         full agent description, or None
    scores          {walk, transit, bike} (None when absent)
    stops           [{lat, lon, name, rail (bool), routes}]
    pois            [{categories (set of redfinCategory codes), km}]  a capped list: absence is not proof of none nearby
    schools         [{name, grades, km, level, type}]
    highlight_tags  [str]
    ai_summary, ai_details   Redfin machine-written text, or None
    property_id, latitude, longitude   from initialInfo (None when absent)"""
    p = page_payloads(html)
    btf = next((p[k] for k in BELOW_THE_FOLD if isinstance(p.get(k), dict)), {})
    info = ((btf.get("publicRecordsInfo") or {}).get("latestListingInfo")) or {}
    main = (p.get(MAIN_HOUSE) or {}).get("mainHouseInfo") or {}
    remarks = " ".join(" ".join(r.get("marketingRemark") or "" for r in main.get("marketingRemarks") or []
                                if isinstance(r, dict)).split()) or None
    around = p.get(AROUND) or {}
    walk = around.get("walkScoreData") or {}

    def score(name):
        v = (walk.get(name) or {}).get("value")
        return float(v) if isinstance(v, (int, float)) else None

    stops = []
    for s in ((around.get("transitData") or {}).get("stops")) or []:
        routes = s.get("routes") or []
        stops.append({"lat": s.get("latitude"), "lon": s.get("longitude"), "name": _clean_value(s.get("stopName")),
                      "rail": any((r.get("routeCategory") or "").lower() == RAIL_ROUTE for r in routes),
                      "routes": sorted({r.get("shortName") for r in routes if r.get("shortName")})})
    pois = [{"categories": {c.get("redfinCategory") for c in poi.get("categories") or []}, "km": _km(poi.get("distance"))}
            for poi in around.get("pointOfInterestList") or []]
    schools_payload = p.get(SCHOOLS) or btf.get("schoolsAndDistrictsInfo") or {}
    tags = p.get(HIGHLIGHT_TAGS)
    tags = [t for t in (_clean_value(x) for x in tags) if t] if isinstance(tags, list) else []
    ai_summary = (p.get(AI_SUMMARY) or {}).get("aiSummary")
    ai_details = (p.get(AI_DETAILS) or {}).get("content")
    initial = p.get(INITIAL_INFO) or {}
    lat_long = initial.get("latLong") or {}
    return {
        "amenities": _amenities(btf),
        "listing_info": {"beds": info.get("beds"), "baths": info.get("baths"), "num_stories": info.get("numStories"),
                         "lot_sqft": info.get("lotSqFt")},
        "remarks": remarks,
        "scores": {"walk": score("walkScore"), "transit": score("transitScore"), "bike": score("bikeScore")},
        "stops": stops,
        "pois": pois,
        "schools": [_school(s) for s in schools_payload.get("servingThisHomeSchools") or [] if isinstance(s, dict)],
        "highlight_tags": tags,
        "ai_summary": ai_summary if isinstance(ai_summary, str) and ai_summary.strip() else None,
        "ai_details": ai_details if isinstance(ai_details, str) and ai_details.strip() else None,
        "property_id": str(initial["propertyId"]) if initial.get("propertyId") else None,
        "latitude": lat_long.get("latitude"),
        "longitude": lat_long.get("longitude"),
    }


# ---------------- value parsing -------------------------------------------------------------------------------------

_NUMBER = re.compile(r"-?\d+(?:\.\d+)?")
_DIMS = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*[x×]\s*(\d+(?:\.\d+)?)\s*$", re.I)
SQFT_PER = {"square feet": 1.0, "acres": 43560.0, "square meters": 10.7639104, "square metres": 10.7639104,
            "hectares": 107639.104}


def parse_number(raw):
    """'$3,918.05' -> 3918.05, '2' -> 2.0; None unless the whole value is one number (after $ , and spaces). Pure."""
    if raw is None:
        return None
    s = re.sub(r"[$,\s]", "", str(raw))
    return float(s) if _NUMBER.fullmatch(s) else None


def parse_dims(raw):
    """'50.0 x 100.0' -> (50.0, 100.0); None when it is not two positive numbers. Pure."""
    m = _DIMS.match(raw or "")
    if not m:
        return None
    a, b = float(m.group(1)), float(m.group(2))
    return (a, b) if a > 0 and b > 0 else None


def basement_finished(values):
    """Basement Details values -> True (finished), False (unfinished, or no basement), None (not said, or only partly
    finished). Pure. 'Full' and 'Partial' describe size, not finish."""
    v = {x.strip().lower() for x in values or []}
    if not v:
        return None
    if v & {"finished", "fully finished"}:
        return True
    if v & {"unfinished", "none", "no basement"}:
        return False
    return None


def lot_area(units_raw, area_raw, acres_raw, dims, listing_lot_sqft):
    """(area in square feet, source) or (None, None). Pure; never guesses a unit.
    Order: Lot Size Area with its unit > Lot Size Acres > width x depth in feet > Redfin's latestListingInfo.lotSqFt.
    lotSqFt is width x depth whatever the unit, so it is used only when the unit is one whose dimensions are feet."""
    units = _units(units_raw)
    area = parse_number(area_raw)
    if area and units in SQFT_PER:
        return round(area * SQFT_PER[units], 1), "area"
    acres = parse_number(acres_raw)
    if acres:
        return round(acres * 43560.0, 1), "acres"
    if dims:
        return round(dims[0] * dims[1], 1), "dimensions"
    if units in FEET_DIM_UNITS and isinstance(listing_lot_sqft, (int, float)) and listing_lot_sqft > 0:
        return float(listing_lot_sqft), "listing_info"
    return None, None


def lot_dims_ft(dims_raw, units_raw):
    """Lot Size Dimensions -> (width ft, depth ft) or (None, None). Checked on 200 active pages (D32): with no unit,
    'Square Feet' or 'Acres' (the unit of Lot Size Area) the dimensions are feet (50 x 110 with 0.126 acres). With
    'Square Meters' some are metres (9.14 x 27 on a detached home) and some look like feet, so they are left out."""
    dims = parse_dims(dims_raw)
    return dims if dims and _units(units_raw) in FEET_DIM_UNITS else (None, None)


FEET_DIM_UNITS = {"", "square feet", "feet", "acres"}


def _units(raw):
    return (raw or "").strip().lower()


# ---------------- rows ----------------------------------------------------------------------------------------------

# Feature column -> referenceName it is read from (the stable code; the display label can change).
TEXT_FIELDS = {
    "sub_type": "RAW_MLS_PROPERTY_SUB_TYPE", "basement_raw": "BASEMENT", "heating": "HEATING", "cooling": "COOLING",
    "direction_faces": "DIRECTION_FACES", "construction": "CONSTRUCTION_MATERIALS", "roof": "ROOF",
    "water_source": "WATER_SOURCE", "sewer": "SEWER", "pool_raw": "POOL_FEATURES", "pets_allowed": "PETS_ALLOWED",
    "zoning": "ZONING", "parking_features": "PARKING_FEATURES", "lot_dims_raw": "LOT_SIZE_DIMENSIONS",
    "lot_units_raw": "LOT_SIZE_UNITS", "lot_area_raw": "LOT_SIZE_AREA",
}
NUMBER_FIELDS = {  # column -> (referenceName, raw column kept next to it)
    "tax_annual": ("TAX_ANNUAL_AMOUNT", "tax_annual_raw"), "assoc_fee": ("ASSOCIATION_FEE", "assoc_fee_raw"),
    "parking_total": ("PARKING_TOTAL", "parking_total_raw"), "covered_spaces": ("COVERED_SPACES", "covered_spaces_raw"),
    "stories": ("STORIES_TOTAL", "stories_raw"), "fireplaces": ("FIREPLACES_TOTAL", "fireplaces_raw"),
}
FEATURE_COLUMNS = (list(TEXT_FIELDS) + [c for pair in NUMBER_FIELDS.items() for c in (pair[0], pair[1][1])] + [
    "basement_finished", "has_basement", "has_garage", "has_fireplace", "pool", "shared_pool", "lot_width_ft",
    "lot_depth_ft",
    "lot_area_sqft", "lot_area_source", "parking_total_source", "stories_source"])


def _by_ref(sections):
    """{referenceName (or label when it has none): [values]}; the first entry of a name wins."""
    out = {}
    for a in sections["amenities"]:
        out.setdefault(a["ref"] or a["label"], a["values"])
    return out


def _flag(by_ref, ref):
    """True when a *_YN flag is on the page; None otherwise (Redfin leaves a flag out when it is false or unknown)."""
    return True if by_ref.get(ref) else None


_SHARED_WORDS = ("community", "shared")          # Pool Features values that mean the pool is not the home's own
_POOL_WORD = re.compile(r"\bpool\b(?! table)", re.I)
# Entries whose values name what the building or the community offers. Older pages use BLDG_AMEN<n>_OUT.
_AMENITY_REFS = ("ASSOCIATION_AMENITIES", "COMMUNITY_FEATURES")
_AMENITY_PREFIX = "BLDG_AMEN"


def pool_flag(values):
    """Pool Features -> True (a private pool), False ('None'), None (not said, or a shared/community pool)."""
    v = {x.strip().lower() for x in values or []}
    if not v:
        return None
    if any(w in x for x in v for w in _SHARED_WORDS):
        return None                # "Community; In Ground" is the community's in-ground pool, not the home's
    if v <= {"none"}:
        return False
    return True


def pool_flags(by_ref, sub_type=None, assoc_fee=None):
    """(pool, shared_pool) of one page (D60). `pool` is a private pool: True / False / None (not said). `shared_pool` is a
    building or community pool: True / None (pages never state that there is none). Descriptions are never read. Pure.

    Pool Features on a condo name the building's pool ("Indoor; Outdoor Pool"). POOL_YN ("Has Pool") with no Pool
    Features does not say whose: it is the building's on a condo or a home with an association fee, else the home's own,
    unless the amenities already name a shared pool (then it adds nothing)."""
    values = {x.strip().lower() for x in by_ref.get("POOL_FEATURES") or []}
    kind = (sub_type or "").lower()
    condo = kind.startswith("condo") or (not kind and assoc_fee is not None)
    shared = any(w in x for x in values for w in _SHARED_WORDS) or any(
        _POOL_WORD.search(v) for ref, vals in by_ref.items()
        if ref in _AMENITY_REFS or ref.startswith(_AMENITY_PREFIX) for v in vals)
    private = pool_flag(values)
    if private and condo:
        private, shared = None, True
    if not values and by_ref.get("POOL_YN") and not shared:
        if condo or assoc_fee is not None:
            shared = True
        else:
            private = True
    return private, True if shared else None


def features_row(sections, census_home=None):
    """Typed features of one page. Detail page wins; the census fills parking and stories only when the page lacks them.
    The raw text sits next to every parsed number. Pure."""
    by_ref = _by_ref(sections)
    joined = {ref: "; ".join(vals) for ref, vals in by_ref.items()}
    row = {col: joined.get(ref) for col, ref in TEXT_FIELDS.items()}
    for col, (ref, raw_col) in NUMBER_FIELDS.items():
        raw = by_ref.get(ref, [None])[0]
        row[raw_col], row[col] = raw, parse_number(raw)
    basement = by_ref.get("BASEMENT")
    row["basement_finished"] = basement_finished(basement)
    row["has_basement"] = (False if basement and {b.lower() for b in basement} <= {"none", "no basement"}
                           else True if basement or by_ref.get("BASEMENT_YN") else None)
    garage_words = " ".join(by_ref.get("PARKING_FEATURES", []) + by_ref.get("GARAGE_TYPE", [])).lower()
    row["has_garage"] = True if by_ref.get("GARAGE_YN") or by_ref.get("ATTACHED_GARAGE_YN") or "garage" in garage_words else None
    row["has_fireplace"] = True if by_ref.get("FIREPLACE_YN") or (row["fireplaces"] or 0) > 0 else None
    row["pool"], row["shared_pool"] = pool_flags(by_ref, row["sub_type"], row["assoc_fee"])
    info = sections["listing_info"]
    width, depth = lot_dims_ft(row["lot_dims_raw"], row["lot_units_raw"])
    row["lot_width_ft"], row["lot_depth_ft"] = width, depth
    row["lot_area_sqft"], row["lot_area_source"] = lot_area(
        row["lot_units_raw"], row["lot_area_raw"], joined.get("LOT_SIZE_ACRES"),
        (width, depth) if width else None, info.get("lot_sqft"))

    census_home = census_home or {}
    row["parking_total_source"] = "page" if row["parking_total"] is not None else None
    if row["parking_total"] is None and isinstance(census_home.get("skParkingSpaces"), (int, float)):
        row["parking_total"], row["parking_total_source"] = float(census_home["skParkingSpaces"]), "census"
    row["stories_source"] = "page" if row["stories"] is not None else None
    if row["stories"] is None and isinstance(info.get("num_stories"), (int, float)):
        row["stories"], row["stories_source"] = float(info["num_stories"]), "listing_info"
    if row["stories"] is None and isinstance(census_home.get("stories"), (int, float)):
        row["stories"], row["stories_source"] = float(census_home["stories"]), "census"
    return {c: row[c] for c in FEATURE_COLUMNS}


def attribute_rows(sections):
    """Every amenity entry, one row per value: {super_group, group, ref, label, value_raw, value_num}. Pure."""
    return [{"super_group": a["super_group"], "group": a["group"], "ref": a["ref"], "label": a["label"],
             "value_raw": v, "value_num": parse_number(v)}
            for a in sections["amenities"] for v in a["values"]]


def _str_list(items):
    return [s for s in (_clean_value(x) for x in items or []) if s]


def key_facts(census_home):
    facts = sorted((f for f in (census_home or {}).get("keyFacts") or [] if isinstance(f, dict)),
                   key=lambda f: f.get("rank") if isinstance(f.get("rank"), int) else 99)
    return _str_list(f.get("description") for f in facts)


def text_row(sections, census_home=None):
    """{description, is_preview, highlight_tags, key_facts, listing_tags, ai_summary, ai_details}. The full description
    comes from the page; without one the census preview (capped by Redfin at ~700 characters) stands in, is_preview=True."""
    census_home = census_home or {}
    preview = _clean_value(census_home.get("listingRemarks"))
    description = sections["remarks"] or preview
    return {"description": description, "is_preview": None if not description else not sections["remarks"],
            "highlight_tags": sections["highlight_tags"], "key_facts": key_facts(census_home),
            "listing_tags": _str_list(census_home.get("listingTags")),
            "ai_summary": sections["ai_summary"], "ai_details": sections["ai_details"]}


def _epoch_ms_iso(v):
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return None
    return pd.Timestamp(int(v), unit="ms", tz="UTC").isoformat()


def census_extras_row(home):
    """The fields census_row drops, for one raw census home. Pure. Times are UTC ISO strings."""
    sk, stories = home.get("skParkingSpaces"), home.get("stories")
    return {"listing_remarks_preview": _clean_value(home.get("listingRemarks")),
            "key_facts": key_facts(home), "listing_tags": _str_list(home.get("listingTags")),
            "parking_spaces": float(sk) if isinstance(sk, (int, float)) and not isinstance(sk, bool) else None,
            "stories": float(stories) if isinstance(stories, (int, float)) and not isinstance(stories, bool) else None,
            "open_house_start": _epoch_ms_iso(home.get("openHouseStart")),
            "open_house_end": _epoch_ms_iso(home.get("openHouseEnd")),
            "open_house_name": _clean_value(home.get("openHouseEventName")),
            "has_virtual_tour": bool(home.get("hasVirtualTour")), "has_video_tour": bool(home.get("hasVideoTour")),
            "has_3d_tour": bool(home.get("has3DTour"))}


def haversine_km(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * 6371.0088 * math.asin(math.sqrt(a))


def location_row(sections, latitude=None, longitude=None):
    """Scores, nearest rail / grocery / park and schools for one page. latitude/longitude default to the page's own.
    A distance is None when the capped list holds no such place (not proof that none is nearby). Pure."""
    lat = sections["latitude"] if latitude is None else latitude
    lon = sections["longitude"] if longitude is None else longitude
    stop_km = [(s, haversine_km(lat, lon, s["lat"], s["lon"])) for s in sections["stops"]]
    stop_km = [(s, d) for s, d in stop_km if d is not None]

    def nearest(code):
        km = [p["km"] for p in sections["pois"] if code in p["categories"] and p["km"] is not None]
        return min(km) if km else None

    rail = [d for s, d in stop_km if s["rail"]]
    return {"walk_score": sections["scores"]["walk"], "transit_score": sections["scores"]["transit"],
            "bike_score": sections["scores"]["bike"],
            "nearest_rail_km": round(min(rail), 3) if rail else None,
            "nearest_grocery_km": nearest(POI_GROCERY), "nearest_park_km": nearest(POI_PARK),
            "transit_stop_count_1km": sum(d <= 1.0 for _, d in stop_km) if stop_km else None,
            "schools": sections["schools"]}


# ---------------- the sold command ----------------------------------------------------------------------------------

SOLD_KEY = ["property_id", "MLS"]
SOLD_FEATURES = "listing_features.parquet"
LOCATION = "property_location.parquet"
LOCATION_COLUMNS = ["property_id", "walk_score", "transit_score", "bike_score", "nearest_rail_km", "nearest_grocery_km",
                    "nearest_park_km", "transit_stop_count_1km", "schools", "page_kind", "page_name", "page_day"]


def sold_one(entry):
    """bronze/<day>/<name> page -> (feature row | None, location row | None, status). Status 'ok', 'scope' or an error."""
    day, name, blob = entry
    try:
        html = store.read_bronze(blob)
        url = parsing.extract_url(html) or store.bronze_url_metadata(blob)
        if not url:
            return None, None, f"{name}: no url in page or blob metadata"
        if not parsing.in_scope(url):
            return None, None, "scope"
        s = extract(html)
        pid = parsing.property_id(url)
        feat = {"property_id": pid, "MLS": parsing.extract_mls(html), **features_row(s), "bronze_day": day,
                "source": "sold_page"}
        loc = {"property_id": pid, **location_row(s), "page_kind": "sold", "page_name": name, "page_day": day}
        return feat, loc, "ok"
    except Exception as e:  # one bad page must not stop a full rebuild
        return None, None, f"{name}: {type(e).__name__}: {e}"


def active_one(entry):
    """bronze/active/<day>/<MLS> page -> (None, location row | None, status)."""
    day, name, blob = entry
    try:
        s = extract(store.read_bronze(blob))
        if not s["property_id"]:
            return None, None, f"{name}: no propertyId in the page"
        return None, {"property_id": s["property_id"], **location_row(s), "page_kind": "active", "page_name": name,
                      "page_day": day}, "ok"
    except Exception as e:
        return None, None, f"{name}: {type(e).__name__}: {e}"


def merge_newest(existing, new, key, day_col):
    """existing + new rows, the newest day per key wins (ties: the new row). Pure. Sorted by key."""
    frames = [f for f in (existing, new) if f is not None and not f.empty]
    if not frames:
        return new
    df = pd.concat(frames, ignore_index=True)
    df = df.sort_values(day_col, kind="stable").drop_duplicates(subset=key, keep="last")
    return df.sort_values(key, kind="stable").reset_index(drop=True)


def _exists(blob):
    return store.container().get_blob_client(blob).exists()


def fill_rates(df, columns):
    return {c: round(100 * df[c].notna().mean(), 1) if len(df) else 0.0 for c in columns if c in df.columns}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-prefix", default="silver_v2", help="where to write (default silver_v2, the live one is 'silver')")
    ap.add_argument("--limit", type=int, default=0, help="only the N newest sold pages and the N newest active pages (0 = all)")
    ap.add_argument("--workers", type=int, default=6, help="parallel download+parse threads")
    ap.add_argument("--incremental", action="store_true", help="skip pages already in the output files and merge into them")
    args = ap.parse_args(argv)
    if args.out_prefix.rstrip("/").endswith("images") or args.out_prefix.startswith("images"):
        ap.error("details never writes under images/ (only photos go there, D31)")
    t0 = time.time()
    feat_blob, loc_blob = f"{args.out_prefix}/{SOLD_FEATURES}", f"{args.out_prefix}/{LOCATION}"
    feat_old = store.read_parquet(feat_blob) if args.incremental and _exists(feat_blob) else None
    loc_old = store.read_parquet(loc_blob) if args.incremental and _exists(loc_blob) else None

    from redfin.transform.sold import latest_bronze_per_name   # the sold transform's page-selection rule
    sold_entries = latest_bronze_per_name(store.list_bronze())
    active_entries = sorted((day, mls, blob) for mls, (day, blob) in store.newest_page_per_mls(store.list_active_pages_all()).items())
    print(f"Bronze: {len(sold_entries)} sold pages, {len(active_entries)} active pages (newest of each).")
    if loc_old is not None:
        seen = {(k, n): d for k, n, d in zip(loc_old["page_kind"], loc_old["page_name"], loc_old["page_day"])}
        done = set()
        if feat_old is not None:
            done = {parsing.listing_key(p, m) for p, m in zip(feat_old["property_id"], feat_old["MLS"].where(feat_old["MLS"].notna(), None))}
        sold_entries = [e for e in sold_entries if e[1] not in done or seen.get(("sold", e[1]), "") < e[0]]
        active_entries = [e for e in active_entries if seen.get(("active", e[1]), "") < e[0]]
        print(f"Incremental: {len(sold_entries)} sold and {len(active_entries)} active pages not yet in {args.out_prefix}/.")
    if args.limit:
        sold_entries, active_entries = sold_entries[-args.limit:], active_entries[-args.limit:]
        print(f"Limiting to the {len(sold_entries)} newest sold and {len(active_entries)} newest active pages.")

    feats, locs, status, errors = [], [], Counter(), []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = [(sold_one, e) for e in sold_entries] + [(active_one, e) for e in active_entries]
        for i, (feat, loc, st) in enumerate(pool.map(lambda job: job[0](job[1]), jobs), 1):
            status[st if st in ("ok", "scope") else "error"] += 1
            if feat:
                feats.append(feat)
            if loc:
                locs.append(loc)
            if st not in ("ok", "scope"):
                errors.append(st)
            if i % 500 == 0:
                print(f"   parsed {i}/{len(jobs)}")
    print(f"Pages: {status['ok']} parsed, {status['scope']} out of scope, {status['error']} unreadable.")
    for err in errors[:10]:
        print(f"   skipped: {err}")

    feat_df = pd.DataFrame(feats, columns=SOLD_KEY + FEATURE_COLUMNS + ["bronze_day", "source"])
    loc_df = pd.DataFrame(locs, columns=LOCATION_COLUMNS)
    feat_df = merge_newest(feat_old, feat_df, SOLD_KEY, "bronze_day")
    loc_df = merge_newest(loc_old, loc_df, ["property_id"], "page_day")
    written = {}
    for df, blob in ((feat_df, feat_blob), (loc_df, loc_blob)):
        if df is not None and not df.empty:
            store.write_parquet(df, blob)
            written[blob] = len(df)
            print(f"   wrote {len(df):>5} rows -> {blob}")
    if feat_df is not None and len(feat_df):
        rates = fill_rates(feat_df, ["tax_annual", "sub_type", "basement_raw", "parking_total", "stories", "heating",
                                     "lot_area_sqft", "assoc_fee"])
        print("   sold fill rates (%): " + ", ".join(f"{k} {v}" for k, v in rates.items()))
    runstats.report("transform.details", rows_added=len(feats), location_rows=len(locs))
    print(f"Done in {time.time() - t0:.0f}s.")
    return written


if __name__ == "__main__":
    main()
