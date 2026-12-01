"""A made-up Ottawa for the offline eval smoke test (test_eval_replay.py): invented listings in square neighbourhoods
named like the areas the eval requests use. Nothing here comes from a real listing, page or sale.

For each gold search in the committed case files the corpus holds listings that satisfy it and, for every criterion, a
listing that breaks only that one (an unknown value too, where a field can be unknown), so a filter that stops working
changes the answer. `matches` is the oracle: the hard filters written again from their definitions, from the invented
attributes, without calling redfin.search.retrieve.
"""
import itertools
import json
import unicodedata

import pandas as pd

from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import criteria, data
from redfin.search.eval import harness, routing

AS_OF = "2026-11-28"
ELSEWHERE = "Elsewhere"                     # where the wrong-area listings go; no request names it
AREAS = ("Kanata", "Centretown", "Barrhaven", "Orleans", "Westboro", "Stittsville", "Sandy Hill", "Lowertown",
         "Alta Vista", "Nepean", "Rockcliffe Park", ELSEWHERE)
SIDE = 0.1                                  # squares 0.1 degree wide, 1 degree apart: far beyond relax.py's 2 km
RAW_TYPES = {"Condo": "Condo/Co-Op", "Townhome": "Townhouse", "Single-family": "Single Family Residential",
             "Multi-family": "Multi-Family (2-4 Unit)"}
FLAGS = ("garage", "basement_finished", "pool", "fireplace")
# the barrhaven sales of October 2026 (the month before AS_OF): median 600,000
SALES = [("Oct 5, 2026", 500_000, "Barrhaven"), ("Oct 12, 2026", 600_000, "Barrhaven"),
         ("Oct 20, 2026", 900_000, "Barrhaven"), ("Oct 8, 2026", 2_000_000, "Kanata"),
         ("Sep 8, 2026", 100_000, "Barrhaven")]


def centre(area):
    """(latitude, longitude) of an area's square."""
    return 45.0 + SIDE / 2, -90.0 + AREAS.index(area) + SIDE / 2


def neighbourhoods(directory):
    features = []
    for i, area in enumerate(AREAS):
        west, south = -90.0 + i, 45.0
        east, north = west + SIDE, south + SIDE
        ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
        features.append({"type": "Feature", "properties": {"id": 9001 + i, "name": area},
                         "geometry": {"type": "Polygon", "coordinates": [ring]}})
    path = directory / "synthetic_neighbourhoods.geojson"
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8")
    return load_neighbourhoods(path)


class Builder:
    def __init__(self):
        self.listings = []
        self._numbers = itertools.count(1)

    def add(self, hard, wishes=(), description=None, **change):
        """One listing that satisfies `hard` (a gold criteria dict), then `change` applied to its attributes."""
        number = next(self._numbers)
        mls = f"SYN{number:04d}"
        low, high = hard.get("min_price"), hard.get("max_price")
        price = (low + high) // 2 if low and high else int(high * 0.9) if high else int(low * 1.1) if low else 500_000
        ptype = (hard.get("ptypes") or ["Single-family"])[0]
        spec = {
            "mls": mls, "area": (hard.get("areas") or [ELSEWHERE])[0], "ptype": ptype, "sub_type": None, "price": price,
            "beds": hard.get("beds_min") or 3, "baths": hard.get("baths_min") or 2,
            "dom": min(3, hard.get("max_dom") or 3), "price_cut": bool(hard.get("price_cut")),
            "garage": True, "basement_finished": True, "pool": bool(hard.get("pool")),
            "fireplace": True if hard.get("fireplace") else None, "stories": hard.get("max_stories") or 2,
            "rail_km": 0.4 if hard.get("max_rail_km") else 3.0, "fee": 400 if ptype == "Condo" else None,
        }
        spec.update(change)
        spec["price"] -= number * 10                    # every price differs, so "the cheapest one" has one answer
        text = f"Features: {', '.join(wishes) or 'a plain home'}. Invented listing {mls} for tests."
        spec["description"] = description or text
        self.listings.append(spec)
        return spec

    def search(self, hard, wishes=(), count=3):
        """`count` listings that satisfy a search, and for each criterion listings that break only that one."""
        for _ in range(count):
            self.add(hard, wishes)
        self.breakers(hard, wishes)

    def breakers(self, hard, wishes=()):
        add = lambda **change: self.add(hard, wishes, **change)
        if hard.get("max_price"):
            add(price=int(hard["max_price"] * 1.3))      # past the relaxation's +10% too
        if hard.get("min_price"):
            add(price=int(hard["min_price"] * 0.7))
        if hard.get("beds_min"):
            add(beds=max(hard["beds_min"] - 2, 0))       # past the relaxation's one bedroom less too
        if hard.get("baths_min"):
            add(baths=hard["baths_min"] - 1)
        if hard.get("max_dom"):
            add(dom=hard["max_dom"] + 20)
        if hard.get("price_cut"):
            add(price_cut=False)
        for flag in FLAGS:
            if hard.get(flag) is True:
                add(**{flag: False})
                add(**{flag: None})                      # unknown is never a match
        if hard.get("max_stories"):
            add(stories=hard["max_stories"] + 1)
            add(stories=None)
        if hard.get("max_rail_km"):
            add(rail_km=hard["max_rail_km"] + 4)
            add(rail_km=None)
        if hard.get("max_fee"):
            add(fee=hard["max_fee"] + 200)
            add(ptype="Condo", fee=None)
        if hard.get("ptypes"):
            add(ptype=next(t for t in RAW_TYPES if t not in (*hard["ptypes"], "Multi-family")))
        if hard.get("areas"):
            add(area=ELSEWHERE)


def listings():
    """The corpus's listings: built from the gold criteria of requests.json and routing_cases.json."""
    build = Builder()
    for request in harness.load_requests():
        for turn in request["turns"]:
            expect = turn["expect"]
            # a key the gold accepts in a range (optional or not) is built at the range's tightest end, so any accepted
            # value keeps these listings
            tight = {key: low if key.startswith("max") else high for key, (low, high) in expect.get("range", {}).items()}
            hard, wishes = {**expect["hard"], **tight}, expect.get("soft", [])
            if expect["route"] == "no_match":
                build.breakers(hard, wishes)
            elif hard:
                build.search(hard, wishes, count=7 if expect["route"] == "rerank" else 2)
    previous, cases = routing.load_cases()
    build.search(previous["state"])
    for case in cases:
        if "hard" in case["expect"]:
            build.search(case["expect"]["hard"])
    return build.listings


def tables(specs):
    """The listings as the silver tables data.build_corpus reads."""
    rows, features, texts, location = [], [], [], []
    for s in specs:
        latitude, longitude = centre(s["area"])
        cut = s["price_cut"]
        rows.append({
            "mls": s["mls"], "property_id": f"P{s['mls']}", "status": "Active", "address": f"{s['mls']} Invented Way",
            "latitude": latitude, "longitude": longitude, "list_price": s["price"], "beds": s["beds"],
            "baths": s["baths"], "property_type_name": RAW_TYPES[s["ptype"]], "days_on_market": s["dom"],
            "cumulative_dom": s["dom"], "original_price": s["price"] + (20_000 if cut else 0),
            "price_changes": 1 if cut else 0, "last_change_amount": None, "last_change_pct": None,
            "price_vs_original": -20_000 if cut else None, "last_change_direction": "down" if cut else None,
            "last_change_date": None, "url": f"https://example.test/{s['mls']}", "photo_blob": None,
            "neighbourhood": s["area"], "city": "Ottawa", "as_of": AS_OF, "page_day": AS_OF})
        features.append({"mls": s["mls"], "sub_type": s["sub_type"], "tax_annual": 4000.0, "assoc_fee": s["fee"],
                         "parking_total": 2.0, "stories": s["stories"], "basement_finished": s["basement_finished"],
                         "has_basement": True, "has_garage": s["garage"], "has_fireplace": s["fireplace"],
                         "pool": s["pool"], "lot_area_sqft": None, "heating": None, "cooling": None,
                         "direction_faces": None})
        texts.append({"mls": s["mls"], "description": s["description"], "highlight_tags": [], "key_facts": [],
                      "ai_summary": None, "ai_details": None})
        location.append({"property_id": f"P{s['mls']}", "walk_score": 70.0, "transit_score": 60.0, "bike_score": None,
                         "nearest_rail_km": s["rail_km"], "nearest_grocery_km": 0.5, "nearest_park_km": 0.3,
                         "schools": []})
    sold = pd.DataFrame([{"property_id": str(i), "url": f"https://example.test/home/{i}", "MLS": f"SOLD{i}",
                          "Sold Price": float(price), "Number Beds": 3.0, "Sold Date": day,
                          "Property Type": "Townhouse", "latitude": centre(area)[0], "longitude": centre(area)[1],
                          "Days On Market": 20.0, "sold_vs_last_list": 0}
                         for i, (day, price, area) in enumerate(SALES)])
    return {"listings": pd.DataFrame(rows), "features": pd.DataFrame(features), "text": pd.DataFrame(texts),
            "location": pd.DataFrame(location), "sold": sold}


def corpus(specs, directory):
    return data.build_corpus(tables(specs), neighbourhoods(directory))


# ---------------- the oracle -----------------------------------------------------------------------------------------

def _plain(name):
    return unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().strip().lower()


def matches(spec, state):
    """Does an invented listing meet the hard criteria of a search state? Written from the filters' definitions: an
    unknown value never meets a requirement (D32); a home that is not a condo and states no fee has none."""
    state = {**criteria.empty_state(), **state}
    known = lambda value, key, test: state[key] is None or (value is not None and test(value, state[key]))
    at_least, at_most = (lambda v, x: v >= x), (lambda v, x: v <= x)
    fee = spec["fee"] if spec["fee"] is not None else None if spec["ptype"] == "Condo" else 0
    unsupported = [k for k in ("max_tax", "min_parking", "min_walk_score", "min_transit_score", "school")
                   if state[k] is not None]
    assert not unsupported, f"the synthetic corpus does not vary {unsupported}: extend synthetic.py"
    return all((
        known(spec["price"], "min_price", at_least), known(spec["price"], "max_price", at_most),
        known(spec["beds"], "beds_min", at_least), known(spec["beds"], "beds_max", at_most),
        known(spec["baths"], "baths_min", at_least), known(spec["dom"], "max_dom", at_most),
        not state["ptypes"] or spec["ptype"] in state["ptypes"],
        not state["sub_types"] or spec["sub_type"] in state["sub_types"],
        not state["areas"] or _plain(spec["area"]) in [_plain(a) for a in state["areas"]],
        state["price_cut"] is not True or spec["price_cut"],
        state["garage"] is not False,                  # D32: a page never states "no garage"
        *(state[f] is None or spec[f] is state[f] for f in FLAGS),
        known(spec["stories"], "min_stories", at_least), known(spec["stories"], "max_stories", at_most),
        known(spec["rail_km"], "max_rail_km", at_most), known(fee, "max_fee", at_most),
    ))
