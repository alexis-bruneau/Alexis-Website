"""What a saved search is, which listings pass its hard filters, and how it is described. Pure: no model, no storage.

Two kinds, each stored as one JSON `criteria` dict:
    "filters"   {"area": area, "filters": {...}}: the active map's area and filters, applied with the map's own function
                (analytics.active_filters), so the tab and the map count the same listings. area is
                {"type": "circle", "center": [lat, lng], "radius_km": r}, {"type": "neighbourhood", "id": n},
                {"type": "polygon", "points": [[lat, lng], ...]} (drawn on the map, D59) or {"type": "all"}.
    "prompt"    {"state": search state}: what the chat's criteria call understood from the text, applied with the chat's
                hard filters (search.retrieve). No relaxing: a saved search never widens itself. Its soft wishes are
                judged by the model (judge.py).
"""
import hashlib

from redfin.analytics import neighbourhoods as nbh
from redfin.analytics.active_filters import apply_active_filters, haversine_km
from redfin.analytics.drawn_area import clean_polygon, inside
from redfin.search import criteria as search_criteria
from redfin.search import engine
from redfin.search.retrieve import retrieve

KINDS = ("filters", "prompt")
MAX_SEARCHES = 2
NAME_MAX = 40
MAX_RADIUS_KM = 60                              # the map's radius box stops there
LAT_RANGE, LNG_RANGE = (44.0, 47.0), (-78.0, -73.0)      # around Ottawa: anything else is not from the map
NUMBER_LIMITS = {"min_price": 100_000_000, "max_price": 100_000_000, "min_dom": 3650, "max_dom": 3650}
CHANGES = ("down", "up")
TIP = "Tip: add a 'listed in the last 7 days' filter to see only fresh listings."


def clean_name(name):
    """The name with its whitespace collapsed; ValueError when empty or too long."""
    name = " ".join(name.split()) if isinstance(name, str) else ""
    if not name:
        raise ValueError("Give the search a name.")
    if len(name) > NAME_MAX:
        raise ValueError(f"Names are limited to {NAME_MAX} characters.")
    return name


def _number(value, low, high):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
        raise ValueError("That search has a value out of range.")
    return value


def _subset(values, allowed):
    if not isinstance(values, list) or not all(v in allowed and not isinstance(v, bool) for v in values):
        raise ValueError("That search has an unknown filter value.")
    return [v for v in allowed if v in values]


def clean_filters(raw):
    """The map's filter object, only known keys with sane values; ValueError otherwise."""
    if not isinstance(raw, dict) or set(raw) - {*NUMBER_LIMITS, "beds", "ptypes", "changes"}:
        raise ValueError("That search has an unknown filter.")
    out = {}
    for key, top in NUMBER_LIMITS.items():
        if raw.get(key) is not None:
            out[key] = int(_number(raw[key], 0, top))
    for key, allowed in (("beds", (1, 2, 3, 4, 5)), ("ptypes", tuple(search_criteria.PTYPES)), ("changes", CHANGES)):
        if raw.get(key):
            out[key] = _subset(raw[key], allowed)
    for low, high in (("min_price", "max_price"), ("min_dom", "max_dom")):
        if low in out and high in out and out[low] > out[high]:
            raise ValueError("A minimum is above its maximum.")
    return out


def clean_area(raw, neighbourhoods):
    kind = raw.get("type") if isinstance(raw, dict) else None
    if kind == "all":
        return {"type": "all"}
    if kind == "circle":
        center = raw.get("center")
        if not isinstance(center, list) or len(center) != 2:
            raise ValueError("That area isn't valid.")
        return {"type": "circle", "center": [round(float(_number(center[0], *LAT_RANGE)), 5),
                                             round(float(_number(center[1], *LNG_RANGE)), 5)],
                "radius_km": round(float(_number(raw.get("radius_km"), 0.05, MAX_RADIUS_KM)), 2)}
    if kind == "neighbourhood":
        nid = raw.get("id")
        if isinstance(nid, bool) or not isinstance(nid, int) or nid not in neighbourhoods:
            raise ValueError("That neighbourhood isn't known.")
        return {"type": "neighbourhood", "id": nid}
    if kind == "polygon":
        return {"type": "polygon", "points": clean_polygon(raw.get("points"))}
    raise ValueError("That area isn't valid.")


def prompt_state(criteria):
    """The stored search state of a prompt search, well formed whatever was stored."""
    return search_criteria.carried(search_criteria.normalise((criteria or {}).get("state") or {}))


def wishes(kind, criteria):
    """The soft wishes to judge: [] for a filter search and for a prompt search without any."""
    return prompt_state(criteria)["soft"] if kind == "prompt" else []


def has_listed_within(kind, criteria):
    if kind == "prompt":
        return prompt_state(criteria)["max_dom"] is not None
    return (criteria.get("filters") or {}).get("max_dom") is not None


def _filter_positions(corpus, criteria):
    frame, area = corpus.frame, criteria.get("area") or {"type": "all"}
    if area["type"] == "neighbourhood":
        frame = frame[frame["neighbourhood_id"] == area["id"]]
    elif area["type"] == "circle":
        lat, lng = area["center"]
        frame = frame[haversine_km(lng, lat, frame["longitude"], frame["latitude"]) <= area["radius_km"]]
    elif area["type"] == "polygon":
        frame = frame[inside(area["points"], frame["latitude"], frame["longitude"])]
    # the corpus frame has a positional index, newest on market first
    return [int(i) for i in apply_active_filters(frame, criteria.get("filters") or {}).index]


def candidates(corpus, kind, criteria):
    """Corpus positions that pass the hard filters. With wishes, best text match first (BM25, as the chat's shortlist),
    so the first batches judged are the likeliest; otherwise newest on market first. Ties stay newest first."""
    if kind == "filters":
        return _filter_positions(corpus, criteria)
    state = prompt_state(criteria)
    positions = retrieve(corpus, state).positions
    if not state["soft"] or not positions:
        return positions
    query = [w["text"] for w in state["soft"]] + [t for w in state["soft"] for t in w["terms"]]
    scores = corpus.bm25.scores(query, positions)
    return sorted(positions, key=lambda p: (-scores[p], p))


def text_hash(row):
    """Changes when the listing's text does: the description the model reads and quotes, and its tags. Price and days on
    market are not in it, so a price change alone does not pay for a new verdict."""
    text = "\n".join([row.get("clean_description") or "", *sorted(row.get("highlights") or [])])
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def describe(kind, criteria, neighbourhoods):
    """The labels of a search's criteria, as the tab shows them."""
    if kind == "prompt":
        return [chip["label"] for chip in engine.chips(prompt_state(criteria))]
    area, filters = criteria.get("area") or {"type": "all"}, criteria.get("filters") or {}
    out = [describe_area(area, neighbourhoods)]
    low, high = filters.get("min_price"), filters.get("max_price")
    money = lambda v: f"${v:,.0f}"
    if low is not None and high is not None:
        out.append(f"{money(low)}–{money(high)}")
    elif high is not None:
        out.append(f"Up to {money(high)}")
    elif low is not None:
        out.append(f"From {money(low)}")
    if filters.get("beds"):
        beds = filters["beds"]
        if beds == list(range(beds[0], 6)) and len(beds) > 1:
            out.append(f"{beds[0]}+ beds")
        else:
            out.append(", ".join("5+" if b == 5 else str(b) for b in beds) + " beds")
    if filters.get("ptypes"):
        out.append(", ".join(filters["ptypes"]))
    low, high = filters.get("min_dom"), filters.get("max_dom")
    if low is None and high is not None:
        out.append(f"Listed in the last {high} day{'s' if high != 1 else ''}")
    elif low is not None and high is None:
        out.append(f"{low}+ days on market")
    elif low is not None:
        out.append(f"{low}–{high} days on market")
    if filters.get("changes"):
        out.append(" or ".join({"down": "price cut", "up": "price increase"}[c] for c in filters["changes"]).capitalize())
    return out


def describe_area(area, neighbourhoods):
    if area["type"] == "polygon":
        return "Drawn area"
    if area["type"] == "neighbourhood":
        return f"In {neighbourhoods.name_of(area['id']) or 'a neighbourhood'}"
    if area["type"] == "circle":
        lat, lng = area["center"]
        nid = int(nbh.assign([lat], [lng], neighbourhoods)[0])
        near = f"a point in {neighbourhoods.name_of(nid)}" if nid != nbh.UNASSIGNED_ID else "the saved point"
        return f"Within {area['radius_km']:g} km of {near}"
    return "All of Ottawa"
