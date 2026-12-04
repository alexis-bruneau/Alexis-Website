"""A polygon a user drew on the map: the one place its checks and its point-in-shape test live (D59).

Used by the map (app/main.py, an area of type "polygon"), the listing chat (the state key "drawn_area") and saved
searches (saved/match.py). Pure: no Flask, no Azure, no model.

A shape is a list of [lat, lng] pairs, not closed (the first point is not repeated), rounded to 5 decimals (about 1 m).
The coordinates are never sent to a model and never written to telemetry or a log.
"""
import math

import numpy as np
import shapely

MIN_VERTICES, MAX_VERTICES = 3, 50
# The box static/js/mapbounds.js calls SANE (a test keeps the two equal): the City of Ottawa and a margin around it
LAT_BOUNDS, LNG_BOUNDS = (44.7, 45.8), (-76.8, -74.9)
MIN_KM2 = 0.05            # about 220 m by 220 m: smaller is a slip of the finger
MAX_KM2 = 4000.0          # the City of Ottawa is about 2,800 km²
KM_PER_DEG_LAT = 111.13
KM_PER_DEG_LNG = 111.32 * math.cos(math.radians(45.35))      # at Ottawa's latitude; good to about 1% across the box
DECIMALS = 5

BAD_SHAPE = "That drawn area isn't valid. Draw it again."
TOO_FEW = f"Draw at least {MIN_VERTICES} different points."
TOO_MANY = f"A drawn area can have at most {MAX_VERTICES} points."
OUTSIDE = "Keep the drawn area inside the Ottawa region."
CROSSED = "The shape crosses itself. Draw it again without crossing lines."
TOO_SMALL = "That area is too small. Draw a bigger one."
TOO_BIG = "That area is too big. Draw a smaller one, or search all of Ottawa."


class DrawnAreaError(ValueError):
    """The shape was refused; the message is written for the user."""


def _coordinate(value, bounds):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DrawnAreaError(BAD_SHAPE)
    if not bounds[0] <= value <= bounds[1]:                    # also refuses NaN and infinity
        raise DrawnAreaError(OUTSIDE)
    return round(float(value), DECIMALS)


def _km(points):
    return [(lng * KM_PER_DEG_LNG, lat * KM_PER_DEG_LAT) for lat, lng in points]


def clean_polygon(raw):
    """Anything a client or a stored row holds -> the shape as [[lat, lng], ...]; DrawnAreaError otherwise. Repeated
    neighbouring points (and a closing copy of the first) are dropped. Idempotent."""
    if not isinstance(raw, (list, tuple)):
        raise DrawnAreaError(BAD_SHAPE)
    if len(raw) > MAX_VERTICES + 1:                            # +1: a shape sent closed
        raise DrawnAreaError(TOO_MANY)
    points = []
    for pair in raw:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise DrawnAreaError(BAD_SHAPE)
        point = [_coordinate(pair[0], LAT_BOUNDS), _coordinate(pair[1], LNG_BOUNDS)]
        if not points or point != points[-1]:
            points.append(point)
    if len(points) > 1 and points[0] == points[-1]:
        points.pop()
    if len(points) > MAX_VERTICES:
        raise DrawnAreaError(TOO_MANY)
    if len({tuple(p) for p in points}) < MIN_VERTICES:
        raise DrawnAreaError(TOO_FEW)
    shape = shapely.Polygon(_km(points))
    if not shape.is_valid:
        # points on one line are not a crossing: they enclose nothing
        flat = shapely.MultiPoint(_km(points)).convex_hull.area < MIN_KM2
        raise DrawnAreaError(TOO_SMALL if flat else CROSSED)
    if shape.area < MIN_KM2:
        raise DrawnAreaError(TOO_SMALL)
    if shape.area > MAX_KM2:
        raise DrawnAreaError(TOO_BIG)
    return points


def cleaned_or_none(raw):
    """clean_polygon, or None for anything it refuses (for normalising a state; requests are checked before that)."""
    try:
        return clean_polygon(raw)
    except DrawnAreaError:
        return None


def inside(points, latitudes, longitudes):
    """Boolean array: which (lat, lng) pairs lie inside the shape. A missing coordinate is outside."""
    shape = shapely.Polygon([(lng, lat) for lat, lng in points])
    lat = np.asarray(latitudes, dtype=float)
    lng = np.asarray(longitudes, dtype=float)
    return shapely.contains_xy(shape, lng, lat)
