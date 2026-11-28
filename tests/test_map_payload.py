"""What the sold map sends: a slim /points.json, a limit on the listed sales, and compressed responses."""
import gzip
import json

import pandas as pd
import pytest

OTTAWA = (45.4215, -75.6972)
EVERYTHING = {"area": {"type": "circle", "center": list(OTTAWA), "radius_km": 60}, "filters": {}}


@pytest.fixture(scope="module")
def main_app():
    """app.main with no Azure (see test_analytics_wiring.py)."""
    mp = pytest.MonkeyPatch()
    mp.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    try:
        from app import main
    finally:
        mp.undo()
    return main


def sales(n, shared_location=0):
    """`n` made-up sales, one per day from 2026-01-01, with days on market 1..n. The first `shared_location` of them
    are at the same address."""
    rows = []
    for i in range(n):
        spot = 0 if i < shared_location else i
        rows.append({
            "latitude": OTTAWA[0] + spot * 0.0001, "longitude": OTTAWA[1], "Sold Price": 500000 + i,
            "Sold Date": str((pd.Timestamp("2026-01-01") + pd.Timedelta(days=i)).date()), "Address": f"{i} Test St",
            "MLS": f"X{i}", "Number Beds": 3, "Number Baths": 2, "url": f"https://example.com/home/{i}",
            "photo_blob": None, "Days On Market": i + 1, "sold_vs_last_list": 1000.0, "sold_vs_original_list": -1000.0,
            "Property Type": "Single Family Residential", "photo_type": None,
        })
    return pd.DataFrame(rows)


@pytest.fixture
def load(main_app, monkeypatch):
    """Puts a frame in place of the sales loaded from Azure; the offline empty view comes back afterwards."""
    def _load(frame):
        main_app.con.register("test_sales", frame)
        main_app.con.execute("CREATE OR REPLACE VIEW properties AS SELECT * FROM test_sales")
        monkeypatch.setattr(main_app, "_sold_frame", None)
        return main_app.app.test_client()
    yield _load
    main_app.create_empty_view()
    main_app.con.unregister("test_sales")


def test_points_json_has_only_locations_and_the_date_range(load):
    body = load(sales(5, shared_location=3)).get("/points.json").get_json()
    assert body["date_range"] == {"min_date": "2026-01-01", "max_date": "2026-01-05"}
    assert len(body["points"]) == 3                                   # three sales share one location
    assert all(set(p) == {"latitude", "longitude"} for p in body["points"])


def test_points_json_without_data(main_app):
    response = main_app.app.test_client().get("/points.json")
    assert response.status_code == 200
    assert response.get_json() == {"points": [], "date_range": {"min_date": None, "max_date": None}}


def test_every_sale_is_listed_up_to_the_limit(load, main_app, monkeypatch):
    monkeypatch.setattr(main_app, "MAX_SOLD_POINTS", 5)
    body = load(sales(5)).post("/filtered-points", json=EVERYTHING).get_json()
    assert body["truncated"] is False
    assert len(body["points"]) == body["summary"]["count"] == 5


def test_over_the_limit_the_newest_are_listed_and_the_summary_counts_all(load, main_app, monkeypatch):
    monkeypatch.setattr(main_app, "MAX_SOLD_POINTS", 3)
    body = load(sales(10)).post("/filtered-points", json=EVERYTHING).get_json()
    assert body["truncated"] is True
    assert [p["mls"] for p in body["points"]] == ["X9", "X8", "X7"]
    assert body["summary"]["count"] == 10
    assert body["summary"]["avg_dom"] == 5.5                          # all ten, not the three listed
    assert body["summary"]["min_price"] == 500000                     # the oldest sale, which is not listed
    assert sum(month["count"] for month in body["summary"]["by_month"]) == 10


def test_no_matching_sales(load):
    far_away = {"area": {"type": "circle", "center": [0, 0], "radius_km": 1}}
    body = load(sales(3)).post("/filtered-points", json=far_away).get_json()
    assert (body["points"], body["summary"]["count"], body["truncated"]) == ([], 0, False)


def test_the_extent_is_the_box_around_the_outermost_listings(main_app):
    listings = pd.DataFrame({"latitude": [45.4, 45.1, None, 45.5], "longitude": [-75.7, -75.3, -80.0, -76.2]})
    assert main_app.listing_extent(listings) == [[45.1, -76.2], [45.5, -75.3]]
    assert main_app.listing_extent(listings.iloc[0:0]) is None


def test_json_is_compressed_for_a_browser_that_accepts_it(load):
    client = load(sales(50))
    plain = client.get("/points.json")
    packed = client.get("/points.json", headers={"Accept-Encoding": "gzip"})
    assert "Content-Encoding" not in plain.headers
    assert packed.headers["Content-Encoding"] == "gzip"
    assert len(packed.data) < len(plain.data)
    assert json.loads(gzip.decompress(packed.data)) == plain.get_json()
    listed = client.post("/filtered-points", json=EVERYTHING, headers={"Accept-Encoding": "gzip"})
    assert listed.headers["Content-Encoding"] == "gzip"


@pytest.mark.parametrize("path", ["/static/js/map.js", "/neighbourhood-boundaries.geojson"])
def test_files_are_compressed_and_still_answer_not_modified(main_app, path):
    client = main_app.app.test_client()
    browser = {"Accept-Encoding": "gzip, deflate, br"}
    first = client.get(path, headers=browser)
    assert first.status_code == 200
    assert first.headers["Content-Encoding"] in ("br", "deflate")
    first.close()
    again = client.get(path, headers={**browser, "If-None-Match": first.headers["ETag"]})
    assert again.status_code == 304
    again.close()
