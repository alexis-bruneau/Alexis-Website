"""/active-points: a first asking price far off the current one (a $1 placeholder) stays out of the average cut;
a large but possible change stays in."""
import pandas as pd
import pytest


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


def listing(mls, price, original):
    return {"latitude": 45.4, "longitude": -75.7, "list_price": price, "address": "", "mls": mls, "beds": 3, "baths": 2,
            "url": "", "photo_blob": None, "property_type_name": "Single-family", "days_on_market": 10,
            "cumulative_dom": 10, "original_price": original, "price_changes": 1,
            "last_change_amount": price - original, "last_change_pct": None, "last_change_date": None,
            "last_change_direction": "down" if price < original else "up", "price_vs_original": price - original,
            "as_of": "2026-12-01", "neighbourhood_id": 1}


def test_a_placeholder_first_price_is_left_out_of_the_average_cut(main_app, monkeypatch):
    df = pd.DataFrame([listing("A", 900_000, 1_000_000),     # a real 10% cut
                       listing("C", 500_000, 1_000_000),     # a large but possible 50% cut: kept
                       listing("B", 8_000_000, 1)])           # $1 placeholder first ask: +800,000,000%
    monkeypatch.setattr(main_app, "active_frame", lambda: df)
    monkeypatch.setattr(main_app.data_limiter, "limit", 0)
    resp = main_app.app.test_client().post("/active-points", json={"area": {"type": "circle", "center": [45.4, -75.7], "radius_km": 1}})
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["summary"]["avg_cut_pct"] == -30.0
    assert len(body["points"]) == 3   # the listing itself are still shown
