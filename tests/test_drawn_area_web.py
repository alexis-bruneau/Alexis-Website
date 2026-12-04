"""A drawn area over the web (D59): /ask (checks before limits, the offer to draw, telemetry without coordinates), the
maps' own endpoints and saved searches. No network, no Azure, no API spend. The checks, filters and carry rules
themselves: redfin/tests/test_drawn_area.py."""
import json

import pandas as pd
import pytest

from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import criteria, data
from test_accounts import post
from test_chat import FIXTURE, ask, login, make, tiny_tables
from test_chat_telemetry import rows, tables  # noqa: F401  (tables: telemetry on, in memory)
from test_map_payload import load, main_app, sales  # noqa: F401  (fixtures)
from test_searches import filters, listed, signed_in, world

# tiny_tables' homes moved into Ottawa: A1 (45.35, -75.75), A2 (45.34, -75.76), A3 (45.36, -75.74), B1 (45.35, -75.65)
SHAPE = [[45.333, -75.767], [45.333, -75.733], [45.367, -75.733], [45.367, -75.767]]
IN_SHAPE = {"A1", "A2", "A3"}
CROSSED = [[45.30, -75.80], [45.40, -75.70], [45.40, -75.80], [45.30, -75.70]]
COORDINATES = ("45.333", "75.767", "45.367", "75.733")


def moved():
    out = tiny_tables()
    out["listings"]["latitude"] = 45.3 + out["listings"]["latitude"] * 0.1
    out["listings"]["longitude"] = -75.8 + out["listings"]["longitude"] * 0.1
    return out


def chat_here(**state):
    client, service, counting, logs = make(criteria.to_wire(criteria.normalise(state)))
    service.loader = data.CorpusLoader(moved, load_neighbourhoods(FIXTURE), log=lambda *_: None)
    login(client)
    return client, service, counting, logs


def no_coordinates(thing):
    text = json.dumps(thing, default=str)
    return not any(c in text for c in COORDINATES)


# ---------------- /ask -----------------------------------------------------------------------------------------------

def test_a_held_shape_filters_the_search():
    client, *_ = chat_here()
    body = ask(client, {"action": {"type": "restore"}, "state": {"drawn_area": SHAPE}}).get_json()
    assert set(body["matched_mls"]) == IN_SHAPE and body["state"]["drawn_area"] == SHAPE
    assert body["chips"][0]["label"] == "Drawn area"


def test_a_shape_drawn_with_a_message_wins_and_telemetry_keeps_no_coordinate(tables):
    client, _, _, logs = chat_here(areas=["Bravo"])
    response = ask(client, {"message": "homes in Bravo", "drawn": SHAPE})
    body = response.get_json()
    assert response.status_code == 200 and set(body["matched_mls"]) == IN_SHAPE
    assert "Searching your drawn area, not Bravo." in body["notes"]
    [turn] = rows(tables["chatturns"])
    assert turn["drawn"] is True and turn["drawn_vertices"] == 4
    [content] = rows(tables["chatcontent"])
    assert json.loads(content["state"])["drawn_area"] == {"vertices": 4}
    assert no_coordinates([turn, content, logs]) and json.loads(logs[-1])["drawn_vertices"] == 4


def test_a_turn_without_a_shape_says_so(tables):
    client, *_ = chat_here()
    ask(client, {"message": "any home"})
    [turn] = rows(tables["chatturns"])
    assert turn["drawn"] is False and turn["drawn_vertices"] == 0


def test_unknown_place_then_draw_with_no_second_model_call(tables):
    client, _, counting, logs = chat_here(areas=["Blorpville"], beds_min=3)
    first = ask(client, {"message": "find me a 3 bed in Blorpville"}).get_json()
    offered = first["draw_offer"]["state"]
    assert first["route"] == "clarify" and offered["beds_min"] == 3 and counting.messages.calls == 1

    action = {"type": "draw", "points": SHAPE}
    after = ask(client, {"action": action, "state": offered}).get_json()
    assert counting.messages.calls == 1 and set(after["matched_mls"]) == IN_SHAPE
    assert after["state"]["drawn_area"] == SHAPE and after["state"]["areas"] == []
    content = rows(tables["chatcontent"])
    assert no_coordinates([content, rows(tables["chatturns"]), logs])
    assert any(json.loads(c["action"])["points"] == {"vertices": 4} for c in content if c["action"])


def test_a_shape_inside_a_question_is_not_stored_either(tables):
    client, *_ = chat_here()
    question = {**criteria.empty_state(), "market": {"metrics": ["average_price"], "period": "this_year"},
                "areas": ["Blorpville"], "drawn_area": SHAPE}
    assert ask(client, {"action": {"type": "draw", "points": SHAPE, "question": question}}).status_code == 200
    assert no_coordinates([rows(t) for t in tables.values()])


@pytest.mark.parametrize("body", [
    {"message": "homes", "drawn": CROSSED},
    {"message": "homes", "drawn": "a circle"},
    {"message": "homes", "drawn": SHAPE[:2]},
    {"message": "homes", "state": {"drawn_area": CROSSED}},
    {"action": {"type": "draw", "points": [[0, 0], [0, 1], [1, 1]]}},
    {"action": {"type": "draw"}},
    {"action": {"type": "restore"}, "state": {"drawn_area": SHAPE * 20}},
])
def test_a_bad_shape_is_refused_before_anything_runs_or_counts(body, tables):
    client, _, counting, _ = chat_here()
    response = ask(client, body)
    assert response.status_code == 400 and response.get_json()["error"].endswith(".")
    assert counting.loads == 0 and counting.messages.calls == 0 and rows(tables["chatturns"]) == []
    assert ask(client, {"message": "homes"}).status_code == 200          # none of the hour's one question was used


# ---------------- the maps' endpoints --------------------------------------------------------------------------------

def test_active_points_takes_a_polygon(main_app, monkeypatch):
    frame = pd.DataFrame([{
        "latitude": lat, "longitude": lng, "list_price": 500_000, "address": "", "mls": mls, "beds": 3, "baths": 2,
        "url": "", "photo_blob": None, "property_type_name": "Townhouse", "days_on_market": 1, "cumulative_dom": 1,
        "original_price": 500_000, "price_changes": 0, "last_change_amount": None, "last_change_pct": None,
        "last_change_date": None, "last_change_direction": None, "price_vs_original": None, "as_of": "2026-12-01",
        "neighbourhood_id": 1} for mls, lat, lng in (("IN", 45.35, -75.75), ("OUT", 45.5, -75.75))])
    monkeypatch.setattr(main_app, "active_frame", lambda: frame)
    monkeypatch.setattr(main_app.data_limiter, "limit", 0)
    client = main_app.app.test_client()
    body = client.post("/active-points", json={"area": {"type": "polygon", "points": SHAPE}}).get_json()
    assert [p["mls"] for p in body["points"]] == ["IN"] and body["summary"]["count"] == 1
    for points in (CROSSED, SHAPE[:2], "x", None):
        refused = client.post("/active-points", json={"area": {"type": "polygon", "points": points}})
        assert refused.status_code == 400 and refused.get_json()["error"]


def test_filtered_points_takes_a_polygon(load, main_app, monkeypatch):
    monkeypatch.setattr(main_app.data_limiter, "limit", 0)
    client = load(sales(20))                       # 20 sales going north from 45.4215 in steps of 0.0001
    box = [[45.4214, -75.70], [45.4214, -75.69], [45.4224, -75.69], [45.4224, -75.70]]
    body = client.post("/filtered-points", json={"area": {"type": "polygon", "points": box}, "filters": {}}).get_json()
    assert len(body["points"]) == 9
    refused = client.post("/filtered-points", json={"area": {"type": "polygon", "points": CROSSED}, "filters": {}})
    assert refused.status_code == 400


# ---------------- saved searches -------------------------------------------------------------------------------------

def test_save_a_drawn_area():
    w = world()
    w.chat.loader = data.CorpusLoader(moved, load_neighbourhoods(FIXTURE), log=lambda *_: None)
    c = signed_in(w)
    body = filters(c, area={"type": "polygon", "points": SHAPE}, filters_={"max_price": 650_000}).get_json()
    search = body["search"]
    assert search["chips"] == ["Drawn area", "Up to $650,000"] and search["matched"] == 2
    assert search["area"] == {"type": "polygon", "points": SHAPE}
    assert w.model.criteria_calls == w.model.judge_calls == 0
    assert listed(c)["searches"][0]["chips"][0] == "Drawn area"
    # editing the filters on the account page keeps the shape
    edited = post(c, f"/account/searches/{search['id']}/update", {"filters": {"max_price": 550_000}}).get_json()["search"]
    assert edited["area"] == {"type": "polygon", "points": SHAPE} and edited["matched"] == 1


def test_a_bad_drawn_area_is_not_saved():
    w = world()
    c = signed_in(w)
    refused = filters(c, area={"type": "polygon", "points": CROSSED})
    assert refused.status_code == 400 and "crosses itself" in refused.get_json()["error"]
    assert w.rows("savedsearches") == []
