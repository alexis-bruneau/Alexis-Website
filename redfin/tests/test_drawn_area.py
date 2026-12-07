"""A drawn area (D59): the shared checks, the chat's filters and carry rules, what the models are sent, the market
figures and saved searches. Offline: a fake model client, no network, no Azure, no API spend.

The listings are those of test_search.py, moved into Ottawa (a drawn shape must be there): its unit square Alpha becomes
lat 45.3-45.4, lng -75.8 to -75.7. SHAPE holds A1, A2 and A3 and nothing else.
"""
import json
import math
import re
from pathlib import Path

import pytest

from redfin.analytics import drawn_area
from redfin.analytics.drawn_area import DrawnAreaError, clean_polygon, inside
from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.saved import daily, match
from redfin.saved.store import SavedStore
from redfin.search import criteria, data, engine, rerank, stats, text
from test_saved import Tables, put
from test_search import FIXTURE, fake, tables

ROOT = Path(__file__).resolve().parents[2]


def lat_of(lat):
    return 45.3 + lat * 0.1


def lng_of(lng):
    return -75.8 + lng * 0.1


def box(south, west, north, east):
    return [[south, west], [south, east], [north, east], [north, west]]


SHAPE = box(45.335, -75.765, 45.365, -75.735)
OTHER = box(45.305, -75.795, 45.325, -75.775)               # holds A6 only
EMPTY = box(45.45, -75.9, 45.47, -75.88)                    # no home
IN_SHAPE = {"A1", "A2", "A3"}


def moved(frames):
    for name, lat, lng in (("listings", "latitude", "longitude"), ("sold", "latitude", "longitude")):
        frame = frames[name]
        frame[lat], frame[lng] = lat_of(frame[lat]), lng_of(frame[lng])
    return frames


@pytest.fixture(scope="module")
def geography(tmp_path_factory):
    doc = json.loads(FIXTURE.read_text(encoding="utf-8"))

    def move(value):
        if value and isinstance(value[0], (int, float)):
            return [lng_of(value[0]), lat_of(value[1])]
        return [move(v) for v in value]

    for feature in doc["features"]:
        feature["geometry"]["coordinates"] = move(feature["geometry"]["coordinates"])
    path = tmp_path_factory.mktemp("drawn") / "neighbourhoods.geojson"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return load_neighbourhoods(path)


@pytest.fixture(scope="module")
def corpus(geography):
    return data.build_corpus(moved(tables()), geography)


def state(**kw):
    return criteria.normalise(kw)


def mls(out):
    return set(out["matched_mls"])


def said(**kw):
    """The criteria call's answer: what the model read from a message."""
    return criteria.to_wire(state(**kw))


def turn(corpus, message, wire, previous=None, history=None, drawn=None, **kw):
    model, messages = fake(criteria_out=wire)
    out = engine.run_turn(corpus, model, message, previous, history, drawn=drawn, **kw)
    return out, messages


def held(**kw):
    return state(drawn_area=SHAPE, **kw)


# ---------------- the shared checks ----------------------------------------------------------------------------------

def test_a_shape_is_rounded_opened_and_stable():
    raw = [[45.3000004, -75.7000004], [45.3000001, -75.7], [45.31, -75.7], [45.31, -75.69], [45.3, -75.7]]
    out = clean_polygon(raw)
    assert out == [[45.3, -75.7], [45.31, -75.7], [45.31, -75.69]]          # 5 decimals, no repeat, not closed
    assert clean_polygon(out) == out


def ring(n, radius=0.05):
    return [[45.35 + radius * math.sin(2 * math.pi * i / n), -75.7 + radius * math.cos(2 * math.pi * i / n)]
            for i in range(n)]


def test_vertex_limits():
    assert len(clean_polygon(ring(3))) == 3 and len(clean_polygon(ring(50))) == 50
    assert len(clean_polygon(ring(50) + ring(50)[:1])) == 50                # sent closed
    with pytest.raises(DrawnAreaError, match="at most 50"):
        clean_polygon(ring(51))
    with pytest.raises(DrawnAreaError, match="at most 50"):
        clean_polygon(ring(5000))
    for short in ([], [[45.3, -75.7]], [[45.3, -75.7], [45.31, -75.7]], [[45.3, -75.7]] * 6):
        with pytest.raises(DrawnAreaError, match="at least 3"):
            clean_polygon(short)


@pytest.mark.parametrize("raw, message", [
    (box(45.3, -75.8, 45.4, -75.7)[:2] + [[48.0, -75.7]], drawn_area.OUTSIDE),
    ([[45.3, -75.8], [45.3, -70.0], [45.4, -75.7]], drawn_area.OUTSIDE),
    ([[45.3, -75.8], [float("nan"), -75.7], [45.4, -75.7]], drawn_area.OUTSIDE),
    ([[45.3, -75.8], [float("inf"), -75.7], [45.4, -75.7]], drawn_area.OUTSIDE),
    ([[45.30, -75.80], [45.40, -75.70], [45.40, -75.80], [45.30, -75.70]], drawn_area.CROSSED),   # a bow tie
    ([[45.3, -75.7], [45.31, -75.7], [45.32, -75.7]], drawn_area.TOO_SMALL),                     # on one line
    (box(45.3, -75.7, 45.3005, -75.6995), drawn_area.TOO_SMALL),
    (box(44.75, -76.7, 45.75, -75.0), drawn_area.TOO_BIG),
])
def test_refused_shapes_say_why(raw, message):
    with pytest.raises(DrawnAreaError) as error:
        clean_polygon(raw)
    assert str(error.value) == message
    assert drawn_area.cleaned_or_none(raw) is None


@pytest.mark.parametrize("junk", [
    None, "a shape", 5, {}, {"points": []}, [1, 2, 3], ["ab", "cd", "ef"], [[45.3]] * 3, [[45.3, -75.7, 1]] * 3,
    [["45.3", "-75.7"]] * 3, [[True, False]] * 3, [[None, None]] * 3, [{"lat": 45.3, "lng": -75.7}] * 3,
    [[10 ** 400, -75.7]] * 3,
])
def test_junk_is_only_ever_a_drawn_area_error(junk):
    with pytest.raises(DrawnAreaError):
        clean_polygon(junk)


def test_bounds_are_the_ones_the_map_uses():
    script = (ROOT / "static" / "js" / "mapbounds.js").read_text(encoding="utf-8")
    found = re.search(r"SANE = (\[\[.*?\]\]);", script)
    assert found, "SANE not found in static/js/mapbounds.js"
    (south, west), (north, east) = json.loads(found.group(1))
    assert (south, north) == drawn_area.LAT_BOUNDS and (west, east) == drawn_area.LNG_BOUNDS


def test_inside_uses_latitude_then_longitude_and_a_missing_point_is_outside():
    got = inside(SHAPE, [45.35, 45.5, float("nan")], [-75.75, -75.75, -75.75])
    assert got.tolist() == [True, False, False]


# ---------------- the chat's filters ---------------------------------------------------------------------------------

def test_retrieve_and_search_take_the_shape_instead_of_names(corpus):
    out = engine.search(corpus, held())
    assert mls(out) == IN_SHAPE and out["drawn_vertices"] == 4 and "draw_offer" not in out
    assert mls(engine.search(corpus, held(max_price=600_000))) == {"A1", "A2"}
    assert "drawn_vertices" not in engine.search(corpus, state(max_price=600_000))


def test_normalise_keeps_a_good_shape_and_drops_a_bad_one():
    assert held()["drawn_area"] == SHAPE and state()["drawn_area"] is None
    assert state(drawn_area=[[1, 2]])["drawn_area"] is None and state(drawn_area="x")["drawn_area"] is None


def test_the_cache_tells_two_shapes_apart(corpus):
    cache = engine.ResultCache()
    first = engine.search(corpus, held(), cache=cache)
    other = engine.search(corpus, state(drawn_area=OTHER), cache=cache)
    assert mls(first) == IN_SHAPE and mls(other) == {"A6"} and not other["cached"]
    assert engine.search(corpus, held(), cache=cache)["cached"]


def test_nothing_in_the_shape_never_widens_it(corpus):
    out = engine.search(corpus, state(drawn_area=EMPTY))
    assert out["route"] == "no_match" and out["matched_mls"] in ([], None)


def test_chips_name_it_in_both_languages():
    assert {"key": "drawn_area", "label": "Drawn area"}.items() <= engine.chips(held())[0].items()
    assert engine.chips(held(), "fr")[0]["label"] == "Zone dessinée"


# ---------------- what happens to it on the next turn ----------------------------------------------------------------

def test_a_follow_up_keeps_the_drawn_area(corpus):
    out, _ = turn(corpus, "under 600k", said(max_price=600_000), held())
    assert out["state"]["drawn_area"] == SHAPE and mls(out) == {"A1", "A2"} and out["drawn_vertices"] == 4


def test_a_new_search_that_names_no_place_keeps_it(corpus):
    out, _ = turn(corpus, "show me townhouses", said(ptypes=["Townhome"]), held(max_price=600_000))
    assert out["state"]["drawn_area"] == SHAPE and mls(out) == {"A1"}


def test_naming_a_new_place_clears_it(corpus):
    out, _ = turn(corpus, "what about in Bravo", said(areas=["Bravo"]), held())
    assert out["state"]["drawn_area"] is None and out["state"]["areas"] == ["Bravo"] and mls(out) == {"B1"}
    assert "drawn_vertices" not in out


@pytest.mark.parametrize("message", ["anywhere", "3 beds anywhere", "search all of Ottawa", "the whole city please",
                                     "city-wide", "partout", "dans toute la ville"])
def test_saying_anywhere_clears_it(corpus, message):
    out, _ = turn(corpus, message, said(beds_min=3), held())
    assert out["state"]["drawn_area"] is None and "B1" in mls(out)


def test_anywhere_in_the_drawn_area_keeps_it(corpus):
    out, _ = turn(corpus, "3 beds anywhere in the drawn area", said(beds_min=3), held())
    assert out["state"]["drawn_area"] == SHAPE and mls(out) == IN_SHAPE


def test_a_place_copied_from_an_earlier_message_changes_nothing(corpus):
    history = [{"role": "user", "content": "homes in Alpha"}, {"role": "assistant", "content": "..."}]
    out, _ = turn(corpus, "under 600k", said(areas=["Alpha"], max_price=600_000), held(), history)
    assert out["state"]["drawn_area"] == SHAPE and out["state"]["areas"] == [] and mls(out) == {"A1", "A2"}


def test_removing_the_chip_clears_it(corpus):
    after = criteria.apply_action(held(max_price=600_000), {"type": "remove", "key": "drawn_area"})
    assert after["drawn_area"] is None and after["max_price"] == 600_000
    out = engine.run_action(corpus, held(), {"type": "remove", "key": "drawn_area"})
    assert out["state"]["drawn_area"] is None and "B1" in mls(out)


def test_setting_a_place_from_the_page_leaves_the_shape():
    after = criteria.apply_action(held(), {"type": "set", "values": {"areas": ["Bravo"]}})
    assert after["drawn_area"] is None and after["areas"] == ["Bravo"]
    assert criteria.apply_action(held(), {"type": "set", "values": {"beds_min": 3}})["drawn_area"] == SHAPE


def test_the_drawn_area_wins_over_a_place_named_with_it_and_says_so(corpus):
    out, _ = turn(corpus, "3 beds in Bravo", said(areas=["Bravo"], beds_min=3), drawn=SHAPE)
    assert out["state"]["drawn_area"] == SHAPE and out["state"]["areas"] == [] and mls(out) == IN_SHAPE
    assert out["notes"][0] == "Searching your drawn area, not Bravo."


def test_a_shape_drawn_over_a_held_name_says_so(corpus):
    out = engine.run_action(corpus, state(areas=["Bravo"]), {"type": "draw", "points": SHAPE})
    assert mls(out) == IN_SHAPE and "Bravo" in out["notes"][0] and out["state"]["areas"] == []


def test_a_drawing_alone_is_enough_to_search_on(corpus):
    out, _ = turn(corpus, "what is in here?", said(), drawn=SHAPE)
    assert mls(out) == IN_SHAPE


def test_an_off_topic_message_leaves_the_shape(corpus):
    out, _ = turn(corpus, "help with my math homework", {**said(), "off_topic": True}, held())
    assert out["route"] == "off_topic" and out["state"]["drawn_area"] == SHAPE and "drawn_vertices" not in out


# ---------------- the offer to draw --------------------------------------------------------------------------------

def test_an_unknown_place_offers_to_draw_and_the_drawing_replaces_it(corpus):
    out, _ = turn(corpus, "find me a 3 bed in Blorpville", said(areas=["Blorpville"], beds_min=3))
    assert out["route"] == "clarify" and "Blorpville" in out["question"]
    offered = out["draw_offer"]["state"]
    assert offered["beds_min"] == 3 and offered["areas"] == ["Blorpville"]

    model, messages = fake()
    after = engine.run_action(corpus, offered, {"type": "draw", "points": SHAPE}, model_client=model)
    assert messages.calls == []                                             # no model call to redo the search
    assert mls(after) == IN_SHAPE and after["state"]["beds_min"] == 3 and "Blorpville" in after["notes"][0]


def test_a_partly_known_list_searches_the_known_place_and_offers_no_drawing(corpus):
    """The chat knows one of the places, so it searches it and says which name it skipped; drawing is not offered."""
    out, _ = turn(corpus, "3 beds in Bravo or Blorpville", said(areas=["Bravo", "Blorpville"]))
    assert mls(out) == {"B1"} and "draw_offer" not in out
    assert any("Blorpville" in n for n in out["notes"])


def test_no_offer_when_the_place_is_known(corpus):
    out, _ = turn(corpus, "homes in Bravo", said(areas=["Bravo"]))
    assert "draw_offer" not in out


# ---------------- coordinates never reach a model ------------------------------------------------------------------

def request_text(messages):
    return [(p, json.dumps({k: kw[k] for k in ("system", "messages", "output_config") if k in kw}, sort_keys=True))
            for p, kw in messages.calls]


def test_the_model_is_sent_the_same_request_with_and_without_a_drawn_area(corpus):
    """The token cost of a turn does not grow: the prompt is the same to the character."""
    wire = said(max_price=700_000, soft=[{"text": "renovated kitchen", "terms": ["renovated", "kitchen"]}])
    picks = {"picks": [{"position": 1, "quote": "", "reason": "Renovated.", "wishes_met": [1]}]}
    big = [[round(p[0], 5), round(p[1], 5)] for p in ring(50, 0.2)]
    sent = []
    for previous in (state(), state(drawn_area=big)):
        model, messages = fake(criteria_out=wire, rerank_out=picks)
        out = engine.run_turn(corpus, model, "renovated kitchen under 700k", previous)
        assert out["route"] == "rerank"
        sent.append(request_text(messages))
    assert [p for p, _ in sent[0]] == ["criteria", "rerank"]
    assert sent[0][0] == sent[1][0]                                         # the criteria call
    assert len(sent[1][1][1]) <= len(sent[0][1][1])                         # rerank: fewer or the same candidates
    for _, body in sent[1]:
        assert "drawn_area" not in body and str(big[0][0]) not in body and str(big[0][1]) not in body


def test_the_rerank_prompt_is_identical_for_the_same_candidates():
    wishes = {"soft": [{"text": "yard", "terms": []}], "max_price": 700_000}
    with_shape, without = state(drawn_area=SHAPE, **wishes), state(**wishes)
    assert rerank.build_user(with_shape, ["card"]) == rerank.build_user(without, ["card"])


def test_the_model_cannot_set_a_shape():
    model, _ = fake(criteria_out={**said(), "drawn_area": SHAPE})
    got, _ = criteria.extract(model, "anything", state())
    assert got["drawn_area"] is None


# ---------------- market figures -------------------------------------------------------------------------------------

def test_market_figures_for_the_drawn_area(corpus, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 2)
    question = held(market={"metrics": ["average_price"], "period": "this_year"})
    out = stats.compute(corpus, question)
    assert out["stats"]["count"] == 3 and out["stats"]["average_price"] == 600_000      # S1, S2, S3
    assert "your drawn area" in out["summary"]
    fr = stats.compute(corpus, {**question, "language": "fr"})
    assert "dans votre zone dessinée" in fr["summary"]


def market_wire(**kw):
    return criteria.to_wire({**state(**kw), "market": {"metrics": ["average_price"], "period": "this_year"}})


def test_a_market_question_keeps_the_shape_until_it_names_the_city(corpus):
    out, _ = turn(corpus, "average price this year?", market_wire(), held())
    assert out["stats"]["count"] == 3 and out["drawn_vertices"] == 4 and out["state"]["drawn_area"] == SHAPE
    out, _ = turn(corpus, "average price in Ottawa this year?", market_wire(), held())
    assert out["stats"]["count"] == 6 and out["state"]["drawn_area"] == SHAPE   # a question leaves the search as it was


def test_a_market_question_about_an_unknown_place_can_be_drawn(corpus):
    out, _ = turn(corpus, "average price in Blorpville this year?", market_wire(areas=["Blorpville"]))
    question = out["draw_offer"]["question"]
    model, messages = fake()
    after = engine.run_action(corpus, out["state"], {"type": "draw", "points": SHAPE, "question": question},
                              model_client=model)
    assert messages.calls == [] and after["route_after_action"] == "market_stats"
    assert after["stats"]["count"] == 3 and after["state"]["drawn_area"] == SHAPE


def test_a_market_question_with_one_known_place_offers_no_drawing(corpus, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 2)
    out, _ = turn(corpus, "average price in Alpha or Blorpville this year?", market_wire(areas=["Alpha", "Blorpville"]))
    assert out["route"] == "market_stats" and "draw_offer" not in out
    assert any("Blorpville" in n for n in out["notes"])


# ---------------- saved searches -------------------------------------------------------------------------------------

def test_saved_area_is_checked_and_described(geography):
    area = match.clean_area({"type": "polygon", "points": SHAPE + SHAPE[:1], "label": "x"}, geography)
    assert area == {"type": "polygon", "points": SHAPE}
    assert match.describe_area(area, geography) == "Drawn area"
    assert match.describe("filters", {"area": area, "filters": {"beds": [3]}}, geography)[0] == "Drawn area"
    for bad in ({"type": "polygon"}, {"type": "polygon", "points": SHAPE[:2]}, {"type": "polygon", "points": "x"}):
        with pytest.raises(ValueError):
            match.clean_area(bad, geography)


def test_a_saved_filter_search_matches_inside_the_shape(corpus):
    criteria_ = {"area": {"type": "polygon", "points": SHAPE}, "filters": {"max_price": 600_000}}
    found = match.candidates(corpus, "filters", criteria_)
    assert set(corpus.frame["mls"].iloc[found]) == {"A1", "A2"}
    assert match.wishes("filters", criteria_) == []                         # nothing for a model to judge


def test_a_saved_prompt_search_keeps_its_drawn_area(corpus):
    found = match.candidates(corpus, "prompt", {"state": held(beds_min=4)})
    assert list(corpus.frame["mls"].iloc[found]) == ["A3"]
    assert [c for c in match.describe("prompt", {"state": held()}, None)] == ["Drawn area"]


def test_the_daily_run_handles_a_drawn_area_without_a_model(corpus):
    """saved_searches.yml: a filter search over a polygon is matched in code; the model factory is never called."""
    store = SavedStore(Tables())
    put(store, "filters", {"area": {"type": "polygon", "points": SHAPE}, "filters": {}})
    report = daily.run(store, lambda: corpus, lambda *a, **k: pytest.fail("no model call for a drawn area"),
                     log=lambda *_: None)
    assert set(store.matches("s1")) == IN_SHAPE, report
