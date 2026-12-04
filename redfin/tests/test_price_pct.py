"""How much a price differs, in percent, on both maps (D50): offline, fake model client. No network, no API spend.

Fixtures are test_sold_search's (sales) and test_search's (listings). A percentage is the sold price against an asking
price (sold) or today's asking price against an earlier one (active), on one of two bases: "original" (the first asking
price) or "last" (the asking price when it sold / the most recent price change).
"""
import json
import re
from pathlib import Path

import pandas as pd
import pytest

import test_search as active_fixture
import test_sold_search as sold_fixture
from redfin.analytics import active_filters
from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import cards, criteria, data, engine, retrieve, stats, text

fake, sale = sold_fixture.fake, sold_fixture.sale


def sold_sale(mls, asking, price, first=None, **kw):
    """A sale from its prices: the asking price when it sold, the sold price and the first asking price."""
    first = asking if first is None else first
    return sale(mls, "Nov 1, 2026", price, price - asking, price - first, **kw)


# asking when sold, sold price, first asking          sold vs last   sold vs first
PCT_SALES = [
    sold_sale("P1", 600_000, 540_000),                      # -10.00 (the boundary)   -10.00
    sold_sale("P2", 600_000, 594_000),                      # -1.00                   -1.00
    sold_sale("P3", 500_000, 435_000, first=600_000),       # -13.00                  -27.50
    sold_sale("P4", 500_000, 500_000, first=625_000),       #  0.00                   -20.00
    sold_sale("P5", 500_000, 535_000),                      # +7.00 (float boundary)  +7.00
    sold_sale("P6", 500_000, 560_000, first=480_000),       # +12.00                  +16.67
    sold_sale("P7", 1_000_000, 300_000),                    # -70: bad data, no percentage
    sale("P8", "Nov 1, 2026", 400_000, None, None),         # no asking price at all
    sold_sale("P9", 600_000, 534_000, first=600_000),       # -11.00                  -11.00
]
POOLS = {"P1": True, "P2": True, "P3": None, "P9": True}


@pytest.fixture(scope="module")
def nb():
    return load_neighbourhoods(active_fixture.FIXTURE)


@pytest.fixture(scope="module")
def sold(nb):
    tables = sold_fixture.sold_tables(PCT_SALES)
    tables["sold_features"]["pool"] = [POOLS.get(m) for m in tables["sold_features"]["MLS"]]
    return data.build_sold_corpus(tables, nb)


def changed(row, original, current, previous=None):
    """The price fields transform writes for a listing whose first asking price was `original`, now `current`, and
    whose last change came from `previous`."""
    previous = original if previous is None else previous
    n = 0 if original == current == previous else 1 if previous == original else 2
    amount = current - previous if n else None
    row.update(list_price=current, original_price=original, price_vs_original=current - original, price_changes=n,
               last_change_amount=amount, last_change_pct=round(amount / previous * 100, 2) if n else None,
               last_change_direction=None if not amount else "up" if amount > 0 else "down",
               last_change_date="2026-11-02" if n else None)


@pytest.fixture(scope="module")
def active(nb):
    tables = active_fixture.tables()
    rows = {r["mls"]: r for r in tables["listings"].to_dict("records")}
    changed(rows["A1"], 625_000, 500_000)                       # first -20 (the boundary), last -20
    changed(rows["A2"], 800_000, 600_000, previous=612_000)     # first -25, last -1.96
    changed(rows["A3"], 700_000, 700_000)                       # never changed
    changed(rows["A4"], 500_000, 450_000)                       # first -10, last -10
    changed(rows["A5"], 500_000, 520_000)                       # first +4, last +4
    changed(rows["A6"], 700_000, 550_000, previous=500_000)     # first -21.43, last +10
    changed(rows["A7"], 1, 580_000)                             # a $1 placeholder first ask: bad data on both bases
    rows["B1"].update(original_price=None, price_vs_original=None, price_changes=None)     # nothing known
    changed(rows["C1"], 1_000_000, 900_000)                     # -10
    tables["listings"] = pd.DataFrame(list(rows.values()))
    return data.build_corpus(tables, nb)


def state(map="sold", **kw):
    return criteria.normalise(kw, map)


def found(corpus, **kw):
    return sorted(corpus.frame["mls"].iloc[p] for p in retrieve.retrieve(corpus, state(corpus.map, **kw)).positions)


# ---------------- the two reported sentences -------------------------------------------------------------------------

def test_the_schemas_have_a_place_for_a_percentage():
    for build in (criteria.schema, criteria.sold_schema):
        plain, schema = build(), build(percent=True)
        percent = schema["properties"]["percent"]
        assert percent["required"] == ["min", "max", "direction", "basis"] and not percent["additionalProperties"]
        assert percent["properties"]["direction"]["enum"] == ["none", "down", "up"]
        assert percent["properties"]["basis"]["enum"] == ["none", "last", "original"]
        assert "percent" in schema["required"]                            # required: an optional size was left out
        assert list(schema["properties"]) == [*plain["properties"], "percent"]        # last: the order matters
        assert "diff_" not in json.dumps(schema) and "percent" not in plain["properties"]


def test_sold_ten_percent_under_asking_with_a_pool(sold):
    """"Show me a place that sold for 10% under asking in Orleans, that had a pool" dropped the 10%."""
    extracted = {"pool": True, "diff_min_pct": 10, "diff_direction": "down", "diff_basis": "last"}
    model, _ = fake(criteria_out=extracted)
    out = engine.run_turn(sold, model, "Show me a place that sold for 10% under asking, that had a pool", map="sold")
    assert sorted(out["matched_mls"]) == ["P1", "P9"]            # P2 has a pool but sold only 1% under


def test_a_listing_with_a_20_percent_drop(active):
    """"Show me a listing with a 20% drop" only applied the price-cut flag."""
    extracted = {"price_cut": True, "diff_min_pct": 20, "diff_direction": "down", "diff_basis": "original"}
    model, _ = fake(criteria_out=extracted)
    out = engine.run_turn(active, model, "Show me a listing with a 20% drop")
    assert sorted(out["matched_mls"]) == ["A1", "A2", "A6"]      # not A4 (-10%); A6's last change was a rise
    assert out["state"]["price_cut"] is None                     # the percentage replaced the flag


# ---------------- sold: both bases, directions, bounds ----------------------------------------------------------------

def sold_found(sold, low=None, high=None, direction="down", basis="last", **kw):
    return found(sold, diff_min_pct=low, diff_max_pct=high, diff_direction=direction, diff_basis=basis, **kw)


def test_sold_against_the_final_asking_price(sold):
    assert sold_found(sold, low=10) == ["P1", "P3", "P9"]                     # P1 is exactly 10%
    assert sold_found(sold, low=10.01) == ["P3", "P9"]
    assert sold_found(sold, high=10) == ["P1", "P2"]                          # P4 sold AT asking: not "under"
    assert sold_found(sold, low=8, high=12) == ["P1", "P9"]                   # "around 10%"
    assert sold_found(sold, low=5, direction="up") == ["P5", "P6"]
    assert sold_found(sold, low=7, high=7, direction="up") == ["P5"]          # 7.000000000000001 is 7
    assert sold_found(sold, high=7, direction="up") == ["P5"]
    assert sold_found(sold, high=5, direction=None) == ["P2", "P4"]           # within 5% either way, at asking too
    assert sold_found(sold, low=12, direction=None) == ["P3", "P6"]


def test_sold_against_the_first_asking_price(sold):
    assert sold_found(sold, low=20, basis="original") == ["P3", "P4"]         # P4 sold at its final ask, 20% under first
    assert sold_found(sold, low=10, basis="original") == ["P1", "P3", "P4", "P9"]
    assert sold_found(sold, low=15, direction="up", basis="original") == ["P6"]
    assert sold_found(sold, low=5, high=15, basis="original") == ["P1", "P9"]


def test_a_sale_without_a_usable_percentage_never_matches_and_is_counted(sold):
    for basis in ("last", "original"):                      # P7 is over the 50% bad-data line, P8 has no asking price
        got = retrieve.retrieve(sold, state(diff_max_pct=100, diff_basis=basis))
        assert got.unknown_dropped["sold_diff_pct"] == 2
        assert not {"P7", "P8"} & {sold.frame["mls"].iloc[p] for p in got.positions}
    out = engine.search(sold, state(diff_min_pct=10, diff_direction="down", diff_basis="last"), map="sold")
    assert "unknown_dropped" in out["note_keys"]
    assert "2 listings have no usable asking price for that percentage and were left out." in out["notes"]
    french = engine.search(sold, state(diff_min_pct=10, diff_basis="last", language="fr"), map="sold")
    assert any("pour ce pourcentage" in n for n in french["notes"])
    assert text.render({"key": "unknown_dropped", "filter": "sold_diff_pct", "n": 1}) == (
        "1 listing has no usable asking price for that percentage and was left out.")
    # the count is among the homes the other filters keep
    assert retrieve.retrieve(sold, state(diff_min_pct=1, pool=True)).unknown_dropped.get("sold_diff_pct") is None


# ---------------- active: both bases ----------------------------------------------------------------------------------

def active_found(active, low=None, high=None, direction="down", basis="original", **kw):
    return found(active, diff_min_pct=low, diff_max_pct=high, diff_direction=direction, diff_basis=basis, **kw)


def test_active_since_the_first_asking_price(active):
    assert active_found(active, low=20) == ["A1", "A2", "A6"]                 # A1 is exactly 20%
    assert active_found(active, low=10) == ["A1", "A2", "A4", "A6", "C1"]
    assert active_found(active, low=8, high=12) == ["A4", "C1"]
    assert active_found(active, low=1, direction="up") == ["A5"]
    assert active_found(active, high=5, direction=None) == ["A3", "A5"]       # unchanged is 0% since the first ask
    assert active_found(active, high=5) == []


def test_active_at_the_last_price_change(active):
    assert active_found(active, low=20, basis="last") == ["A1"]
    assert active_found(active, low=1, basis="last") == ["A1", "A2", "A4", "C1"]
    assert active_found(active, high=2, basis="last") == ["A2"]
    assert active_found(active, low=5, direction="up", basis="last") == ["A6"]        # down since first, up last
    assert active_found(active, high=50, direction=None, basis="last") == ["A1", "A2", "A4", "A5", "A6", "C1"]


def test_active_unknown_and_data_errors(active):
    # A7 ($1 first ask) and B1 (no history) cannot be computed; A3 never changed: known, so not counted
    for basis in ("original", "last"):
        got = retrieve.retrieve(active, state("active", diff_min_pct=0.5, diff_basis=basis))
        assert got.unknown_dropped["diff_pct"] == 2, basis
        assert not {"A7", "B1"} & {active.frame["mls"].iloc[p] for p in got.positions}
    out = engine.search(active, state("active", diff_min_pct=20, diff_direction="down"))
    assert "2 listings have no usable earlier asking price for that percentage and were left out." in out["notes"]


def test_the_data_error_rule_is_one_rule():
    price = pd.Series([1_000.0, 100.0, 1_001.0, 99.0, 500.0, 500.0])
    earlier = pd.Series([100.0, 1_000.0, 100.0, 1_000.0, 0.0, None])
    assert list(active_filters.plausible_price_ratio(price, earlier)) == [True, True, False, False, False, False]
    script = (Path(__file__).parents[2] / "static" / "js" / "active.js").read_text(encoding="utf-8")
    assert int(re.search(r"const MAX_PRICE_RATIO = (\d+);", script)[1]) == active_filters.MAX_ACTIVE_PRICE_RATIO


# ---------------- the state ---------------------------------------------------------------------------------------------

def test_direction_and_basis_exist_only_with_a_size():
    s = state(diff_direction="down", diff_basis="last")
    assert s["diff_direction"] is None and s["diff_basis"] is None and not criteria.has_anchor(s)
    s = state(diff_min_pct=0, diff_max_pct=0, diff_direction="down")
    assert s["diff_min_pct"] is None and s["diff_max_pct"] is None and s["diff_direction"] is None
    assert criteria.has_anchor(state(diff_max_pct=5))


def test_defaults_when_the_model_leaves_a_word_out():
    s = state(diff_min_pct=10)
    assert s["diff_basis"] == "original" and s["diff_direction"] is None
    s = state(diff_min_pct=10, sold_vs_ask="under")                        # "10% under asking"
    assert (s["diff_direction"], s["diff_basis"]) == ("down", "last")
    s = state(diff_min_pct=10, sold_vs_ask="over")
    assert (s["diff_direction"], s["diff_basis"]) == ("up", "last")
    s = state("active", diff_min_pct=20, price_cut=True)
    assert (s["diff_direction"], s["diff_basis"]) == ("down", "original")
    s = state(diff_min_pct=-10)                                            # never silently dropped
    assert (s["diff_min_pct"], s["diff_direction"]) == (10.0, "down")
    s = state(diff_min_pct=12, diff_max_pct=8)
    assert (s["diff_min_pct"], s["diff_max_pct"]) == (8.0, 12.0)
    s = state(diff_min_pct=10, diff_direction="sideways", diff_basis="census")
    assert (s["diff_direction"], s["diff_basis"]) == (None, "original")
    assert criteria.normalise(s, "sold") == s


@pytest.mark.parametrize("map", criteria.MAPS)
def test_the_wire_format_round_trips(map):
    for s in (state(map, diff_min_pct=8, diff_max_pct=12, diff_direction="down", diff_basis="last"),
              state(map, diff_max_pct=5), state(map, max_price=500_000)):
        wire = criteria.to_wire(s, map)
        build = criteria.sold_schema if map == "sold" else criteria.schema
        schema = build(percent=criteria.has_diff(s))
        assert set(wire) == set(schema["required"])
        if criteria.has_diff(s):
            assert wire["percent"] == {"min": s["diff_min_pct"] or 0, "max": s["diff_max_pct"] or 0,
                                       "direction": s["diff_direction"] or "none", "basis": s["diff_basis"]}
        assert not any(n["field"].startswith("diff_") for n in wire["numbers"])
        assert criteria.normalise(criteria.from_wire(wire, map), map) == s


def test_the_percent_object_becomes_the_four_state_fields():
    wire = criteria.to_wire(None, "sold", percent=True)
    wire["percent"] = {"min": 10, "max": 0, "direction": "down", "basis": "last"}
    s = criteria.normalise(criteria.from_wire(wire, "sold"), "sold")
    assert [s[k] for k in ("diff_min_pct", "diff_max_pct", "diff_direction", "diff_basis")] == [10.0, None, "down", "last"]
    wire["percent"] = {"min": 0, "max": 0, "direction": "none", "basis": "none"}          # no percentage after all
    assert not criteria.has_diff(criteria.normalise(criteria.from_wire(wire, "sold"), "sold"))


def test_the_prompts_ask_for_numbers_and_a_basis():
    assert "diff_" not in criteria.SYSTEM + criteria.SOLD_SYSTEM
    for plain, prompt in ((criteria.SYSTEM, criteria.SYSTEM_PCT), (criteria.SOLD_SYSTEM, criteria.SOLD_SYSTEM_PCT)):
        start, end = prompt.index("THE PERCENTAGE."), prompt.index("numbers: a list of {field, value}")
        assert prompt[:start] + prompt[end:] == plain                                  # one block added, nothing moved
        for phrase in ("percent.min", "percent.max", "percent.direction", "percent.basis", "since the last",
                       "make it 15%", '"around 10%" -> 8 and 12', "baisse"):
            assert phrase in prompt, phrase


def test_a_flag_that_restates_the_percentage_is_dropped():
    def settle(map, previous=None, **kw):
        return criteria.settle_diff(state(map, **kw), previous, map)

    down = {"diff_min_pct": 10, "diff_direction": "down"}
    assert settle("sold", sold_vs_ask="under", diff_basis="last", **down)["sold_vs_ask"] is None
    assert settle("sold", price_cut=True, diff_basis="original", **down)["price_cut"] is None
    assert settle("active", price_cut=True, diff_basis="last", **down)["price_cut"] is None
    # two different things: "sold over asking, 10% under the first price"; "10% under asking after a price cut"
    assert settle("sold", sold_vs_ask="over", diff_basis="original", **down)["sold_vs_ask"] == "over"
    assert settle("sold", price_cut=True, diff_basis="last", **down)["price_cut"] is True
    # a market question on the active map is about sales: the same two stay
    market = {"metrics": ["count"], "period": "this_year"}
    assert settle("active", price_cut=True, diff_basis="last", market=market, **down)["price_cut"] is True


def test_follow_ups_against_the_previous_state():
    before = state(diff_min_pct=10, diff_direction="down", diff_basis="last")
    # "over asking instead": the new flag contradicts the percentage carried over, so the percentage goes
    s = criteria.settle_diff(state(diff_min_pct=10, diff_direction="down", diff_basis="last", sold_vs_ask="over"),
                             before, "sold")
    assert s["sold_vs_ask"] == "over" and not criteria.has_diff(s) and s["diff_basis"] is None
    # "make it 15%": the new size replaces the flag the previous search had
    s = criteria.settle_diff(state(diff_min_pct=15, diff_direction="down", diff_basis="last", sold_vs_ask="under"),
                             state(sold_vs_ask="under"), "sold")
    assert s["diff_min_pct"] == 15 and s["sold_vs_ask"] is None
    # a flag added on its own beside an unchanged percentage is a further filter, and stays
    before = state("active", diff_min_pct=20, diff_direction="down")
    s = criteria.settle_diff(state("active", diff_min_pct=20, diff_direction="down", price_cut=True), before, "active")
    assert s["price_cut"] is True and s["diff_min_pct"] == 20


def test_follow_ups_through_the_engine(sold):
    first = {"diff_min_pct": 10, "diff_direction": "down", "diff_basis": "last", "areas": ["Alphaville"]}
    model, _ = fake(criteria_out=first)
    one = engine.run_turn(sold, model, "10% under asking in Alphaville", map="sold")
    model, messages = fake(criteria_out={**first, "diff_basis": "original", "diff_min_pct": 15})
    two = engine.run_turn(sold, model, "make it 15% under the first price instead", state=one["state"], map="sold")
    assert sorted(two["matched_mls"]) == ["P3", "P4"]
    assert two["changes"] == {"added": ["≥15% under first ask"], "removed": ["≥10% under final ask"]}
    assert '"basis": "last"' in messages.calls[0][1]["messages"][0]["content"]        # the model saw the previous one


# ---------------- which prompt a turn gets ------------------------------------------------------------------------------

@pytest.mark.parametrize("message, wanted", [
    ("a 20% drop", True), ("sold 10 percent under asking", True), ("10 per cent over", True), ("5 pct off", True),
    ("une baisse de 10 pour cent", True), ("Baisse de 5 %", True), ("sold under asking", False),
    ("townhouses sold in Kanata in 2025", False), ("homes in Percy Street", False), ("price cuts only", False),
])
def test_only_a_percentage_asks_for_the_percentage_prompt(message, wanted):
    assert criteria.wants_percent(message) is wanted


def test_a_conversation_with_a_percentage_keeps_the_percentage_prompt():
    assert criteria.wants_percent("more recent", state(diff_min_pct=3))
    asked = [{"role": "user", "content": "how many sold 10% under asking?"}]
    assert criteria.wants_percent("same for the last 6 months", state(), asked)
    answered = [{"role": "assistant", "content": "Sales in Ottawa: typically 1.2% under the last asking price."}]
    assert not criteria.wants_percent("same for the last 6 months", state(), answered)


@pytest.mark.parametrize("map", criteria.MAPS)
def test_without_a_percentage_the_model_is_sent_nothing_about_one(map, sold, active):
    corpus, sold_map = (sold, True) if map == "sold" else (active, False)
    plain = criteria.SOLD_SYSTEM if sold_map else criteria.SYSTEM
    percent = criteria.SOLD_SYSTEM_PCT if sold_map else criteria.SYSTEM_PCT
    build = criteria.sold_schema if sold_map else criteria.schema
    version = ((criteria.PROMPT_VERSION_SOLD, criteria.PROMPT_VERSION_SOLD_PCT) if sold_map else
               (criteria.PROMPT_VERSION, criteria.PROMPT_VERSION_PCT))
    for message, system, schema, expected in (("homes under 650k", plain, build(), version[0]),
                                              ("a 10% drop", percent, build(percent=True), version[1])):
        model, messages = fake(criteria_out={"max_price": 650_000})
        out = engine.run_turn(corpus, model, message, map=map)
        sent = messages.calls[0][1]
        assert sent["system"][0]["text"] == system and sent["output_config"]["format"]["schema"] == schema
        assert ('"percent"' in sent["messages"][0]["content"]) is (system is percent)
        assert out["usage"][0]["prompt_version"] == expected


# ---------------- never relaxed ---------------------------------------------------------------------------------------

def test_relaxing_never_loosens_a_percentage(sold):
    out = engine.search(sold, state(diff_min_pct=40, diff_direction="down", diff_basis="last", areas=["Alphaville"],
                                    max_price=100_000, beds_min=4), map="sold")
    assert out["route"] == "no_match" and out["headline"] == ("No sale matches even after widening the search. "
                                                          "Filters: 4+ bedrooms, sold price up to $100,000.")
    assert out["effective_state"]["diff_min_pct"] == 40
    # a price limit is not widened either (D55): the $534,000 sale is just over, so nothing matches
    out = engine.search(sold, state(diff_min_pct=10, diff_direction="down", diff_basis="last", max_price=509_000,
                                    pool=True), map="sold")
    assert out["route"] == "no_match" and out["relaxed"] == [] and out["effective_state"]["max_price"] == 509_000
    out = engine.search(sold, state(diff_min_pct=10, diff_direction="down", diff_basis="last", max_price=534_000,
                                    pool=True), map="sold")
    assert out["matched_mls"] == ["P9"]                           # $534,000, 11% under


# ---------------- chips, actions, buttons ------------------------------------------------------------------------------

@pytest.mark.parametrize("map, kw, en, fr", [
    ("sold", dict(diff_min_pct=10, diff_direction="down", diff_basis="last"),
     "≥10% under final ask", "≥10 % sous le dernier prix demandé"),
    ("sold", dict(diff_max_pct=3, diff_direction="up", diff_basis="last"),
     "≤3% over final ask", "≤3 % au-dessus du dernier prix demandé"),
    ("sold", dict(diff_min_pct=8, diff_max_pct=12, diff_direction="down", diff_basis="original"),
     "8–12% under first ask", "8–12 % sous le premier prix demandé"),
    ("sold", dict(diff_max_pct=2.5, diff_basis="last"),
     "≤2.5% from final ask", "≤2,5 % d'écart avec le dernier prix demandé"),
    ("active", dict(diff_min_pct=20, diff_direction="down"),
     "≥20% down since first ask", "Baisse ≥20 % depuis le premier prix"),
    ("active", dict(diff_min_pct=5, diff_direction="up", diff_basis="last"),
     "≥5% up at last change", "Hausse ≥5 % au dernier changement"),
])
def test_chips_name_the_size_and_the_basis(map, kw, en, fr):
    s = state(map, **kw)
    assert engine.chips(s, "en", map) == [{"key": "diff_pct", "label": en}]
    assert engine.chips(s, "fr", map) == [{"key": "diff_pct", "label": fr}]


def test_removing_the_chip_and_other_actions(sold):
    s = state(diff_min_pct=10, diff_direction="down", diff_basis="last", pool=True)
    out = criteria.apply_action(s, {"type": "remove", "key": "diff_pct"}, map="sold")
    assert not any(out[k] for k in ("diff_min_pct", "diff_max_pct", "diff_direction", "diff_basis")) and out["pool"]
    for action in ({"type": "cheaper"}, {"type": "restore"}, {"type": "set", "values": {"beds_min": 3}},
                   {"type": "remove", "key": "pool"}):
        kept = criteria.apply_action(s, action, 600_000, map="sold")
        assert (kept["diff_min_pct"], kept["diff_basis"]) == (10, "last"), action
    # "over asking" replaces a percentage against the final ask, not one against the first
    out = criteria.apply_action(s, {"type": "set", "values": {"sold_vs_ask": "over"}}, map="sold")
    assert out["sold_vs_ask"] == "over" and out["diff_min_pct"] is None
    first = state(diff_min_pct=10, diff_direction="down", diff_basis="original")
    out = criteria.apply_action(first, {"type": "set", "values": {"sold_vs_ask": "over"}}, map="sold")
    assert out["sold_vs_ask"] == "over" and out["diff_min_pct"] == 10
    # the map panel's "price cut" button narrows an active percentage search further; it is not ignored
    s = state("active", diff_min_pct=20, diff_direction="down")
    out = criteria.apply_action(s, {"type": "set", "values": {"price_cut": True}})
    assert out["price_cut"] is True and out["diff_min_pct"] == 20


def test_suggestion_buttons_keep_the_percentage(sold, active):
    for corpus, s in ((sold, state(diff_min_pct=1, diff_direction="down", diff_basis="last")),
                      (active, state("active", diff_min_pct=10, diff_direction="down"))):
        out = engine.run_action(corpus, s, {"type": "restore"}, map=corpus.map)
        labels = [b["label"] for b in out["suggestions"]]
        assert "Only sold over asking" not in labels and "Only price cuts" not in labels and "Cheaper" in labels
        for button in out["suggestions"]:
            if button["action"]["type"] != "focus":
                after = criteria.apply_action(s, button["action"], button["action"].get("reference_price"), corpus.map)
                assert after["diff_min_pct"] == s["diff_min_pct"]
    none = engine.run_action(sold, state(diff_min_pct=40, diff_direction="down", diff_basis="last", pool=True),
                             {"type": "restore"}, map="sold")
    assert none["route_after_action"] == "no_match"
    assert {"type": "remove", "key": "diff_pct"} in [b["action"] for b in none["suggestions"]]


# ---------------- results, reasons, one home ---------------------------------------------------------------------------

def test_sold_results_show_the_percentage_for_the_basis_asked(sold):
    last = engine.search(sold, state(diff_min_pct=13, diff_direction="down", diff_basis="last"), map="sold")
    (item,) = last["results"]
    assert item["change"] == {"basis": "last", "amount": -65_000.0, "pct": -13.0}
    assert "; $65,000 (13.0%) under asking; " in item["reason"]
    first = engine.search(sold, state(diff_min_pct=25, diff_direction="down", diff_basis="original"), map="sold")
    (item,) = first["results"]
    assert item["change"] == {"basis": "original", "amount": -165_000.0, "pct": -27.5}
    assert "$165,000 (27.5%) under the first asking price" in item["reason"] and "under asking;" not in item["reason"]
    plain = engine.search(sold, state(sold_vs_ask="under"), map="sold")["results"][0]
    assert "change" not in plain and "%" not in plain["reason"]


def test_active_results_show_the_percentage_for_the_basis_asked(active):
    out = engine.search(active, state("active", diff_min_pct=5, diff_direction="up", diff_basis="last"))
    (item,) = out["results"]
    assert item["change"] == {"basis": "last", "amount": 50_000.0, "pct": 10.0}
    assert "$50,000 (10.0%) up at the last price change" in item["reason"]
    out = engine.search(active, state("active", diff_min_pct=20, diff_max_pct=20, diff_direction="down"))
    (item,) = out["results"]
    assert item["mls"] == "A1" and item["change"] == {"basis": "original", "amount": -125_000.0, "pct": -20.0}
    assert "$125,000 (20.0%) below the first asking price" in item["reason"]
    assert "change" not in engine.search(active, state("active", price_cut=True))["results"][0]


def test_a_ranked_search_with_a_bad_quote_keeps_the_percentage_in_the_column_reason(nb):
    rows = PCT_SALES + [sold_sale(f"Q{i}", 600_000, 520_000) for i in range(6)]
    corpus = data.build_sold_corpus(sold_fixture.sold_tables(rows), nb)
    wish = {"soft": sold_fixture.HOT_TUB, "diff_min_pct": 10, "diff_direction": "down", "diff_basis": "last"}
    rows_with_tub = [sold_sale("T1", 600_000, 480_000, desc="A hot tub.")]
    corpus = data.build_sold_corpus(sold_fixture.sold_tables(rows + rows_with_tub), nb)
    model, messages = fake(criteria_out=wish, picks=[sold_fixture.pick(1, "a heated pool")])
    out = engine.run_turn(corpus, model, "hot tub, 10% under asking", map="sold")
    assert out["route"] == "rerank" and "(20.0%) under asking" in out["results"][0]["reason"]
    assert '"diff_min_pct": 10.0' in messages.calls[1][1]["messages"][0]["content"]


@pytest.mark.parametrize("kind, basis, expected", [
    ("cheapest", "last", "P3"), ("most_expensive", "last", "P1"),
    ("biggest_drop_from_ask", "last", "P3"),           # 13% under the final ask (P1 10%, P9 11%)
    ("biggest_drop_from_ask", "original", "P3"),       # 27.5% under the first ask
])
def test_one_home_picks_stay_inside_the_percentage(sold, kind, basis, expected):
    focus = {"kind": kind, "rank": 0, "address": ""}
    model, _ = fake(criteria_out={"diff_min_pct": 10, "diff_direction": "down", "diff_basis": basis, "focus": focus})
    out = engine.run_turn(sold, model, "the one", map="sold")
    assert out["route"] == "one_home" and out["select_mls"] == expected
    assert out["results"][0]["change"]["basis"] == basis and "%" in out["summary"]


def test_biggest_drop_is_measured_on_the_basis_asked(nb):
    rows = [sold_sale("D1", 1_000_000, 880_000),                       # $120,000 / 12% under the final ask
            sold_sale("D2", 300_000, 255_000),                         # $45,000 / 15%
            sold_sale("D3", 300_000, 270_000, first=540_000)]          # 10% under final, 50% under first
    corpus = data.build_sold_corpus(sold_fixture.sold_tables(rows), nb)

    def pick(**kw):
        row, _, _ = engine.resolve_home(corpus, state(**kw), {"kind": "biggest_drop_from_ask"}, {})
        return row["mls"]

    assert pick(areas=["Alphaville"]) == "D1"                            # no percentage: dollars, as before
    assert pick(diff_min_pct=5, diff_basis="last") == "D2"
    assert pick(diff_min_pct=5, diff_basis="original") == "D3"


def test_the_fact_sheet_says_the_percentage(sold, active):
    s = state(diff_min_pct=13, diff_direction="down", diff_basis="last")
    out = engine.run_action(sold, s, {"type": "focus", "mls": "P3"}, map="sold")
    assert "$65,000 under the asking price of $500,000 (13.0%)." in out["summary"]
    s = state(diff_min_pct=20, diff_direction="down", diff_basis="original")
    out = engine.run_action(sold, s, {"type": "focus", "mls": "P3"}, map="sold")
    assert "$165,000 (27.5%) under the first asking price of $600,000." in out["summary"]
    fr = engine.run_action(sold, {**s, "language": "fr"}, {"type": "focus", "mls": "P3"}, map="sold")
    assert "(27,5 %) de moins que le premier prix demandé" in fr["summary"]
    s = state("active", diff_min_pct=5, diff_direction="up", diff_basis="last")
    out = engine.run_action(active, s, {"type": "focus", "mls": "A6"})
    assert "the last change was $50,000 (10.0%) up" in out["summary"]
    plain = engine.run_action(active, {}, {"type": "focus", "mls": "A6"})
    assert "last change was" not in plain["summary"] and "change" not in plain["results"][0]


# ---------------- market questions --------------------------------------------------------------------------------------

def market_sales():
    return sold_fixture.sold_tables(PCT_SALES)


def ask_market(corpus, **kw):
    market = {"metrics": ["count"], "period": "all_time"}
    return stats.compute(corpus, state(corpus.map, market=market, **kw))


def test_a_market_question_applies_the_percentage(sold, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 1)
    out = ask_market(sold, diff_min_pct=10, diff_direction="down", diff_basis="last")
    assert out["stats"]["count"] == 3
    assert out["summary"].startswith("Sales that went at least 10% under the final asking price, in Ottawa, ")
    assert "(3 sales collected)" in out["summary"]
    assert {"key": "unknown_dropped", "filter": "sold_diff_pct", "n": 2} in out["notes"]
    assert ask_market(sold, diff_min_pct=10, diff_direction="down", diff_basis="original")["stats"]["count"] == 4
    assert ask_market(sold, diff_min_pct=5, diff_max_pct=15, diff_direction="up", diff_basis="last")["stats"]["count"] == 2
    none = ask_market(sold, diff_min_pct=40, diff_direction="down", diff_basis="last")
    assert none["stats"]["count"] == 0 and none["summary"].startswith("No sales match")
    fr = ask_market(sold, diff_min_pct=10, diff_direction="down", diff_basis="last", language="fr")
    assert fr["summary"].startswith("Ventes au moins 10 % sous le dernier prix demandé, à Ottawa, ")
    assert "Sales in Ottawa" in ask_market(sold)["summary"]                   # without one: the sentence as before


def test_the_market_count_equals_the_search(sold, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 1)
    for kw in (dict(diff_min_pct=10, diff_direction="down", diff_basis="last"),
               dict(diff_max_pct=7, diff_basis="original")):
        assert ask_market(sold, **kw)["stats"]["count"] == retrieve.retrieve(sold, state(**kw)).matched


def test_a_market_question_applies_price_cut(sold, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 1)
    assert ask_market(sold, price_cut=True)["stats"]["count"] == retrieve.retrieve(sold, state(price_cut=True)).matched


def test_a_market_question_on_the_active_map_applies_it_to_the_sales(nb, monkeypatch):
    monkeypatch.setattr(stats, "MIN_MONTH_SALES", 1)
    tables = active_fixture.tables()
    tables["sold"]["sold_vs_last_list"] = [0, -100_000, 0, 20_000, -20_000, 0, 0]       # 500k - (-100k): 16.7% under
    corpus = data.build_corpus(tables, nb)
    model, _ = fake(criteria_out={"diff_min_pct": 10, "diff_direction": "down", "diff_basis": "last",
                                  "market": {"metrics": ["count"], "period": "all_time"}})
    out = engine.run_turn(corpus, model, "how many sold 10% under asking?")
    assert out["route"] == "market_stats" and out["stats"]["count"] == 1
    assert "at least 10% under the final asking price" in out["summary"]
    assert not criteria.has_diff(out["state"])                      # the search the visitor built stays as it was


def test_percentages_in_words():
    s = state(diff_min_pct=8, diff_max_pct=12, diff_direction="up", diff_basis="original")
    assert text.diff_phrase(s) == "between 8% and 12% over the first asking price"
    assert text.diff_phrase(s, "fr") == "entre 8 % et 12 % au-dessus du premier prix demandé"
    assert text.diff_phrase(state(diff_max_pct=5, diff_basis="last")) == "at most 5% from the final asking price"
    assert cards.change_words({"basis": "last", "amount": 0.0, "pct": 0.0}, "sold") == "at the asking price (0.0%)"
