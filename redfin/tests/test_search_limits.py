"""Bedroom and price limits (D55): the words of the message decide which way each number points. Offline, fake model."""
import json

import pytest

from redfin.search import criteria, data, engine, limits, relax, text
from redfin.search.eval import harness
from test_search import corpus, fake, nb, state, tables  # noqa: F401  (fixtures)

BUG = "show me a house with minimum 4 rooms that is less than 700k"


def asked(beds_min=None, beds_max=None, min_price=None, max_price=None):
    found = dict(beds_min=beds_min, beds_max=beds_max, min_price=min_price, max_price=max_price)
    return {k: v for k, v in found.items() if v is not None}


# ---------------- reading the message ----------------------------------------------------------------------------------

@pytest.mark.parametrize("message, expected", [
    (BUG, asked(beds_min=4, max_price=700_000)),
    ("minimum 4 rooms less than 700k", asked(beds_min=4, max_price=700_000)),
    ("at least 4 bedrooms under 700k", asked(beds_min=4, max_price=700_000)),
    ("4+ beds max 700k", asked(beds_min=4, max_price=700_000)),
    ("4 bedrooms or more, below $700,000", asked(beds_min=4, max_price=700_000)),
    ("up to 3 bedrooms", asked(beds_max=3)),
    ("no more than 3 beds over 500k", asked(beds_max=3, min_price=500_000)),
    ("exactly 2 bedrooms", asked(beds_min=2, beds_max=2)),
    ("au moins 4 chambres à moins de 700 000 $", asked(beds_min=4, max_price=700_000)),
    # bedrooms, other wordings
    ("4 bedrooms", asked(beds_min=4)),
    ("a four bedroom house", asked(beds_min=4)),
    ("4br in Kanata", asked(beds_min=4)),
    ("4 rooms", asked(beds_min=4)),
    ("4 or more rooms", asked(beds_min=4)),
    ("4 beds and up", asked(beds_min=4)),
    ("no less than 4 bedrooms", asked(beds_min=4)),
    ("not fewer than four bedrooms", asked(beds_min=4)),
    ("at least one bedroom", asked(beds_min=1)),
    ("4 bedrooms minimum", asked(beds_min=4)),
    ("minimum of 4 bedrooms", asked(beds_min=4)),
    ("more than 3 bedrooms", asked(beds_min=4)),
    ("fewer than 4 bedrooms", asked(beds_max=3)),
    ("3 bedrooms or fewer", asked(beds_max=3)),
    ("3 beds max", asked(beds_max=3)),
    ("max 3 rooms", asked(beds_max=3)),
    ("3 to 4 bedrooms", asked(beds_min=3, beds_max=4)),
    ("between 3 and 4 bedrooms", asked(beds_min=3, beds_max=4)),
    ("3-4 bed townhouse", asked(beds_min=3, beds_max=4)),
    # French
    ("4 chambres et plus", asked(beds_min=4)),
    ("4 chambres ou plus, 700 000 $ maximum", asked(beds_min=4, max_price=700_000)),
    ("minimum 4 chambres, moins de 700k", asked(beds_min=4, max_price=700_000)),
    ("Maison de 3 chambres à Orléans avec une grande cour, moins de 800 000 $", asked(beds_min=3, max_price=800_000)),
    ("au plus 3 chambres", asked(beds_max=3)),
    ("pas plus de 3 chambres, plus de 500 000$", asked(beds_max=3, min_price=500_000)),
    ("au moins quatre chambres à coucher jusqu'à 700 k$", asked(beds_min=4, max_price=700_000)),
    ("exactement 2 chambres", asked(beds_min=2, beds_max=2)),
    ("entre 600 000 $ et 800 000 $", asked(min_price=600_000, max_price=800_000)),
    ("plus de 1,2 M$", asked(min_price=1_200_000)),
    # price forms
    ("under $700K", asked(max_price=700_000)),
    ("less than 700000", asked(max_price=700_000)),
    ("700k or less", asked(max_price=700_000)),
    ("$700,000 max", asked(max_price=700_000)),
    ("max price 700k", asked(max_price=700_000)),
    ("budget max 700k", asked(max_price=700_000)),
    ("< 700k", asked(max_price=700_000)),
    ("over 1.2M", asked(min_price=1_200_000)),
    ("at least $500k", asked(min_price=500_000)),
    ("700k+", asked(min_price=700_000)),
    ("between 500 and 700k", asked(min_price=500_000, max_price=700_000)),
    ("$500,000 - $700,000", asked(min_price=500_000, max_price=700_000)),
    ("min 500k max 700k", asked(min_price=500_000, max_price=700_000)),
    ("500k min 700k max", asked(min_price=500_000, max_price=700_000)),
    # a word stays with the number it touches
    ("3 beds under 700k", asked(beds_min=3, max_price=700_000)),
    ("under 700k, at least 4 bedrooms", asked(beds_min=4, max_price=700_000)),
    ("less than 700k minimum 4 rooms", asked(beds_min=4, max_price=700_000)),
    ("4 bedrooms minimum 700k max", asked(beds_min=4, max_price=700_000)),
    ("4 beds max under 700k", asked(beds_max=4, max_price=700_000)),
    ("up to 3 bedrooms and at least 2 bathrooms", asked(beds_max=3)),
    ("2 baths, 4 beds", asked(beds_min=4)),
    ("4+ bedrooms with condo fees under $500 a month", asked(beds_min=4)),
    ("3 bedrooms and up to 700k", asked(beds_min=3, max_price=700_000)),
    ("4 bedrooms and under 700k", asked(beds_min=4, max_price=700_000)),
    ("4 bedrooms and over 500k", asked(beds_min=4, min_price=500_000)),
    ("3 bedrooms or less than 700k", asked(beds_min=3, max_price=700_000)),
    ("something with 4 bedrooms, nothing over 700k", asked(beds_min=4, max_price=700_000)),
    ("nothing under 500k", asked(min_price=500_000)),
    ("I can't spend more than 700k", asked(max_price=700_000)),
    ("rien au-dessus de 700 000 $", asked(max_price=700_000)),
    ("au moins 2 chambres sous les 500 000 $", asked(beds_min=2, max_price=500_000)),
    ("at least 4 bathrooms, 2 bathrooms minimum 3 bedrooms", asked(beds_min=3)),
])
def test_read_limits(message, expected):
    assert limits.read_limits(message) == expected


@pytest.mark.parametrize("message", [
    "show me condos in Kanata",
    "cheaper", "make it 600k", "around 500k", "what about Kanata?", "make it 10%",
    "remove the 4 bedroom minimum", "I don't need 4 bedrooms anymore", "forget the under 700k limit",
    "I don't want more than 3 bedrooms", "pas besoin de 4 chambres",
    "3+1 bedrooms",                                       # Ontario notation: 3 up, 1 down
    "a room for an office", "with one room for a gym", "une chambre d'amis",
    "2 bathrooms", "3 full baths", "1 dining room", "4 car garage",
    "condo fees under $500", "taxes below $5,000", "with 100k down", "I make 150k a year", "a 500k mortgage",
    "reduced by more than $50,000", "sold $60,000 over asking", "at least 10% under asking",
    "within 500 m of a station", "under 1 km from the train",
    "don't show me anything over 700k",                   # turned around by the negation: the model's call
    "2 bed max 2 bath",                                   # whose maximum?
    "my current place has 2 bedrooms, I want 4",
])
def test_read_limits_stays_out_when_it_is_not_a_limit(message):
    assert limits.read_limits(message) == {}


def test_a_part_of_the_home_or_a_removed_count_is_not_a_requirement():
    assert limits.read_limits("4 bedrooms with 1 bedroom in the basement") == asked(beds_min=4)
    assert limits.read_limits("instead of 4 bedrooms, 3 bedrooms") == asked(beds_min=3)
    assert limits.read_limits("2 or 3 bedroom, or maybe 5 bedrooms") == {}         # two minimums: the model's call


def test_a_word_that_could_go_either_way_is_left_to_the_model():
    assert "min_price" not in limits.read_limits("700k minimum 4 beds")
    assert "max_price" not in limits.read_limits("700k minimum 4 beds")
    assert limits.read_limits("4 beds minimum 700k") == asked(beds_min=4)


# ---------------- correcting the model's state -------------------------------------------------------------------------

@pytest.mark.parametrize("model_out", [
    dict(beds_max=4, max_price=700_000),                       # "4 or fewer": the reported bug
    dict(beds_min=4, beds_max=4, max_price=700_000),           # a stray maximum
    dict(max_price=700_000),                                   # the bedrooms dropped
    dict(beds_max=4, min_price=700_000),                       # the price flipped too
    dict(beds_min=4, max_price=700_000),                       # already right
])
def test_the_reported_sentence_whatever_the_model_returned(model_out):
    out = limits.apply_limits(state(**model_out), BUG)
    assert (out["beds_min"], out["beds_max"], out["min_price"], out["max_price"]) == (4, None, None, 700_000)


def test_without_a_bedroom_or_price_phrase_the_model_is_believed():
    model_out = state(beds_min=2, beds_max=3, max_price=540_000)
    assert limits.apply_limits(model_out, "cheaper") == model_out


@pytest.mark.parametrize("previous, model_out, message, expected", [
    # the follow-up of the request: an earlier maximum gives way to a higher minimum
    (dict(beds_min=4, max_price=700_000), dict(beds_max=5, max_price=700_000), "make it at least 5 bedrooms",
     (5, None, None, 700_000)),
    (dict(beds_max=4), dict(beds_min=5, beds_max=4), "make it at least 5 bedrooms", (5, None, None, None)),
    (dict(beds_min=4, beds_max=4), dict(beds_min=3, beds_max=4), "at least 3 bedrooms", (3, None, None, None)),
    # an earlier turn's own limit that still leaves room is kept
    (dict(beds_max=5), dict(beds_min=3, beds_max=5), "at least 3 bedrooms", (3, 5, None, None)),
    (dict(max_price=700_000), dict(min_price=500_000, max_price=700_000), "at least 500k",
     (None, None, 500_000, 700_000)),
    # the model read the new cap as exact: the stray minimum goes
    ({}, dict(beds_min=3, beds_max=3), "up to 3 bedrooms", (None, 3, None, None)),
    (dict(min_price=800_000), dict(min_price=800_000, max_price=700_000), "under 700k", (None, None, None, 700_000)),
])
def test_follow_ups(previous, model_out, message, expected):
    out = limits.apply_limits(state(**model_out), message, state(**previous))
    assert (out["beds_min"], out["beds_max"], out["min_price"], out["max_price"]) == expected


@pytest.mark.parametrize("extra", [
    dict(focus={"kind": "cheapest", "rank": 0, "address": ""}), dict(command="undo"), dict(market={"metrics": []}),
])
def test_turns_that_are_not_a_search_are_left_alone(extra):
    model_out = state(**extra)
    assert limits.apply_limits(model_out, "does the 4 bedroom one have a pool?") == model_out


def test_extract_applies_the_limits_on_both_maps():
    wrong = criteria.to_wire(state(beds_max=4, max_price=700_000))
    model, _ = fake(criteria_out=wrong)
    out, _ = criteria.extract(model, BUG)
    assert (out["beds_min"], out["beds_max"], out["max_price"]) == (4, None, 700_000)
    for map in criteria.MAPS:
        cleaned = criteria.clean_state(criteria.to_wire(criteria.normalise({"beds_max": 4}, map), map), BUG, map=map)
        assert (cleaned["beds_min"], cleaned["beds_max"], cleaned["max_price"]) == (4, None, 700_000)


def test_both_prompts_state_the_bedroom_rule():
    for prompt in (criteria.SYSTEM, criteria.SOLD_SYSTEM, criteria.SYSTEM_PCT, criteria.SOLD_SYSTEM_PCT):
        assert "A bedroom count is a MINIMUM by default" in prompt
        assert '"minimum 4 rooms less than 700k" -> beds_min 4, max_price 700000' in prompt


@pytest.mark.parametrize("path, map", [(harness.REQUESTS, "active"), (harness.REQUESTS_SOLD, "sold")])
def test_the_guard_agrees_with_every_gold_expectation_of_the_eval(path, map):
    for request in json.loads(path.read_text(encoding="utf-8"))["requests"]:
        previous = None
        for turn in request["turns"]:
            expect = turn["expect"]
            gold = criteria.empty_state(map)
            gold.update(expect["hard"])
            if expect.get("focus"):
                gold["focus"] = {"kind": expect["focus"]}
            if expect["route"] == "market_stats":
                gold["market"] = {"metrics": [], "period": "this_year"}
            assert limits.apply_limits(gold, turn["message"], previous) == gold, (request["id"], turn["message"])
            previous = gold


def test_the_reported_sentence_is_in_both_request_sets():
    for path in (harness.REQUESTS, harness.REQUESTS_SOLD):
        requests = json.loads(path.read_text(encoding="utf-8"))["requests"]
        limit_requests = [r for r in requests if r["category"] == "limits"]
        assert len(limit_requests) >= 3
        for r in limit_requests:
            gold = r["turns"][0]["expect"]["hard"]
            assert limits.read_limits(r["turns"][0]["message"]) == {k: gold[k] for k in ("beds_min", "max_price")}


# ---------------- end to end: retrieval, relaxation, reply -------------------------------------------------------------

def _homes(corpus, mls_list):
    rows = corpus.frame.set_index("mls")
    return [(int(rows.at[m, "beds"]), int(rows.at[m, "list_price"])) for m in mls_list]


def test_every_listing_returned_has_the_beds_and_the_price(corpus):
    model, _ = fake(criteria_out=criteria.to_wire(state(beds_max=4, max_price=700_000)))     # the model gets it wrong
    out = engine.run_turn(corpus, model, BUG)
    assert out["results"] and out["matched_mls"]
    shown = [r["mls"] for r in out["results"]] + out["matched_mls"]
    assert all(beds >= 4 and price <= 700_000 for beds, price in _homes(corpus, shown))
    assert [c["label"] for c in out["chips"]] == ["≤ $700K", "4+ beds"]
    assert "Filters: 4+ bedrooms, up to $700,000." in out["headline"]


@pytest.mark.parametrize("wanted", [
    dict(beds_min=4, max_price=620_000),                  # one 4+ home is just over (+5% used to show it)
    dict(beds_min=4, max_price=450_000),
    dict(beds_min=7, max_price=700_000),                  # a 6-bed exists (beds -1 used to show it)
    dict(beds_min=4, max_price=620_000, areas=["Alpha"]),
])
def test_relaxation_never_loosens_bedrooms_or_price(corpus, wanted):
    found, effective, applied = relax.relax(corpus, state(**wanted))
    assert found.matched == 0
    for key in ("beds_min", "beds_max", "min_price", "max_price"):
        assert effective[key] == state(**wanted)[key]
    assert [a["key"] for a in applied] == (["relax_area"] if "areas" in wanted else [])
    model, _ = fake(criteria_out=state(**wanted))
    out = engine.run_turn(corpus, model, "show me what there is")
    assert out["route"] == "no_match" and out["results"] == [] and "Filters:" in out["headline"]


def test_a_widened_area_keeps_the_bedrooms_and_the_price(nb):
    near = tables()
    near["listings"].loc[near["listings"]["mls"] == "B1", "longitude"] = 1.01        # just past Alpha's edge
    corpus = data.build_corpus(near, nb)
    found, effective, applied = relax.relax(corpus, state(areas=["Alpha"], beds_min=5, max_price=700_000))
    assert [text.render(a) for a in applied] == ["area widened by about 2 km"]
    assert [corpus.frame.mls[p] for p in found.positions] == ["B1"]
    assert (effective["beds_min"], effective["max_price"]) == (5, 700_000)


HALF, SEVEN = (text.money(v, "fr") for v in (500_000, 700_000))       # French thousands use a narrow space


@pytest.mark.parametrize("filters, en, fr", [
    (dict(beds_min=4, max_price=700_000), "4+ bedrooms, up to $700,000", f"4 chambres et plus, jusqu'à {SEVEN}"),
    (dict(beds_max=3, min_price=500_000), "up to 3 bedrooms, from $500,000", f"au plus 3 chambres, à partir de {HALF}"),
    (dict(beds_min=2, beds_max=2), "exactly 2 bedrooms", "exactement 2 chambres"),
    (dict(beds_min=3, beds_max=4, min_price=500_000, max_price=700_000), "3 to 4 bedrooms, $500,000 to $700,000",
     f"de 3 à 4 chambres, de {HALF} à {SEVEN}"),
    (dict(garage=True), "", ""),
])
def test_limits_phrase(filters, en, fr):
    assert text.limits_phrase(state(**filters)) == en
    assert text.limits_phrase(state(**filters), "fr") == fr


def test_the_sold_reply_names_the_sold_price():
    assert text.limits_phrase(state(max_price=700_000), map="sold") == "sold price up to $700,000"
