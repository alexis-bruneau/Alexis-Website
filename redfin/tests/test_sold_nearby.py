""""Sold nearby" (D38): the building key, the tiers, widening, the 2-sale minimum, the focus rules, the wording and the
chat turns. Made-up sales; no network, no model."""
import json
import math
from types import SimpleNamespace

import pandas as pd
import pytest

from redfin.analytics.sale_filters import apply_sale_filters
from redfin.search import criteria, engine, nearby, similar

END = pd.Timestamp("2026-11-28")
LAT, LNG = 45.4200, -75.7000
M_PER_DEG = 111_195.0


def north(metres):
    """A latitude `metres` north of the home."""
    return LAT + metres / M_PER_DEG


def sale(address="1 Far Rd", metres=100, price=600_000, days=30, beds=2, baths=1, group="Condo", nid=1, diff=0,
         mls=None, lng=LNG):
    return {"address": address, "latitude": north(metres), "longitude": lng, "price": price,
            "sold_date": END - pd.Timedelta(days=days), "beds": beds, "baths": baths, "group": group,
            "ptype": {"Condo": "Condo/Co-Op", "Townhome": "Townhouse"}.get(group, "Single Family Residential"),
            "neighbourhood_id": nid, "diff_last": diff, "dom": 10, "mls": mls or f"S-{address}-{days}",
            "building_key": similar.building_key(address)}


def sold(*rows):
    """The sales plus one old far-away condo dated END, so the window always ends on END."""
    anchor = sale("999 Anchor Way", metres=90_000, days=0, group="Single-family", nid=99)
    return pd.DataFrame([anchor, *rows])


def home(address="1203-90 Sample St", group="Condo", beds=2, baths=2, nid=1, **extra):
    return {"mls": "H1", "address": address, "latitude": LAT, "longitude": LNG, "beds": beds, "baths": baths,
            "group": group, "neighbourhood_id": nid, **extra}


# ---------------- the building key -------------------------------------------------------------------------------------

@pytest.mark.parametrize("address", [
    "1203-90 Sample St", "90 Sample St #1203", "Unit 1203 90 Sample St", "Unit 1203, 90 Sample St",
    "Unit 1203 - 90 Sample St", "#1203-90 Sample St", "90 Sample St Unit 1203", "90 Sample St Apt 4",
    "90 Sample St Unit 2F", "90 Sample St Unit A/B", "90 Sample St Ph 804", "PH4-90 Sample St", "90 SAMPLE STREET",
    "90 Sample St.", "1203 - 90 Sample St Unit D", "90 Sample St Suite 200",
])
def test_every_unit_form_gives_the_building(address):
    assert similar.building_key(address) == "90 sample st"


@pytest.mark.parametrize("address,key", [
    ("374-378 Montfort St", "374-378 montfort st"),            # a civic range is one property
    ("208 - 210 Renouf Ave", "208-210 renouf ave"),
    ("259-257 Bradley Ave", "259-257 bradley ave"),
    ("16-50 Greenbank Rd", "50 greenbank rd"),                 # unit 16 of number 50
    ("38 - 1520 Beaverpond Dr Unit D", "1520 beaverpond dr"),
    ("754 St. Andre Dr Unit 77B", "754 st andre dr"),
    ("20 The Driveway Ave #605", "20 the driveway ave"),
    ("90 Sample St N", "90 sample st n"),
    ("158C Mcarthur Ave Ph 4", "158c mcarthur ave"),
])
def test_building_key_forms_seen_in_the_data(address, key):
    assert similar.building_key(address) == key


@pytest.mark.parametrize("address", [None, "", float("nan"), "Sample St", "Lot 5 Sample Rd"])
def test_no_civic_number_means_no_key(address):
    assert similar.building_key(address) is None


def test_different_numbers_are_different_buildings():
    assert similar.building_key("90 Sample St #1") != similar.building_key("92 Sample St #1")
    assert similar.street_key("18 Example St") == similar.street_key("35 Example Street")


# ---------------- tiers ------------------------------------------------------------------------------------------------

def test_tiers_in_order_and_only_the_same_property_group():
    frame = sold(
        sale("12 Hood Rd", metres=2000, nid=1, beds=3),                  # tier 3
        sale("20 Close Ave", metres=180),                                # tier 2
        sale("604-90 Sample St", metres=60, days=20),                    # tier 1: same address, 60 m
        sale("5 Next Door Rd", metres=10),                               # tier 1: within 25 m
        sale("1 Town Row", metres=20, group="Townhome"),                 # another type: never
        sale("1507-90 Sample St", metres=5, group="Townhome"))
    out = similar.pick_similar(frame, home())
    assert [(r["address"], r["tier"], r["why"]) for r in out["matches"]] == [
        ("604-90 Sample St", 1, "building"), ("5 Next Door Rd", 1, "building"), ("20 Close Ave", 2, "distance"),
        ("12 Hood Rd", 3, "distance")]
    assert len(out["rows"]) == 3 and out["months"] == 6 and not out["widened"]


def test_same_building_is_for_condos_only():
    frame = sold(*[sale(f"{n}-90 Sample St", metres=5, group="Townhome") for n in (1, 2, 3)])
    out = similar.pick_similar(frame, home(group="Townhome"))
    assert {r["tier"] for r in out["rows"]} == {2} and {r["why"] for r in out["rows"]} == {"address"}


def test_the_same_address_far_away_is_another_building():
    out = similar.pick_similar(sold(sale("604-90 Sample St", metres=5000, nid=2)), home())
    assert out["rows"] == [] and out["why_none"] == "no_match"


def test_same_street_is_named():
    out = similar.pick_similar(sold(sale("18 Example St", metres=200, group="Townhome")),
                               home("35 Example St", group="Townhome"))
    assert out["rows"][0]["why"] == "street"


def test_within_a_tier_distance_then_beds_and_baths_then_age():
    frame = sold(sale("3 C Rd", metres=300), sale("1 A Rd", metres=100, beds=1, days=5),
                 sale("2 B Rd", metres=100, beds=2, days=50), sale("4 D Rd", metres=100, beds=2, days=20))
    assert [r["address"] for r in similar.pick_similar(frame, home())["matches"]] == [
        "4 D Rd", "2 B Rd", "1 A Rd", "3 C Rd"]


def test_in_the_building_distance_does_not_outrank_a_closer_match():
    frame = sold(sale("1-90 Sample St", metres=2, beds=1, baths=1), sale("2-90 Sample St", metres=20, beds=2, baths=2))
    assert similar.pick_similar(frame, home())["rows"][0]["address"] == "2-90 Sample St"


def test_tier_3_needs_the_neighbourhood_and_beds_within_one():
    frame = sold(sale("1 Near Beds Rd", metres=4000, beds=3, nid=1), sale("2 Far Beds Rd", metres=4000, beds=4, nid=1),
                 sale("3 Other Hood Rd", metres=4000, beds=2, nid=2), sale("4 No Beds Rd", metres=4000, beds=None, nid=1))
    assert [r["address"] for r in similar.pick_similar(frame, home())["matches"]] == ["1 Near Beds Rd"]


def test_unassigned_neighbourhoods_never_match_each_other():
    out = similar.pick_similar(sold(sale("1 Rural Rd", metres=8000, nid=0)), home(nid=0))
    assert out["rows"] == []


# ---------------- the window and widening -------------------------------------------------------------------------------

def test_three_recent_matches_stay_in_six_months_without_the_3_km_tier():
    frame = sold(*[sale(f"{i} Close Rd", metres=100 + i) for i in range(3)],
                 sale("9 Old Rd", metres=10, days=300), sale("8 Wide Rd", metres=2000, nid=2, days=10))
    out = similar.pick_similar(frame, home())
    assert not out["widened"] and out["months"] == 6
    assert {r["address"] for r in out["matches"]} == {"0 Close Rd", "1 Close Rd", "2 Close Rd"}


def test_fewer_than_three_widens_to_12_months_and_3_km():
    frame = sold(sale("1 Recent Rd", days=30), sale("2 Recent Rd", days=40), sale("3 Older Rd", days=300),
                 sale("4 Wide Rd", metres=2500, nid=2, days=20), sale("5 Too Far Rd", metres=3500, nid=2),
                 sale("6 Wide Beds Rd", metres=2500, nid=2, beds=4), sale("7 Ancient Rd", days=400))
    out = similar.pick_similar(frame, home())
    assert out["widened"] and out["months"] == 12
    assert [(r["address"], r["tier"]) for r in out["matches"]] == [
        ("1 Recent Rd", 2), ("2 Recent Rd", 2), ("3 Older Rd", 2), ("4 Wide Rd", 4)]


def test_the_window_ends_on_the_latest_sale_and_starts_the_day_after_six_months_before():
    assert similar.window_start(END, 6) == pd.Timestamp("2026-05-29")
    frame = sold(sale("1 Edge Rd", days=(END - pd.Timestamp("2026-05-29")).days), sale("2 In Rd"), sale("3 In Rd"))
    out = similar.pick_similar(frame, home())
    assert not out["widened"] and len(out["rows"]) == 3


@pytest.mark.parametrize("frame,changes,why", [
    (None, {}, "no_data"), (sold(sale()), {"latitude": None}, "no_location"),
    (sold(sale()), {"group": "Other"}, "other_type"), (sold(), {}, "no_match")])
def test_why_there_is_nothing(frame, changes, why):
    out = similar.pick_similar(frame, {**home(), **changes})
    assert out["rows"] == [] and out["why_none"] == why


def test_the_home_itself_and_a_double_entry_are_not_repeated():
    frame = sold(sale("1 Mine Rd", mls="H1"), sale("2 Twice Rd", mls="X1"), sale("2 Twice Rd", mls="X2"))
    assert [r["address"] for r in similar.pick_similar(frame, home())["matches"]] == ["2 Twice Rd"]


def test_percent_of_asking_and_implausible_values():
    assert similar.pct_of_asking(606_000, 6_000) == pytest.approx(101.0)
    assert similar.pct_of_asking(606_000, None) is None
    assert similar.pct_of_asking(606_000, 600_000) is None             # asking $6,000: bad data, as on the sold map


def test_all_n_on_the_sold_map_counts_what_the_sold_map_shows():
    frame = sold(*[sale(f"{i} Close Rd", metres=100 * i) for i in range(1, 5)],
                 sale("9 Outside Rd", metres=900), sale("8 House Rd", metres=50, group="Single-family"))
    out = similar.pick_similar(frame, home())
    area = out["area"]
    assert area["radius_km"] == 0.5 and area["total"] == 4
    shown = apply_sale_filters(frame, {"ptypes": [area["group"]], "sold_start": area["start"].date().isoformat(),
                                       "sold_end": area["end"].date().isoformat()})
    inside = shown[similar.distances_m(shown, area["latitude"], area["longitude"]) <= area["radius_km"] * 1000]
    assert len(inside) == area["total"]


def test_the_circle_grows_to_hold_a_far_row():
    out = similar.pick_similar(sold(sale("1 Hood Rd", metres=1234)), home())
    assert out["area"]["radius_km"] == 1.3


# ---------------- focus ------------------------------------------------------------------------------------------------

def ctx(picked=None, kind="none", mls=()):
    return {"picked": picked, "answer": {"kind": kind, "mls": list(mls)}}


@pytest.mark.parametrize("context,kind,mls", [
    (ctx(), "none", []),
    (ctx("A1"), "one_home", ["A1"]),
    (ctx("A1", "results", ["B1", "B2"]), "one_home", ["A1"]),        # a click beats the last answer
    (ctx("A1", "compare", ["B1", "B2"]), "one_home", ["A1"]),
    (ctx(["A1", "A2"]), "several", ["A1", "A2"]),                    # one pin, several homes
    (ctx(["A1"]), "one_home", ["A1"]),
    (ctx(None, "one_home", ["B1"]), "one_home", ["B1"]),
    (ctx(None, "results", ["B1", "B2", "B3", "B4"]), "results", ["B1", "B2", "B3"]),
    (ctx(None, "results", ["B1"]), "one_home", ["B1"]),
    (ctx(None, "compare", ["B1", "B2"]), "compare", ["B1", "B2"]),
    (ctx(None, "compare", ["B1", "B2", "B3"]), "compare", ["B1", "B2", "B3"]),
    (ctx(None, "compare", ["B1"]), "none", []),
    (ctx(None, "which", ["B1", "B2"]), "which", ["B1", "B2"]),
    (ctx(None, "nonsense", ["B1"]), "none", []),
    ({"picked": 7, "answer": "x"}, "one_home", ["7"]),
    ("junk", "none", []),
])
def test_focus_rules(context, kind, mls):
    assert nearby.focus(context) == {"kind": kind, "mls": mls}


@pytest.mark.parametrize("out,kind,mls", [
    ({"route": "one_home", "results": [{"mls": "A"}]}, "one_home", ["A"]),
    ({"route": "ui_action", "route_after_action": "one_home", "results": [{"mls": "A"}]}, "one_home", ["A"]),
    ({"route": "filters_only", "matched_mls": ["A", "B", "C", "D"], "results": [{"mls": "A"}, {"mls": "B"}]},
     "results", ["A", "B"]),
    ({"route": "filters_only", "matched_mls": ["A"], "results": [{"mls": "A"}]}, "one_home", ["A"]),
    ({"route": "no_match", "matched_mls": [], "results": []}, "none", []),
    ({"route": "market_stats", "matched_mls": None}, "none", []),
    ({"route": "similar_sales", "sold_focus": {"kind": "which", "mls": ["A"]}}, "which", ["A"]),
])
def test_what_an_answer_was_about(out, kind, mls):
    assert nearby.answer_focus(out) == {"kind": kind, "mls": mls}


# ---------------- offers and blocks -------------------------------------------------------------------------------------

def corpus(sales, homes=None):
    homes = homes or [("H1", "1203-90 Sample St", "Condo", 0), ("H2", "35 Example St", "Townhouse", 6000),
                      ("H3", "7 Lonely Rd", "Condo", 60_000)]
    frame = pd.DataFrame([{"mls": m, "address": a, "property_type_name": t, "latitude": north(d), "longitude": LNG,
                           "beds": 2.0, "baths": 2.0, "neighbourhood_id": 1 if d < 50_000 else 50,
                           "neighbourhood_name": "Alpha", "neighbourhood": "Alpha", "city": "Ottawa",
                           "days_on_market": 3.0, "list_price": 600_000.0} for m, a, t, d in homes])
    places = SimpleNamespace(ids=[1, 2], names=["Alpha", "Beta"])
    return SimpleNamespace(frame=frame, sold=sales, neighbourhoods=places, as_of="2026-11-29", size=len(frame))


BUILDING = (sale("1507-90 Sample St", metres=3, price=641_000, days=41, diff=1_100, beds=2, baths=2),
            sale("604-90 Sample St", metres=3, price=598_000, days=118, diff=-11_000),
            sale("1102-75 Demo Ave", metres=180, price=615_500, days=62, diff=-4_400, baths=2))


def test_offer_and_block_for_one_home():
    out = nearby.offer_for(corpus(sold(*BUILDING)), nearby.focus(ctx("H1")))
    assert out["offer"] == {"key": "home:H1", "title": "Sold near 1203-90 Sample St · 3 sales",
                            "line": "2 in this building · from $598K to $641K",
                            "short_line": "2 in this building · $598K–$641K"}
    block = out["block"]
    assert block["title"] == "Sold nearby · 1203-90 Sample St" and block["period"] == "last 6 months"
    assert [r["why"] for r in block["rows"]] == ["Same building", "Same building", "180 m"]
    first = block["rows"][0]
    assert (first["price"], first["pct"], first["under_asking"], first["sold"], first["home"]) == (
        "$641,000", "100.2%", False, "Sold Oct 18", "2 bd · 2 ba")
    assert block["rows"][1]["under_asking"] is True
    assert block["stack"] == "2 sold in this building" and block["pins"] == "Sold pins · 3"
    assert block["footer"] == "Open on the Sold map" and block["map_button"] == "Show the 3 sales on the map"
    assert block["link"].startswith("/ottawa_map#sn=1&lat=45.420000") and "type=Condo" in block["link"]
    assert "from=2026-05-29" in block["link"] and "to=2026-11-28" in block["link"] and "r=0.5" in block["link"]


def test_the_footer_counts_more_sales_than_the_rows():
    extra = [sale(f"{i} More Rd", metres=300 + i) for i in range(4)]
    block = nearby.offer_for(corpus(sold(*BUILDING, *extra)), nearby.focus(ctx("H1")))["block"]
    assert block["footer"] == "All 7 on the Sold map" and len(block["rows"]) == 3


def test_an_offer_needs_two_sales():
    one = corpus(sold(BUILDING[0]))
    assert nearby.offer_for(one, nearby.focus(ctx("H1"))) == {
        "focus": {"kind": "one_home", "mls": ["H1"]}, "offer": None, "block": None}
    two = corpus(sold(BUILDING[0], BUILDING[1]))
    offer = nearby.offer_for(two, nearby.focus(ctx("H1")))["offer"]
    assert offer["title"].endswith("· 2 sales") and "12 months" in offer["line"]       # 2 < 3: widened, and says so
    block = nearby.offer_for(two, nearby.focus(ctx("H1")))["block"]
    assert block["period"] == "widened to 12 months"


@pytest.mark.parametrize("focused", [ctx("H3"), ctx("NOPE"), ctx(), ctx(["H1", "H2"]), ctx(None, "which", ["H1"])])
def test_no_offer_without_a_match_or_a_single_home(focused):
    out = nearby.offer_for(corpus(sold(*BUILDING)), nearby.focus(focused))
    assert out["offer"] is None and out["block"] is None


def test_widened_rows_are_marked_far():
    sales = sold(sale("1 Wide Rd", metres=2000, nid=2, price=552_000), sale("2 Wide Rd", metres=2500, nid=2))
    out = nearby.offer_for(corpus(sales), nearby.focus(ctx("H1")))
    assert out["offer"]["line"] == "within 3 km, 12 months · from $552K to $600K"
    assert out["offer"]["short_line"] == "within 3 km, 12 mo · $552K–$600K"
    assert all(r["far"] for r in out["block"]["rows"])


SEARCH = {"ptypes": ["Townhome"], "beds_min": 3, "max_price": 700_000, "price_cut": True, "garage": True}


def town_sales():
    return sold(*[sale(f"{i} Row Cres", group="Townhome", beds=3, price=600_000 + i * 10_000, days=20 + i)
                  for i in range(5)],
                sale("7 Big Cres", group="Townhome", beds=3, price=900_000),
                sale("8 Small Cres", group="Townhome", beds=2, price=500_000))


def test_the_filters_offer_counts_the_same_filters_and_is_never_called_similar():
    out = nearby.offer_for(corpus(town_sales()), nearby.focus(ctx(None, "results", ["H1", "H2"])), SEARCH)
    block = out["block"]
    assert out["offer"]["title"] == "Sold with these filters · 5 sales"
    assert out["offer"]["line"] == "≤ $700K · 3+ beds · Townhome · last 6 months"
    assert block["summary"] == "5 townhomes sold with these filters in the last 6 months, median $620,000."
    assert any("▼ Price cut" in n and "Garage" in n for n in block["notes"])
    assert "similar" not in json.dumps(out).lower()
    assert "beds=3%2C4%2C5" in block["link"] and "max=700000" in block["link"] and "r=60" in block["link"]


@pytest.mark.parametrize("state", [{}, {"garage": True}, {"min_price": 5_000_000}, {"areas": ["Nowhere"]}])
def test_no_filters_offer_when_nothing_applies_or_sells(state):
    assert nearby.filters_block(corpus(town_sales()), state) is None


def test_an_area_filters_the_sales_and_opens_that_neighbourhood():
    sales = sold(*[sale(f"{i} Alpha Rd", nid=1) for i in range(3)], sale("9 Beta Rd", nid=2))
    block = nearby.filters_block(corpus(sales), {"areas": ["Beta"]})
    assert block["count"] == 1 and block["offer"] is None and "nb=2" in block["link"]


def test_comparison_row_says_too_few_below_two_sales():
    sales = sold(*BUILDING, sale("2 Row Rd", metres=6000, group="Townhome"))
    out = nearby.offer_for(corpus(sales), nearby.focus(ctx(None, "compare", ["H1", "H2"])))
    assert [c["text"] for c in out["block"]["cells"]] == ["$616K (3)", "too few"]
    assert out["offer"]["title"] == "Add recent sales to the comparison"


# ---------------- wording -----------------------------------------------------------------------------------------------

VERDICTS = ("good deal", "great deal", "bargain", "overpriced", "underpriced", "fair price", "cheap", "bonne affaire",
            "surévalu")


def test_the_sentence_gives_range_median_and_asking_from_the_same_rows():
    c = corpus(sold(*BUILDING))
    out = nearby.answer_home(c, criteria.empty_state(), "H1", "en")
    assert out["headline"] == ("3 similar condos sold nearby in the last 6 months, from $598,000 to $641,000 "
                               "(median $615,500), at a median 99.3% of asking.")
    assert [r["price"] for r in out["sold_block"]["rows"]] == ["$641,000", "$598,000", "$615,500"]
    assert out["select_mls"] == "H1" and out["matched_mls"] is None


def test_one_sale_is_stated_but_not_offered_and_none_says_why():
    c = corpus(sold(BUILDING[0]))
    one = nearby.answer_home(c, criteria.empty_state(), "H1", "en")
    assert one["headline"].startswith("1 similar condo sold nearby in the last 12 months, for $641,000")
    assert one["sold_block"]["offer"] is None
    none = nearby.answer_home(c, criteria.empty_state(), "H3", "en")
    assert none["sold_block"] is None and none["headline"].startswith("No similar sale: no condo close enough")


@pytest.mark.parametrize("lang", ["en", "fr"])
def test_no_verdict_words(lang):
    c = corpus(sold(*BUILDING, *town_sales().to_dict("records")))
    everything = [nearby.offer_for(c, nearby.focus(ctx("H1")), None, lang),
                  nearby.offer_for(c, nearby.focus(ctx(None, "results", ["H1", "H2"])), SEARCH, lang),
                  nearby.answer_home(c, criteria.empty_state(), "H1", lang)]
    text_out = json.dumps(everything, ensure_ascii=False, default=str).lower()
    assert not [word for word in VERDICTS if word in text_out]


def test_french():
    c = corpus(sold(*BUILDING))
    out = nearby.offer_for(c, nearby.focus(ctx("H1")), None, "fr")
    assert out["offer"]["title"].startswith("Vendu près de 1203-90 Sample St · 3 ventes")
    assert out["block"]["rows"][0]["sold"] == "Vendu 18 oct." and out["block"]["rows"][0]["why"] == "Même immeuble"


# ---------------- the chat: typed questions and buttons ------------------------------------------------------------------

@pytest.mark.parametrize("message", [
    "what did similar homes sell for?", "What did similar homes near 35 Example St sell for?",
    "comparable sales", "recent sales of similar condos", "what sold near this one?",
    "Combien se sont vendues les propriétés semblables ?"])
def test_plain_phrasings_are_recognised_without_the_model(message):
    assert nearby.SIMILAR_RE.search(message)


@pytest.mark.parametrize("message", [
    "show me similar homes for sale", "homes for sale like this", "what's the average sale price this year?",
    "3 bed townhomes under 700k", "propriétés semblables à vendre"])
def test_other_questions_are_not(message):
    assert not nearby.SIMILAR_RE.search(message)


class Model:
    """Answers the criteria call with a fixed wire state."""

    def __init__(self, state=None, similar_sales=False):
        self.wire = {**criteria.to_wire(criteria.normalise(state or {})), "similar_sales": similar_sales}
        if state and state.get("focus"):
            self.wire["focus"] = state["focus"]
        self.calls = []

    def call(self, **kwargs):
        self.calls.append(kwargs)
        return dict(self.wire), {"usd": 0.0}


def chat_turn(message, model=None, context=None, state=None):
    return engine.run_turn(corpus(sold(*BUILDING)), model or Model(), message, state=state or {}, context=context,
                           sold_nearby=True)


def test_with_one_home_in_focus_the_answer_is_its_block():
    out = chat_turn("what did similar homes sell for?", context={"sold_focus": ctx("H1")})
    assert out["route"] == "similar_sales" and out["sold_block"]["mls"] == "H1" and not out["asked_which"]
    assert out["headline"].startswith("3 similar condos")


def test_the_named_home_wins_over_the_focus():
    focused = {"kind": "address", "rank": 0, "address": "35 Example St"}
    out = chat_turn("what did similar homes near 35 Example St sell for?", Model({"focus": focused}, True),
                    {"sold_focus": ctx("H1")})
    assert out["select_mls"] == "H2"


def test_several_homes_ask_which_once_with_a_button_each_and_the_filters():
    context = {"sold_focus": ctx(None, "results", ["H1", "H2", "H3"])}
    first = chat_turn("what did similar homes sell for?", context=context, state={"ptypes": ["Condo"]})
    assert first["question"].startswith("Similar to which home?") and first["asked_which"]
    assert [b["action"] for b in first["suggestions"]] == [
        {"type": "similar", "mls": "H1"}, {"type": "similar", "mls": "H2"}, {"type": "similar", "mls": "H3"},
        {"type": "sold_filters"}]
    assert first["state"]["ptypes"] == ["Condo"] and first["sold_block"] is None
    again = chat_turn("what did similar homes sell for?", context={**context, "asked_which": True})
    assert again["question"].startswith("Click a home on the map") and again["suggestions"] == []


def test_answering_which_one_in_words_resolves_it():
    model = Model({"focus": {"kind": "shown_rank", "rank": 2, "address": ""}})
    out = chat_turn("the second one", model, {"shown_mls": ["H1", "H2"], "asked_which": True,
                                              "sold_focus": ctx(None, "which", ["H1", "H2"])})
    assert out["route"] == "similar_sales" and out["select_mls"] == "H2"


def test_the_buttons_cost_nothing():
    c = corpus(sold(*BUILDING))
    out = engine.run_action(c, {}, {"type": "similar", "mls": "H1"}, sold_nearby=True)
    assert out["route"] == "ui_action" and out["usage"] == [] and out["sold_block"]["mls"] == "H1"
    filtered = engine.run_action(c, {"ptypes": ["Condo"]}, {"type": "sold_filters"}, sold_nearby=True)
    assert filtered["sold_block"]["said"] and filtered["state"]["ptypes"] == ["Condo"]
    with pytest.raises(ValueError):
        engine.run_action(c, {}, {"type": "similar"}, sold_nearby=True)


def test_switched_off_the_buttons_are_unknown_and_the_prompt_is_unchanged():
    c = corpus(sold(*BUILDING))
    with pytest.raises(ValueError):
        engine.run_action(c, {}, {"type": "similar", "mls": "H1"})
    model = Model({"command": None})
    model.wire["command"] = "undo"
    engine.run_turn(c, model, "what did similar homes sell for?")
    assert model.calls[0]["system"] == criteria.SYSTEM and model.calls[0]["schema"] == criteria.schema()
    on = Model()
    chat_turn("what did similar homes sell for?", on)
    assert on.calls[0]["system"].startswith(criteria.SYSTEM) and "similar_sales" in on.calls[0]["schema"]["required"]
    assert "similar_sales" not in criteria.schema()["properties"]


def test_distances_match_the_haversine_of_the_maps():
    frame = sold(sale(metres=500))
    assert similar.distances_m(frame, LAT, LNG)[1] == pytest.approx(500, abs=1)
    assert math.isclose(similar.distances_m(frame, LAT, LNG)[1], 500, abs_tol=1)
