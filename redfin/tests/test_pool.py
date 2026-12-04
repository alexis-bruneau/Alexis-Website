"""Pools (D60): `pool` is a private pool, `shared_pool` a building or community one. A "pool" search matches either and
says which; "no pool" matches neither. Offline: synthetic values, no network, no Azure, no API."""
import pytest

import test_search as active_fixture
import test_sold_search as sold_fixture
from redfin.saved import run as saved_run
from redfin.search import answer, cards, criteria, data, engine, retrieve, verify
from redfin.transform import details

BUILDING = {"ASSOCIATION_AMENITIES": ["Sauna", "Indoor Pool"]}


def flags(by_ref, sub_type=None, fee=None):
    return details.pool_flags(by_ref, sub_type, fee)


# ---------------- parsing --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("by_ref, sub_type, fee, expected", [
    # a condo with a building pool, with and without Pool Features
    (BUILDING, "Condo Apartment", 700.0, (None, True)),
    ({"POOL_FEATURES": ["Outdoor Pool", "Indoor"]}, "Condo Apartment", 700.0, (None, True)),
    ({"POOL_FEATURES": ["In Ground"]}, None, 700.0, (None, True)),
    # community pools
    ({"POOL_FEATURES": ["Community"]}, "Detached", None, (None, True)),
    ({"POOL_FEATURES": ["Community", "In Ground"]}, "Att/Row/Townhouse", None, (None, True)),
    ({"COMMUNITY_FEATURES": ["Community Pool"]}, "Detached", None, (None, True)),
    ({"BLDG_AMEN3_OUT": ["Outdoor Pool"]}, "Condo Apartment", None, (None, True)),
    # POOL_YN with no Pool Features: the building's with a fee or on a condo, else the home's own
    ({"POOL_YN": ["Has Pool"]}, None, 842.07, (None, True)),
    ({"POOL_YN": ["Has Pool"]}, "Condo Townhouse", None, (None, True)),
    ({"POOL_YN": ["Has Pool"]}, None, None, (True, None)),
    ({"POOL_YN": ["Has Pool"], "COMMUNITY_FEATURES": ["Community Pool"]}, None, None, (None, True)),
    # "None", with and without a shared pool beside it
    ({"POOL_FEATURES": ["None"]}, "Detached", None, (False, None)),
    ({"POOL_FEATURES": ["None"], **BUILDING}, "Condo Apartment", 700.0, (False, True)),
    # a private pool stays private; other amenities and a pool table are not pools
    ({"POOL_FEATURES": ["In Ground"]}, "Detached", None, (True, None)),
    ({"ASSOCIATION_AMENITIES": ["Pool Table", "Sauna"], "COMMUNITY_FEATURES": ["School Bus"]}, None, 500.0,
     (None, None)),
    ({}, "Detached", None, (None, None)),
])
def test_pool_flags(by_ref, sub_type, fee, expected):
    assert flags(by_ref, sub_type, fee) == expected


def test_features_row_reads_the_amenities_and_never_the_description():
    amenity = {"ref": "ASSOCIATION_AMENITIES", "label": "Association Amenities", "values": ["Indoor Pool"]}
    sections = {"amenities": [amenity], "listing_info": {}, "remarks": "A private in-ground pool."}
    row = details.features_row(sections)
    assert row["pool"] is None and row["shared_pool"] is True
    empty = details.features_row({**sections, "amenities": []})
    assert empty["pool"] is None and empty["shared_pool"] is None


# ---------------- search ---------------------------------------------------------------------------------------------

# fixture MLS -> (pool, shared_pool): own pool, building pool, community pool, both, "None" with a building pool, "None"
HOMES = {"A1": (True, None), "A2": (None, True), "A4": (None, True), "A5": (True, True), "A6": (False, True),
         "A3": (False, None)}


def with_pools(table, key, homes=HOMES):
    table["pool"] = [homes.get(m, (None, None))[0] for m in table[key]]
    table["shared_pool"] = [homes.get(m, (None, None))[1] for m in table[key]]


@pytest.fixture(scope="module")
def nb():
    return active_fixture.load_neighbourhoods(active_fixture.FIXTURE)


@pytest.fixture(scope="module")
def active(nb):
    tables = active_fixture.tables()
    with_pools(tables["features"], "mls")
    return data.build_corpus(tables, nb)


@pytest.fixture(scope="module")
def sold(nb):
    tables = sold_fixture.sold_tables()
    with_pools(tables["sold_features"], "MLS",
               {"S1": (True, None), "S2": (None, True), "S3": (None, True), "S4": (False, None), "S6": (False, True)})
    return data.build_sold_corpus(tables, nb)


def found(corpus, **kw):
    state = criteria.normalise(kw, corpus.map)
    return sorted(corpus.frame["mls"].iloc[p] for p in retrieve.retrieve(corpus, state).positions)


def search(corpus, **kw):
    return engine.search(corpus, criteria.normalise(kw, corpus.map), map=corpus.map)


def test_pool_matches_private_or_shared_and_no_pool_matches_neither(active, sold):
    assert found(active, pool=True) == ["A1", "A2", "A4", "A5", "A6"]
    assert found(active, pool=False) == ["A3"]                     # A6 says "None" but its building has a pool
    assert found(sold, pool=True) == ["S1", "S2", "S3", "S6"]
    assert found(sold, pool=False) == ["S4"]
    assert retrieve.retrieve(active, criteria.normalise({"pool": True})).unknown_dropped == {"pool": 3}


def test_condo_with_a_pool(active, sold):
    assert found(active, pool=True, ptypes=["Condo"]) == ["A4"]
    assert found(sold, pool=True, ptypes=["Condo"]) == ["S3"]


@pytest.mark.parametrize("mls, expected", [
    ("A1", "Pool: private"), ("A2", "Pool: shared (building or community)"),
    ("A5", "Pool: private, and a shared (building or community) one"),
    ("A6", "Pool: shared (building or community), no private pool"), ("A3", "Pool: no"), ("A7", "Pool: not stated")])
def test_the_card_says_whose_pool(active, mls, expected):
    card = active.cards[list(active.frame["mls"]).index(mls)]
    assert expected + "\n" in card


def test_answers_say_whose_pool(active):
    out = search(active, pool=True)
    kinds = {r["mls"]: (r["pool_kind"], r["reason"]) for r in out["results"]}
    assert kinds["A1"][0] == "private" and "private pool" in kinds["A1"][1]
    assert kinds["A2"][0] == "shared" and "shared pool (building or community)" in kinds["A2"][1]
    assert "private" not in kinds["A2"][1]
    assert "Private pool: 2. Only a shared pool (building or community): 3." in out["notes"]
    condo = search(active, pool=True, ptypes=["Condo"], language="fr")
    assert any(n.startswith("Aucune piscine privée") for n in condo["notes"])
    assert "pool_kind" not in search(active, max_price=600_000)["results"][0]


def test_the_fact_sheet_says_whose_pool(active):
    def pool_fact(mls, lang="en"):
        out = engine.one_home(active, criteria.normalise({"language": lang}), {"mls": mls})
        return {f["label"]: f["value"] for f in out["home"]["facts"]}["Piscine" if lang == "fr" else "Pool"]

    assert pool_fact("A2") == "shared pool (building or community)"
    assert pool_fact("A1", "fr") == "piscine privée"
    assert pool_fact("A3") == "no" and pool_fact("A7") == "not stated"


def test_a_silver_file_without_shared_pool_still_loads(nb):
    tables = active_fixture.tables()
    tables["features"]["pool"] = [{"A1": True, "A3": False}.get(m) for m in tables["features"]["mls"]]
    assert "shared_pool" not in tables["features"]
    corpus = data.build_corpus(tables, nb)
    assert found(corpus, pool=True) == ["A1"] and found(corpus, pool=False) == ["A3"]


# ---------------- model sentences ------------------------------------------------------------------------------------

def reply(sentence, verdict="yes"):
    return {"verdict": verdict, "text": sentence, "quotes": []}


def test_a_yes_about_a_shared_pool_says_it_is_shared():
    shared, own = {"shared_pool": True}, {"pool": True}
    note = "This is a shared pool (building or community), not a private one."
    say = answer.say_shared
    assert say(reply("Yes, there is a pool."), shared, "pool?")["text"] == f"Yes, there is a pool. {note}"
    assert say(reply("Yes, it has a private pool."), shared, "is there a pool?")["text"] == note
    assert say(reply("Yes, the building has an indoor pool."), shared, "pool?")["text"].endswith("indoor pool.")
    assert say(reply("Yes, there is a pool."), own, "pool?")["text"] == "Yes, there is a pool."
    assert say(reply("Yes, there is a garage."), shared, "garage?")["text"] == "Yes, there is a garage."
    assert say(reply("Oui, il y a une piscine."), shared, "piscine ?", "fr")["text"].endswith("pas d'une piscine privée.")


def test_a_pick_that_calls_a_shared_pool_private_gets_a_column_reason(active):
    row = active.frame.iloc[list(active.frame["mls"]).index("A2")].to_dict()
    row["_position"] = 0
    picks = [{"position": 1, "quote": "", "reason": "It has a private heated pool.", "wishes_met": []}]
    out, issues = verify.verify(picks, [row], [0], criteria.normalise({"pool": True}))
    assert out[0]["reason_source"] == "columns" and issues["replaced_reason"] == 1
    assert "shared pool (building or community)" in out[0]["reason"]


def test_a_saved_pool_search_stores_whose_pool(active):
    order = ["A1", "A2"]
    plan = saved_run.Plan(
        search={"kind": "prompt", "version": 1, "criteria": {"state": {"pool": True}}}, state=None, order=order,
        positions={m: list(active.frame["mls"]).index(m) for m in order}, hashes={}, cache={}, previous={},
        as_of="2026-11-28", first_as_of="2026-11-28")
    rows = saved_run.match_rows(active, plan)
    assert rows["A1"]["reason"] == "Private pool."
    assert rows["A2"]["reason"] == "Shared pool (building or community)."


def test_card_helpers_take_missing_values():
    assert cards.pool_kind({}) is None and cards.pool_text({"pool": float("nan")}) == "not stated"
