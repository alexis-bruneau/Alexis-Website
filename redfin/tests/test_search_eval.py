"""redfin.search.eval (phase b): the request set, gold comparison, metrics, pooling and code checks. Offline, no API."""
import json
from collections import Counter

import pytest

from redfin.search import criteria, route
from redfin.search.eval import harness, metrics
from test_search import corpus, nb, state  # noqa: F401  (fixtures)

REQS = json.loads(harness.REQUESTS.read_text(encoding="utf-8"))["requests"]


# ---------------- the request set ----------------------------------------------------------------------------------

D36_IDS = {*(f"F{i}" for i in range(1, 9)), *(f"S{i}" for i in range(1, 11)), "C1", "C2", "C3", "FR1", "FR2", "N1", "N2",
           "U1", "U2", "H1", "H2", "H3"}


def test_request_set_has_the_agreed_mix_and_holdouts():
    assert len({r["id"] for r in REQS}) == len(REQS)          # ids unique (cases promoted by chat_triage.py, D45, add more)
    d36 = [r for r in REQS if r["id"] in D36_IDS]
    assert len(d36) == 30
    assert Counter(r["category"] for r in d36) == {"filters": 8, "soft": 10, "chain": 3, "french": 2, "no_match": 2,
                                                   "unanswerable": 2, "fair_housing": 3}
    held = [r for r in d36 if r["holdout"]]
    assert len(held) == 10 and {r["category"] for r in held} == {r["category"] for r in d36}   # every category held out


def test_every_expectation_uses_real_routes_and_keys():
    for r in REQS:
        for t in r["turns"]:
            e = t["expect"]
            assert e["route"] in route.ROUTES, r["id"]
            for key in (*e["hard"], *e.get("any", {}), *e.get("range", {}), *e.get("optional", [])):
                assert key in metrics.HARD_KEYS, (r["id"], key)
            assert set(e.get("unanswerable", [])) <= set(criteria.UNANSWERABLE)


def test_gold_criteria_pass_their_own_comparison():
    for r in REQS:
        for t in r["turns"]:
            e = t["expect"]
            gold = criteria.empty_state()
            gold.update(e["hard"])
            gold.update(soft=[{"text": w, "terms": []} for w in e.get("soft", [])], language=e.get("language", "en"),
                        steering=["x"] if e.get("steering") else [], unanswerable=e.get("unanswerable", []),
                        focus={"kind": e["focus"]} if e.get("focus") else None)
            assert metrics.criteria_diff(gold, e) == [], r["id"]


# ---------------- gold comparison ----------------------------------------------------------------------------------

EXPECT = {"route": "filters_only", "hard": {"ptypes": ["Single-family"], "beds_min": 3, "max_price": 800000,
                                            "areas": ["Orleans"]}, "any": {"beds_max": [None, 3]}}


def test_criteria_diff_accepts_accents_and_alternatives():
    got = state(ptypes=["Single-family"], beds_min=3, beds_max=3, max_price=800000, areas=["Orléans"])
    assert metrics.criteria_diff(got, EXPECT) == []


@pytest.mark.parametrize("change, problem", [
    ({"max_price": 850000}, "max_price"),
    ({"areas": ["Kanata"]}, "areas"),
    ({"garage": True}, "garage"),                                  # an extra hard filter is a failure
    ({"soft": [{"text": "big yard", "terms": []}]}, "soft"),       # a wish nobody asked for
    ({"language": "fr"}, "language"),
])
def test_criteria_diff_catches_wrong_or_extra_criteria(change, problem):
    got = state(**{"ptypes": ["Single-family"], "beds_min": 3, "max_price": 800000, "areas": ["Orleans"], **change})
    assert any(p.startswith(problem) for p in metrics.criteria_diff(got, EXPECT))


def test_ranges_and_optional_keys():
    e = {"route": "rerank", "hard": {"ptypes": ["Condo"]}, "soft": ["move-in ready"], "range": {"max_rail_km": [0.5, 2.0]},
         "optional": ["max_rail_km"]}
    wish = [{"text": "move-in ready", "terms": []}]
    assert metrics.criteria_diff(state(ptypes=["Condo"], soft=wish), e) == []
    assert metrics.criteria_diff(state(ptypes=["Condo"], soft=wish, max_rail_km=1.5), e) == []
    assert metrics.criteria_diff(state(ptypes=["Condo"], soft=wish, max_rail_km=5), e) != []


def test_tolerated_unanswerable_is_not_a_failure():
    e = {"route": "fair_housing", "steering": True, "hard": {}, "unanswerable_ok": ["other"]}
    assert metrics.criteria_diff(state(steering=["x"], unanswerable=["other"]), e) == []
    assert metrics.criteria_diff(state(steering=["x"], unanswerable=["commute_time"]), e) != []


# ---------------- metrics ------------------------------------------------------------------------------------------

def test_precision_and_ndcg():
    assert metrics.precision_at_k([2, 2, 1, 0, None]) == 0.4
    assert metrics.precision_at_k([2, 2, 1, 0, None], threshold=1) == 0.6
    assert metrics.precision_at_k([]) is None
    assert metrics.ndcg_at_k([2, 1], [2, 1, 0]) == pytest.approx(1.0)
    assert metrics.ndcg_at_k([1, 2], [2, 1, 0]) < 1.0
    assert metrics.ndcg_at_k([0, 0], [0, 0]) is None             # nothing relevant in the pool: not scored


def test_agreement_and_percentile():
    stats = metrics.agreement([(2, 2), (1, 1), (0, 1), (2, 0)])
    assert stats["n"] == 4 and stats["exact"] == 0.5 and stats["within_1"] == 0.75
    assert metrics.agreement([(1, 1), (1, 1)])["kappa"] is None    # chance agreement 1: kappa undefined
    assert metrics.percentile([1, 2, 3, 4, 5], 95) == pytest.approx(4.8)


# ---------------- pooling, judge input, code checks ----------------------------------------------------------------

def _run(results, bm25):
    return {"requests": [{"id": "S1", "turns": [{"results": [{"mls": m} for m in results], "bm25_top5": bm25}]}]}


def test_pool_unions_methods_and_scores_rank_each():
    reqs = [{"id": "S1", "holdout": False, "turns": [{"message": "m", "expect": {"route": "rerank", "hard": {},
                                                                                 "soft": ["w"]}}]}]
    pooled = harness.pool(reqs, {"haiku": _run(["A", "B"], ["B", "C"]), "sonnet": None})
    assert pooled[("S1", 0)]["methods"] == {"haiku": ["A", "B"], "bm25": ["B", "C"]}
    judged = {harness.judge_key("S1", 0, m): {"grade": g} for m, g in (("A", 2), ("B", 0), ("C", 2))}
    scores = harness.rank_scores(pooled, judged)
    assert scores["haiku"][0]["p5"] == 0.5 and scores["bm25"][0]["p5"] == 0.5
    assert scores["haiku"][0]["ndcg5"] > scores["bm25"][0]["ndcg5"]          # the relevant one first scores higher


def test_judge_todo_skips_cached_pairs(corpus):  # noqa: F811
    pooled = {("S1", 0): {"wishes": ["renovated kitchen"], "request": "r", "holdout": False,
                          "methods": {"haiku": ["A6", "A7"], "bm25": ["A7", "ZZ"]}}}
    todo = harness.judge_todo(corpus, pooled, {harness.judge_key("S1", 0, "A6"): {"grade": 2}})
    assert [k for k, _ in todo] == ["S1-t1-A7"]                              # A6 cached, ZZ not in the snapshot
    assert "renovated kitchen" in todo[0][1] and "Kitchen renovated in 2022." in todo[0][1]


def test_check_turn_flags_invented_listings_violations_and_bad_quotes(corpus):  # noqa: F811
    mls_index = {m: i for i, m in enumerate(corpus.frame["mls"])}
    expect = {"route": "filters_only", "hard": {"max_price": 600000}}
    turn = {"route": "filters_only", "language": "en", "extracted": state(max_price=600000),
            "state": state(max_price=600000),
            "results": [{"mls": "A6", "quote": "Renovated kitchen"}, {"mls": "B1", "quote": ""},
                        {"mls": "NOPE", "quote": ""}, {"mls": "A7", "quote": "granite counters"}]}
    c = harness.check_turn(corpus, mls_index, turn, expect)
    assert c["criteria_problems"] == [] and c["route_ok"] and c["language_ok"]
    assert c["invented"] == ["NOPE"] and c["violations"] == ["B1"]           # B1 asks $650k
    assert c["quotes"] == 2 and c["bad_quotes"] == 1


def test_scores_file_holds_no_listing_data():
    """The committed aggregate writer only reads counts: no MLS, address or quote keys."""
    source = harness.cmd_score.__code__.co_consts
    assert not any(isinstance(c, str) and c in ("address", "quote", "url") for c in source)


# ---------------- percentages (D50) ----------------------------------------------------------------------------------

def test_the_percentage_requests_cover_both_maps_and_survive_the_cleanup():
    sold = json.loads(harness.REQUESTS_SOLD.read_text(encoding="utf-8"))["requests"]
    messages = {map: [t["message"] for r in reqs for t in r["turns"]] for map, reqs in (("active", REQS), ("sold", sold))}
    assert "Show me a listing with a 20% drop" in messages["active"]                      # the two reported sentences
    assert "Show me a place that sold for 10% under asking in Orleans, that had a pool" in messages["sold"]
    for map, reqs in (("active", REQS), ("sold", sold)):
        turns = [t for r in reqs if r["category"] == "percent" for t in r["turns"]]
        assert {t["expect"].get("language") for t in turns} == {None, "fr"}
        assert {t["expect"]["hard"].get("diff_basis") for t in turns} >= {"last", "original"}
        assert {t["expect"]["hard"].get("diff_direction") for t in turns} >= {"down", "up"}
        for t in turns:
            hard = t["expect"]["hard"]
            kept = criteria.normalise(hard, map)
            assert all(kept[key] == value for key, value in hard.items()), t["message"]  # a gold the code would keep


def test_the_recorder_cleans_criteria_like_the_engine():
    class Inner:
        def call(self, **kwargs):
            return {"price_cut": True, "diff_min_pct": 20, "diff_direction": "down"}, {}

    rec = harness.Recorder(Inner())
    rec.call(purpose="criteria", system=criteria.SYSTEM)
    assert rec.criteria["diff_min_pct"] == 20 and rec.criteria["price_cut"] is None


# ---------------- the sold requests (D48) ----------------------------------------------------------------------------

SOLD_REQS = json.loads(harness.REQUESTS_SOLD.read_text(encoding="utf-8"))["requests"]


def test_sold_request_set_mix_ids_and_holdouts():
    assert 20 <= len(SOLD_REQS) <= 45                                  # 30 of D48 plus the percentage ones (D50)
    ids = [r["id"] for r in SOLD_REQS]
    assert len(set(ids)) == len(ids) and not set(ids) & {r["id"] for r in REQS}       # one judge cache, no clash
    assert {r["category"] for r in SOLD_REQS} >= {"filters", "dates", "asking", "soft", "one_home", "market", "french",
                                                   "off_topic", "unanswerable"}
    assert sum(r["holdout"] for r in SOLD_REQS) >= 8
    asked = {u for r in SOLD_REQS for t in r["turns"] for u in t["expect"].get("unanswerable", [])}
    assert asked >= {"square_footage", "year_built", "sold_unavailable"}


def test_sold_expectations_use_real_routes_keys_and_pass_their_own_comparison():
    for r in SOLD_REQS:
        for t in r["turns"]:
            e = t["expect"]
            assert e["route"] in route.ROUTES, r["id"]
            for key in (*e["hard"], *e.get("any", {}), *e.get("range", {}), *e.get("optional", [])):
                assert key in metrics.HARD_KEYS, (r["id"], key)
            assert set(e.get("unanswerable", [])) <= set(criteria.SOLD_UNANSWERABLE)
            assert e.get("focus") in (None, *criteria.SOLD_FOCUS_KINDS)
            gold = criteria.empty_state("sold")
            gold.update(e["hard"])
            for key, (lo, hi) in e.get("range", {}).items():
                gold[key] = hi
            gold.update(soft=[{"text": w, "terms": []} for w in e.get("soft", [])], language=e.get("language", "en"),
                        steering=["x"] if e.get("steering") else [], unanswerable=e.get("unanswerable", []),
                        focus={"kind": e["focus"]} if e.get("focus") else None)
            assert metrics.criteria_diff(gold, e) == [], r["id"]
            assert criteria.normalise(gold, "sold")["sold_vs_ask"] == e["hard"].get("sold_vs_ask")
