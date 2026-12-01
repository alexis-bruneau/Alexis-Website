"""scripts/chat_triage.py (D45): 👎 / errored turns -> candidate eval cases, chains, dedupe, promote. Offline."""
import importlib.util
import json
import os
from datetime import date

import pytest

spec = importlib.util.spec_from_file_location(
    "chat_triage", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts", "chat_triage.py"))
triage = importlib.util.module_from_spec(spec)
spec.loader.exec_module(triage)

REAL_REQUESTS = json.loads(triage.REQUESTS.read_text(encoding="utf-8"))["requests"]


def tid(hhmmss, tail="aaaaaaaa", day="20261201"):
    return f"{day}T{hhmmss}000000-{tail}"


def turn(turn_id, session="sess-0001", route="filters_only", kind="message", error="", versions=None):
    return {"PartitionKey": triage.telemetry.turn_day(turn_id), "RowKey": turn_id, "session_id": session, "kind": kind,
            "route": route, "error_type": error, "prompt_version": json.dumps(versions or {"criteria": "abc"}),
            "mls": json.dumps(["X1"])}


def content(turn_id, message, state=None):
    return {"PartitionKey": triage.telemetry.turn_day(turn_id), "RowKey": turn_id, "message": message, "action": "",
            "state": json.dumps(state or {})}


def fb(turn_id, rating="down", reasons="wrong_homes", comment=""):
    return {"PartitionKey": triage.telemetry.turn_day(turn_id), "RowKey": turn_id, "rating": rating, "reasons": reasons,
            "comment": comment}


# ---------------- selection and join ---------------------------------------------------------------------------------

def test_select_flagged_takes_downs_and_errors_only():
    a, b, c, d = tid("100000", "a" * 8), tid("100100", "b" * 8), tid("100200", "c" * 8), tid("100300", "d" * 8)
    turns = [turn(d), turn(a), turn(b, error="ModelOutputError"), turn(c)]
    feedback = [fb(a), fb(c, rating="up")]
    assert [t["RowKey"] for t in triage.select_flagged(turns, feedback)] == [a, b]


def test_a_candidate_joins_content_and_feedback_and_prefills_expect():
    t = tid("120000")
    state = {"ptypes": ["Condo"], "max_price": 450000, "areas": ["Centretown"], "beds_min": None,
             "soft": [{"text": "lots of light", "terms": ["bright"]}], "language": "en"}
    cands, skipped = triage.build_candidates([turn(t, route="rerank", versions={"criteria": "v1", "rerank": "v2"})],
                                             [fb(t, reasons="wrong_homes,missed_filter", comment="ignored my price")],
                                             [content(t, "bright condo in Centretown under 450k", state)])
    assert skipped == {}
    (c,) = cands
    assert set(c) == {"id", "category", "holdout", "turns", "provenance"}
    assert c["id"] == "cand-aaaaaaaa" and c["category"] == "soft" and c["holdout"] is False
    (only,) = c["turns"]
    assert only["message"] == "bright condo in Centretown under 450k"
    assert only["expect"] == {"TODO": triage.TODO, "route": "rerank", "soft": ["lots of light"],
                              "hard": {"ptypes": ["Condo"], "max_price": 450000, "areas": ["Centretown"]}}
    p = c["provenance"]
    assert p["turn_id"] == t and p["date"] == "2026-12-01" and p["reasons"] == ["wrong_homes", "missed_filter"]
    assert p["comment"] == "ignored my price" and p["prompt_version"] == {"criteria": "v1", "rerank": "v2"}


def test_an_errored_turn_without_feedback_is_a_candidate_with_an_empty_route():
    t = tid("130000")
    (c,), _ = triage.build_candidates([turn(t, route="", error="ModelOutputError")], [], [content(t, "condos")])
    assert c["provenance"]["error_type"] == "ModelOutputError" and c["turns"][0]["expect"]["route"] == ""


def test_actions_and_turns_without_text_are_skipped():
    a, b = tid("140000", "a" * 8), tid("140100", "b" * 8)
    cands, skipped = triage.build_candidates([turn(a, kind="action"), turn(b)], [fb(a), fb(b)], [])
    assert cands == [] and skipped == {"button action (not replayable)": 1, "no stored text": 1}


def test_categories_are_guessed_from_what_the_chat_did():
    g = lambda route, **e: triage.guess_category([{"expect": {"route": route, **e}}])
    assert g("filters_only") == "filters" and g("rerank") == "soft" and g("no_match") == "no_match"
    assert g("unanswerable") == "unanswerable" and g("fair_housing") == "fair_housing"
    assert g("filters_only", steering=True) == "fair_housing" and g("rerank", language="fr") == "french"
    assert triage.guess_category([{"expect": {"route": "filters_only"}}] * 2) == "chain"


# ---------------- chains ---------------------------------------------------------------------------------------------

def test_prior_turns_of_the_same_session_become_a_chain():
    t1, t2, t3 = tid("150000", "1" * 8), tid("150500", "2" * 8), tid("151000", "3" * 8)
    other = tid("150700", "9" * 8)
    turns = [turn(t1), turn(t2), turn(other, session="sess-other"), turn(t3)]
    contents = [content(t1, "condos in Sandy Hill", {"ptypes": ["Condo"], "areas": ["Sandy Hill"]}),
                content(t2, "under $400k"), content(other, "nope"), content(t3, "with parking")]
    (c,), _ = triage.build_candidates(turns, [fb(t3)], contents)
    assert [x["message"] for x in c["turns"]] == ["condos in Sandy Hill", "under $400k", "with parking"]
    assert c["category"] == "chain" and c["provenance"]["chain_turn_ids"] == [t1, t2, t3]
    assert c["turns"][0]["expect"]["hard"] == {"ptypes": ["Condo"], "areas": ["Sandy Hill"]}


def test_a_chain_has_at_most_three_turns_and_stops_at_a_long_gap():
    ids = [tid(f"10{m:02d}00", f"{m:08d}") for m in (0, 5, 10, 15)]       # 10:00, 10:05, 10:10, 10:15
    turns = [turn(i) for i in ids]
    assert [t["RowKey"] for t in triage.prior_turns(turns[3], turns)] == ids[1:3]
    late = tid("120000", "f" * 8)                                         # 12:00, two hours later
    assert triage.prior_turns(turn(late), turns + [turn(late)]) == []
    assert triage.prior_turns(turn(late, session=""), turns) == []


def test_an_action_inside_the_chain_keeps_only_the_turns_after_it():
    t1, t2, t3 = tid("160000", "1" * 8), tid("160100", "2" * 8), tid("160200", "3" * 8)
    (c,), _ = triage.build_candidates([turn(t1), turn(t2, kind="action"), turn(t3)], [fb(t3)],
                                      [content(t1, "houses in Kanata"), content(t3, "cheaper")])
    assert [x["message"] for x in c["turns"]] == ["cheaper"] and c["provenance"]["turns_dropped_from_chain"] == 2


# ---------------- dedupe ---------------------------------------------------------------------------------------------

def test_known_turn_ids_and_existing_requests_are_skipped():
    a, b = tid("170000", "a" * 8), tid("170100", "b" * 8)
    turns, feedback = [turn(a, session="s-aaaaaaaa"), turn(b, session="s-bbbbbbbb")], [fb(a), fb(b)]
    contents = [content(a, "anything"), content(b, "Bungalows in Stittsville")]
    known_chains = {tuple(t["message"] for t in r["turns"]) for r in REAL_REQUESTS}
    cands, skipped = triage.build_candidates(turns, feedback, contents, known_turn_ids={a}, known_chains=known_chains)
    assert cands == [] and skipped == {"already a candidate": 1, "already in requests.json": 1}


# ---------------- promote --------------------------------------------------------------------------------------------

def labelled(cand_id="cand-11111111", category="filters", **expect):
    return {"id": cand_id, "category": category, "holdout": False,
            "turns": [{"message": "condos in Centretown", "expect": {"route": "filters_only",
                                                                       "hard": {"ptypes": ["Condo"]}, **expect}}],
            "provenance": {"turn_id": "20261201T120000000000-11111111", "comment": "secret comment", "reasons": ["x"]}}


def test_promote_refuses_an_unlabelled_candidate():
    c = labelled(TODO=triage.TODO)
    with pytest.raises(ValueError, match="not labelled"):
        triage.plan_promotion([c], REAL_REQUESTS, ["cand-11111111"])


@pytest.mark.parametrize("change, message", [
    ({"route": ""}, "is not a route"),
    ({"hard": {"no_such_key": 1}}, "unknown criteria keys"),
])
def test_promote_refuses_a_bad_expect(change, message):
    c = labelled()
    c["turns"][0]["expect"].update(change)
    with pytest.raises(ValueError, match=message):
        triage.plan_promotion([c], REAL_REQUESTS, ["cand-11111111"])


def test_promote_refuses_unknown_ids_categories_and_repeats():
    with pytest.raises(ValueError, match="no such candidate"):
        triage.plan_promotion([labelled()], REAL_REQUESTS, ["cand-99999999"])
    with pytest.raises(ValueError, match="category"):
        triage.plan_promotion([labelled(category="misc")], REAL_REQUESTS, ["cand-11111111"])
    with pytest.raises(ValueError, match="already promoted"):
        triage.plan_promotion([{**labelled(), "promoted_as": "F9"}], REAL_REQUESTS, ["cand-11111111"])


def test_promote_assigns_the_next_free_id_per_category_and_drops_provenance():
    cands = [labelled("cand-1"), labelled("cand-2"), labelled("cand-3", category="french", language="fr")]
    cands[1]["provenance"] = {"turn_id": "20261201T120000000000-22222222"}
    picked, forms = triage.plan_promotion(cands, REAL_REQUESTS, ["cand-1", "20261201T120000000000-22222222", "cand-3"])
    assert [f["id"] for f in forms] == ["F9", "F10", "FR3"]
    assert forms[0] == {"id": "F9", "category": "filters", "holdout": False,
                        "turns": [{"message": "condos in Centretown",
                                   "expect": {"route": "filters_only", "hard": {"ptypes": ["Condo"]}}}]}
    assert "secret comment" not in json.dumps(forms) and "provenance" not in json.dumps(forms)


def test_appending_keeps_the_layout_and_the_old_requests():
    text, _ = triage.read_text_keep_newlines(triage.REQUESTS)
    _, forms = triage.plan_promotion([labelled()], REAL_REQUESTS, ["cand-11111111"])
    out = triage.append_requests(text, forms)
    assert out.startswith(text[:text.rfind("\n  ]\n}")])                      # nothing before the end is rewritten
    assert json.loads(out)["requests"][-1] == forms[0]
    assert '    {"id": "F9", "category": "filters", "holdout": false, "turns": [\n      {"message": "condos in Centretown",' in out
    with pytest.raises(ValueError):
        triage.append_requests('{"requests": []}', forms)


def test_next_ids_follow_the_category_prefix():
    assert triage.next_ids(REAL_REQUESTS, ["chain", "chain", "no_match"]) == {"chain": ["C4", "C5"], "no_match": ["N3"]}


# ---------------- sample run (no Azure) ------------------------------------------------------------------------------

def test_sample_rows_make_candidates_in_the_requests_shape():
    turns, feedback, contents = triage.load_rows(14, sample=True)
    cands, _ = triage.build_candidates(turns, feedback, contents)
    assert cands, "the dashboard's sample rows have 👎 and errors"
    for c in cands:
        assert c["turns"] and all(t["message"] and t["expect"]["TODO"] == triage.TODO for t in c["turns"])
        assert len(c["turns"]) <= triage.MAX_CHAIN and c["category"] in triage.CATEGORY_ORDER
