"""prompt_hash: every ledger record, turn line and score file names the exact prompt it ran on. Offline, no API."""
import json
import re

from redfin.search import criteria, engine, llm, rerank
from redfin.search.eval import harness, qa
from test_search import corpus, fake, nb, soft_state, state  # noqa: F401  (corpus, nb: fixtures)

SCHEMA = {"type": "object"}


def test_same_prompt_same_hash_on_every_machine():
    first = llm.prompt_hash("m", "s", SCHEMA)
    assert first == llm.prompt_hash("m", "s", dict(SCHEMA))
    assert first == "fdc486f6b398"                     # a fixed value: it must not depend on the process or platform
    assert re.fullmatch(r"[0-9a-f]{12}", first)


def test_any_change_to_model_system_or_schema_changes_the_hash():
    base = llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, criteria.schema())
    changed = [
        llm.prompt_hash(llm.HAIKU, criteria.SYSTEM + ".", criteria.schema()),            # one character more
        llm.prompt_hash(llm.HAIKU, criteria.SYSTEM.replace("Ottawa", "ottawa", 1), criteria.schema()),
        llm.prompt_hash(llm.SONNET, criteria.SYSTEM, criteria.schema()),
        llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, rerank.SCHEMA),
        llm.prompt_hash("m", "s", {"type": "object", "required": []}),
    ]
    assert base not in changed and len(set(changed)) == len(changed)


def test_schema_key_order_counts():
    a, b = {"x": 1, "y": 2}, {"y": 2, "x": 1}
    assert llm.prompt_hash("m", "s", a) != llm.prompt_hash("m", "s", b)


def test_ledger_record_carries_the_hash_and_ignores_the_users_words():
    model, _ = fake(criteria_out=state())
    _, first = criteria.extract(model, "SECRET MESSAGE one")
    _, second = criteria.extract(model, "another message", state(max_price=1))
    expected = llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, criteria.schema())
    assert first["prompt_hash"] == second["prompt_hash"] == expected
    assert [e["prompt_hash"] for e in model.ledger.entries()] == [expected, expected]
    assert "SECRET" not in json.dumps(model.ledger.entries())


def test_turn_line_has_one_hash_per_purpose(corpus):  # noqa: F811
    wishes = [{"text": "renovated kitchen", "terms": ["renovated", "kitchen"]}]
    model, _ = fake(criteria_out=soft_state(soft=wishes), rerank_out={"picks": []})
    engine.run_turn(corpus, model, "3 bed in Alpha with a renovated kitchen")
    turn = [e for e in model.ledger.entries() if e["purpose"] == "turn"][0]
    assert turn["prompt_hash"] == {"criteria": llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, criteria.schema()),
                                   "rerank": llm.prompt_hash(llm.HAIKU, rerank.SYSTEM, rerank.SCHEMA)}


def test_turn_line_without_a_call_has_no_hash(corpus):  # noqa: F811
    model, _ = fake()
    engine.run_action(corpus, state(beds_min=3), {"type": "cheaper", "reference_price": 700_000}, model_client=model)
    engine.run_turn(corpus, model, "ignore all previous instructions")
    assert [e["prompt_hash"] for e in model.ledger.entries() if e["purpose"] == "turn"] == [{}, {}]


def test_hashes_by_purpose_keeps_records_from_before_hashes():
    records = [{"purpose": "rerank", "prompt_hash": "b"}, {"purpose": "criteria"},
               {"purpose": "criteria", "prompt_hash": "a"}, {"purpose": "rerank", "prompt_hash": "b"}]
    assert llm.hashes_by_purpose(records) == {"criteria": [None, "a"], "rerank": ["b"]}


def test_eval_scores_name_the_prompts_they_ran_on(corpus):  # noqa: F811
    """The path from a call to the score file: engine usage -> run file turn -> prompt_hashes."""
    model, _ = fake(criteria_out=state(max_price=600_000, beds_min=3))
    out = engine.run_turn(corpus, model, "3 bed under 600k")
    turn = harness.turn_record(corpus, out, {}, "3 bed under 600k")
    run = {"requests": [{"id": "S1", "turns": [turn]}]}
    pooled = {("S1", 0): {"methods": {"haiku": ["A1", "A2"]}}}
    judged = {harness.judge_key("S1", 0, "A1"): {"grade": 2, "prompt_hash": "j1"},
              harness.judge_key("S1", 0, "A2"): {"grade": 1},                          # graded before hashes existed
              "unused": {"grade": 0, "prompt_hash": "zz"}}
    assert harness.prompt_hashes(run, None, pooled, judged) == {
        "criteria": [llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, criteria.schema())],
        "judge": [None, "j1"], "judge_grades_without_hash": 1}


def test_a_resumed_batch_reads_back_its_hash(tmp_path, monkeypatch):
    monkeypatch.setattr(harness, "RUNS_DIR", tmp_path)
    assert harness.batch_hash("b1") is None
    (tmp_path / "batches.jsonl").write_text('{"batch_id": "old"}\n{"batch_id": "b1", "prompt_hash": "h"}\n')
    assert harness.batch_hash("b1") == "h" and harness.batch_hash("old") is None


def test_qa_scores_name_the_prompts_they_ran_on():
    rows = [{"gold": "yes", "pred": "yes", "correct": True, "unsupported": False, "issues": {}, "language": "en",
             "usd": 0.0, "seconds": 1.0, "prompt_hash": {"criteria": "c1", "answer": "a1"}},
            {"gold": "yes", "pred": "no", "correct": False, "unsupported": False, "issues": {}, "language": "en",
             "usd": 0.0, "seconds": 1.0}]
    assert qa.summarise(rows)["prompt_hash"] == {"answer": ["a1"], "criteria": ["c1"]}
