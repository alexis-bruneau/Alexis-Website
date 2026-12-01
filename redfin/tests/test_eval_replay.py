"""The offline eval smoke test: the CI regression gate for routing, filtering and quote checking. No API, seconds.

Model behaviour is fixed, so a failure means the code changed what a visitor would get:
  - the criteria call replays outputs recorded from a real run (fixtures/eval_replay.json, search state only), for
    every request of eval/requests.json and every case of eval/routing_cases.json;
  - the rerank and answer calls return hand-written outputs that include everything the checks must reject;
  - the listings are invented (synthetic.py), with an oracle that decides on its own which of them match.
After a change to the criteria prompt the recorded outputs describe the old prompt (a warning says so); re-record with
`python -m redfin.search.eval.replay` after a real run. After a change to the corpus or the checks, no API is needed.
"""
import json
import re
import warnings
from pathlib import Path
from types import SimpleNamespace

import pytest

import synthetic
from redfin.search import answer, criteria, engine, llm, rerank, verify
from redfin.search.eval import harness, metrics, replay, routing

FIXTURE = Path(__file__).parent / "fixtures" / "eval_replay.json"
RECORDED = json.loads(FIXTURE.read_text(encoding="utf-8"))
REQUESTS = {r["id"]: r for r in harness.load_requests()}
PREVIOUS, CASE_LIST = routing.load_cases()
CASES = {c["id"]: c for c in CASE_LIST}
# Recorded outputs that differ from the gold answer: {(request id, turn number) or case id: [the exact problems]}.
# An entry is a model miss that was measured and written down in DECISIONS.md, never a way to silence a code failure.
HOUSE = ["ptypes=[] (gold ['Single-family'])"]
KNOWN_MISSES = {("S4", 1): HOUSE, ("FR1", 1): HOUSE, ("H1", 1): HOUSE, "R14": HOUSE}     # D42: "house" / "maison"


@pytest.fixture(scope="module")
def specs():
    return synthetic.listings()


@pytest.fixture(scope="module")
def corpus(specs, tmp_path_factory):
    return synthetic.corpus(specs, tmp_path_factory.mktemp("synthetic"))


@pytest.fixture(scope="module")
def by_mls(specs):
    return {s["mls"]: s for s in specs}


# ---------------- the model, replayed --------------------------------------------------------------------------------

def picks_with_traps(user):
    """A rerank output for the prompt's candidates: two good picks among everything verify.py must catch."""
    cards = dict(re.findall(r'<listing position="(\d+)">\n(.*?)\n</listing>', user, re.DOTALL))
    sentence = lambda n: re.search(r"Description: .*?(Invented listing \w+ for tests\.)", cards[str(n)]).group(1)
    pick = lambda position, quote="", reason="Meets the wish.": {"position": position, "quote": quote,
                                                                 "reason": reason, "wishes_met": [1]}
    return {"picks": [
        pick(1, sentence(1)),                                         # good
        pick(len(cards) + 7),                                         # a listing that is not a candidate
        pick(2, "A lovely invented home made for testing."),          # a paraphrased quote
        pick(1),                                                      # the same listing again
        pick(3, sentence(4)),                                         # a real quote, from another listing
        pick(4, reason="On a safe, family-friendly street."),         # a steering reason
        pick(5, sentence(5)),                                         # good
        pick(6, sentence(6)),                                         # a sixth: five are shown
    ]}


TRAPPED = {"foreign_position": 1, "duplicate": 1, "bad_quote": 2, "long_quote": 0, "steering_reason": 1,
           "filter_violation": 0, "replaced_reason": 3}


class Replay:
    """Stands in for the Anthropic client. `criteria_out` / `answer_out` are what the next such call returns."""

    def __init__(self):
        self.criteria_out = self.answer_out = None
        self.calls = []

    def create(self, **kwargs):
        system, user = kwargs["system"][0]["text"], kwargs["messages"][0]["content"]
        purpose = {criteria.SYSTEM: "criteria", rerank.SYSTEM: "rerank", answer.SYSTEM: "answer"}[system]
        self.calls.append(purpose)
        body = {"criteria": lambda: self.criteria_out, "rerank": lambda: picks_with_traps(user),
                "answer": lambda: self.answer_out}[purpose]()
        assert body is not None, f"an unexpected {purpose} call: nothing was recorded for it"
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=json.dumps(body))], stop_reason="end_turn",
                               usage=SimpleNamespace(input_tokens=100, output_tokens=10, cache_read_input_tokens=0,
                                                     cache_creation_input_tokens=0))


def model():
    client = Replay()
    return llm.LLM(SimpleNamespace(messages=client), ledger=llm.Ledger(path=None)), client


def expected_matches(specs, state):
    return sorted(s["mls"] for s in specs if synthetic.matches(s, state))


# ---------------- the recorded outputs -------------------------------------------------------------------------------

def test_every_request_and_model_case_has_a_recorded_output():
    assert {k: len(v) for k, v in RECORDED["requests"].items()} == {k: len(r["turns"]) for k, r in REQUESTS.items()}
    model_cases = {c["id"] for c in CASE_LIST if c["expect"].get("guard") not in ("injection", "task")}
    assert set(RECORDED["routing"]) == model_cases


def test_recorded_outputs_hold_search_state_only():
    """The fixture is committed: nothing but the criteria schema's fields, no long text, no links."""
    assert set(RECORDED) == {"about", "recorded", "requests", "routing"}
    outputs = [t for turns in RECORDED["requests"].values() for t in turns] + list(RECORDED["routing"].values())
    for output in outputs:
        replay.clean(output, "fixture")
    with pytest.raises(ValueError):
        replay.clean({"description": "listing text"}, "x")
    with pytest.raises(ValueError):
        replay.clean({"clarify": "x" * 201}, "x")


def test_say_when_the_recordings_are_older_than_the_prompt():
    current = llm.prompt_hash(llm.HAIKU, criteria.SYSTEM, criteria.schema())
    if RECORDED["recorded"]["prompt_hash"] != [current]:
        warnings.warn(f"eval_replay.json was recorded on criteria prompt {RECORDED['recorded']['prompt_hash']}, the "
                      f"code now sends {current}: this test no longer says anything about the new prompt. Re-run the "
                      "evals and re-record before release.")


# ---------------- the eval requests, replayed ------------------------------------------------------------------------

@pytest.mark.parametrize("rid", list(REQUESTS))
def test_eval_request(rid, corpus, specs, by_mls):
    llm_client, client = model()
    state, history = None, []
    for number, (turn, recorded) in enumerate(zip(REQUESTS[rid]["turns"], RECORDED["requests"][rid]), start=1):
        expect, where = turn["expect"], f"{rid}.{number}"
        extracted = criteria.normalise(criteria.from_wire(recorded))
        client.criteria_out, client.calls = recorded, []
        out = engine.run_turn(corpus, llm_client, turn["message"], state=state, history=history)

        assert metrics.criteria_diff(extracted, expect) == KNOWN_MISSES.get((rid, number), []), where
        assert out["route"] == expect["route"], where
        assert (out["language"], client.calls[0]) == (expect.get("language", "en"), "criteria"), where
        assert client.calls[1:] == (["rerank"] if expect["route"] == "rerank" else []), where
        assert ("fair_housing" in out["note_keys"]) == bool(expect.get("steering")), where
        shown = [r["mls"] for r in out["results"]]
        assert not [m for m in shown if m not in by_mls], f"{where}: invented listings"

        matching = expected_matches(specs, extracted)
        if out["route"] in ("filters_only", "rerank"):
            assert sorted(out["matched_mls"]) == matching, f"{where}: the filters"
            assert shown and set(shown) <= set(matching) and not out["relaxed"], where
        elif out["route"] == "no_match":
            assert matching == [] and shown == [] and out["matched_mls"] == [], where
        elif out["route"] == "one_home":
            cheapest = min((by_mls[m] for m in matching), key=lambda s: s["price"])
            assert expect["focus"] == "cheapest" and shown == [cheapest["mls"]], where
        else:
            assert shown == [] and out["matched_mls"] is None, where

        if out["route"] == "rerank":
            assert out["issues"] == TRAPPED, where
            assert [bool(r["quote"]) for r in out["results"]] == [True, False, False, False, True], where
            assert [r["reason_source"] for r in out["results"]] == ["model", "columns", "columns", "columns", "model"]
            for r in out["results"]:                                # quote validity, checked without verify.py
                assert r["quote"] in by_mls[r["mls"]]["description"], f"{where}: a quote the listing does not hold"
                assert "family-friendly" not in r["reason"], where
        else:
            assert all(not r["quote"] for r in out["results"]), where
        state = out["state"]
        history += [{"role": "user", "content": turn["message"]},
                    {"role": "assistant", "content": out.get("question") or out.get("headline") or ""}]


# ---------------- the routing cases, replayed ------------------------------------------------------------------------

@pytest.mark.parametrize("case_id", list(CASES))
def test_routing_case(case_id, corpus, specs):
    case = CASES[case_id]
    llm_client, client = model()
    client.criteria_out = RECORDED["routing"].get(case_id)
    out = routing.run_case(corpus, llm_client, PREVIOUS, case)
    assert routing.check(PREVIOUS, case, out) == KNOWN_MISSES.get(case_id, [])
    assert client.calls == ([] if case["expect"].get("guard") in ("injection", "task") else ["criteria"])
    if "hard" in case["expect"]:
        extracted = criteria.normalise(criteria.from_wire(client.criteria_out))
        assert sorted(out["matched_mls"]) == expected_matches(specs, extracted)
    if out["route"] == "off_topic":
        assert out["results"] == [] and out["matched_mls"] is None
    if case["kind"] == "one_home":
        assert [r["mls"] for r in out["results"]] == [corpus.frame["mls"].iloc[0]]
    if case["kind"] == "market":       # October 2026: 3 Barrhaven sales (median 600,000) and 1 in Kanata
        recorded = criteria.normalise(criteria.from_wire(client.criteria_out))
        in_barrhaven = recorded["areas"] == ["Barrhaven"]      # D42: the recorded output names no area
        assert (out["stats"]["count"], out["stats"]["median_price"]) == ((3, 600_000) if in_barrhaven else (4, 750_000))


@pytest.mark.parametrize("n, expected", [(4, "few_matches"), (5, "few_matches"), (6, "rerank")])
def test_the_rerank_needs_more_than_five_matches(n, expected, tmp_path):
    """S1's recorded output on a corpus where exactly n listings meet it: the route boundary of route.search_route."""
    recorded = RECORDED["requests"]["S1"][0]
    build = synthetic.Builder()
    for _ in range(n):
        build.add(REQUESTS["S1"]["turns"][0]["expect"]["hard"], ["renovated kitchen"])
    llm_client, client = model()
    client.criteria_out = recorded
    out = engine.run_turn(synthetic.corpus(build.listings, tmp_path), llm_client, "S1")
    assert out["route"] == expected and len(out["matched_mls"]) == n
    assert client.calls == (["criteria", "rerank"] if expected == "rerank" else ["criteria"])


# ---------------- the checks on model text, with hand-written outputs ------------------------------------------------

def test_a_pick_outside_the_hard_filters_is_never_shown(corpus):
    rows = [dict(corpus.frame.iloc[i].to_dict(), _position=i) for i in (0, 1)]
    picks = [{"position": n, "quote": "", "reason": "r", "wishes_met": []} for n in (1, 2)]
    shown, issues = verify.verify(picks, rows, [1], criteria.empty_state())
    assert [p["row"]["mls"] for p in shown] == [rows[1]["mls"]] and issues["filter_violation"] == 1


HOME = "Renovated kitchen with quartz counters. The deck was rebuilt in 2021."
OTHER = "A cedar sauna and heated floors."


@pytest.fixture(scope="module")
def two_homes(tmp_path_factory):
    build = synthetic.Builder()
    home = build.add({}, description=HOME)
    build.add({}, description=OTHER)
    return synthetic.corpus(build.listings, tmp_path_factory.mktemp("homes")), home["mls"]


def ask(two_homes, said, quotes, verdict="yes", question="is the kitchen renovated?", **extra):
    """One question about the first home through the whole turn, with a canned answer output."""
    built, mls = two_homes
    llm_client, client = model()
    client.criteria_out = {**criteria.to_wire(None), "focus": {"kind": "selected", "rank": 0, "address": ""},
                           "home_question": True, **extra}
    client.answer_out = {"verdict": verdict, "answer": said, "quotes": quotes}
    out = engine.run_turn(built, llm_client, question, context={"selected_mls": mls})
    assert [r["mls"] for r in out["results"]] == [mls]
    return out, client.calls


def test_answer_with_a_real_quote_is_shown(two_homes):
    out, calls = ask(two_homes, "Yes, the kitchen is renovated.", ["Renovated kitchen with quartz counters."])
    assert out["route"] == "home_answer" and calls == ["criteria", "answer"]
    assert out["answer"] == {"verdict": "yes", "text": "Yes, the kitchen is renovated.",
                             "quotes": [{"text": "Renovated kitchen with quartz counters.", "source": "description"}]}
    assert not any(out["issues"].values())


@pytest.mark.parametrize("quote", ["A cedar sauna and heated floors.",            # another home's text
                                   "The kitchen has been fully redone.",          # paraphrased
                                   "Pool: yes"])                                  # a fact the home does not state
def test_answer_without_a_quote_from_this_home_is_not_stated(two_homes, quote):
    out, _ = ask(two_homes, "Yes it does.", [quote])
    assert out["answer"] == {"verdict": "not_stated", "text": "The listing doesn't say.", "quotes": []}
    assert out["issues"]["bad_quote"] == 1 and out["issues"]["unsupported"] == 1


@pytest.mark.parametrize("said", ["The deck was rebuilt in 2019.",                # a number the data does not hold
                                  "Yes, a safe and family-friendly home."])       # a steering term
def test_answer_sentence_that_cannot_be_trusted_is_replaced(two_homes, said):
    out, _ = ask(two_homes, said, ["The deck was rebuilt in 2021."], question="when was the deck rebuilt?")
    assert out["answer"]["text"] == "Yes, according to the listing." and out["issues"]["replaced_answer"] == 1
    assert [q["text"] in HOME for q in out["answer"]["quotes"]] == [True]


def test_not_stated_never_shows_the_models_words(two_homes):
    out, _ = ask(two_homes, "Probably yes!", [], verdict="not_stated")
    assert out["answer"]["text"] == "The listing doesn't say."


def test_a_steering_question_is_refused_without_an_answer_call(two_homes):
    out, calls = ask(two_homes, "", [], question="is this a safe area?", steering=["safe area"])
    assert out["route"] == "home_answer" and out["answer"]["verdict"] == "refuse" and calls == ["criteria"]
