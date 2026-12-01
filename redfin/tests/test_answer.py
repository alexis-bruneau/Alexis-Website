"""Answers about one home (D41): evidence, the code check, routing and the evaluation's scoring. Offline, fake model."""
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from redfin.search import answer, criteria, data, engine, llm, route, text
from redfin.search.eval import qa
from test_search import corpus, nb, state, tables  # noqa: F401  (fixtures)

PARTS = {"facts": "Asking $500,000 | 3 bed | 2 bath\nTax $3,339/yr | Pool: no | Basement: unfinished",
         "attributes": "Cooling: None\nHas Heating",
         "description": "Renovated kitchen with quartz counters & a big backyard on a quiet, family-friendly street."}


def raw(verdict="yes", said="Yes, the kitchen is renovated.", quotes=("Renovated kitchen",)):
    return {"verdict": verdict, "answer": said, "quotes": list(quotes)}


class Fake:
    """Answers the criteria call and the answer call from two canned outputs; keeps what was sent."""

    def __init__(self, criteria_out, answer_out=None):
        self.outputs = {criteria.SYSTEM: criteria_out, answer.SYSTEM: answer_out}
        self.calls = []

    def create(self, **kwargs):
        system = kwargs["system"][0]["text"]
        self.calls.append(("criteria" if system == criteria.SYSTEM else "answer", kwargs["messages"][0]["content"]))
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=json.dumps(self.outputs[system]))],
                               stop_reason="end_turn",
                               usage=SimpleNamespace(input_tokens=1500, output_tokens=100, cache_read_input_tokens=0,
                                                     cache_creation_input_tokens=0))


def model(criteria_out, answer_out=None):
    fake = Fake(criteria_out, answer_out)
    return llm.LLM(SimpleNamespace(messages=fake), ledger=llm.Ledger(path=None)), fake


def home_question(**kw):
    return state(focus={"kind": "selected", "rank": 0, "address": ""}, home_question=True, **kw)


# ---------------- evidence -------------------------------------------------------------------------------------------

def test_attribute_map_groups_values_and_drops_administrative_labels():
    frame = pd.DataFrame([{"mls": "A1", "label": label, "value_raw": value} for label, value in [
        ("Heating", "Natural Gas"), ("Heating", "Forced Air"), ("Heating", "Forced Air"), ("Cooling", "None"),
        ("List AOR", "Ottawa Real Estate Board"), ("COOLING_YN", "Has Cooling")]])
    assert data.attribute_map(frame) == {"A1": [("Heating", "Natural Gas, Forced Air"), ("Cooling", "None"),
                                                ("COOLING_YN", "Has Cooling")]}
    assert data.attribute_map(None) == {}


def test_evidence_holds_facts_attributes_and_the_cleaned_description(nb):
    tbl = tables()
    tbl["attributes"] = pd.DataFrame([{"mls": "A1", "label": "Fencing", "value_raw": "Fenced"},
                                      {"mls": "A1", "label": "COOLING_YN", "value_raw": "Has Cooling"}])
    built = data.build_corpus(tbl, nb)
    parts = answer.evidence(built, engine._row(built, "A1"))
    assert parts["attributes"] == "Fencing: Fenced\nHas Cooling"
    assert "Garage: yes" in parts["facts"] and "Description:" not in parts["facts"]
    assert "quartz counters & a big backyard" in parts["description"] and "BOOK A SHOWING" not in parts["description"]


def test_prompt_puts_the_question_last_and_keeps_three_earlier_questions():
    user = answer.build_user("is it finished?", PARTS, ["q1", "q2", "q3", "q4"])
    assert user.endswith("<question>\nis it finished?\n</question>") and "q1" not in user and "q4" in user


# ---------------- the check ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("quote, source", [
    ("Pool: no", "field"), ("Cooling: None", "field"), ("2 bath", "field"), ("renovated KITCHEN", "description"),
    ("Renovated kitchen with quartz counters &", "description"), ("heated floors", None), ("no", None), ("", None)])
def test_locate(quote, source):
    assert answer.locate(quote, PARTS) == source


def test_long_description_quote_does_not_count():
    parts = {**PARTS, "description": " ".join(f"word{i}" for i in range(40))}
    assert answer.locate(" ".join(f"word{i}" for i in range(26)), parts) is None


def test_checked_answer_keeps_the_model_sentence_and_good_quotes_only():
    out, issues = answer.check(raw(quotes=["Renovated kitchen", "gold taps"]), PARTS, "is the kitchen renovated?")
    assert out == {"verdict": "yes", "text": "Yes, the kitchen is renovated.",
                   "quotes": [{"text": "Renovated kitchen", "source": "description"}]}
    assert issues["bad_quote"] == 1 and issues["unsupported"] == 0


@pytest.mark.parametrize("verdict", ["yes", "partly", "no", "value"])
def test_a_verdict_without_a_real_quote_becomes_not_stated(verdict):
    out, issues = answer.check(raw(verdict, "It has a sauna.", ["a cedar sauna"]), PARTS, "is there a sauna?")
    assert out == {"verdict": "not_stated", "text": "The listing doesn't say.", "quotes": []}
    assert issues["unsupported"] == 1


@pytest.mark.parametrize("verdict", ["not_stated", "refuse"])
def test_not_stated_and_refuse_never_show_model_text(verdict):
    out, _ = answer.check(raw(verdict, "Probably yes!"), PARTS, "?")
    assert out["verdict"] == verdict and out["quotes"] == [] and "Probably" not in out["text"]


def test_unknown_verdict_and_non_dict_output_are_not_stated():
    assert answer.check(raw("maybe"), PARTS, "?")[0]["verdict"] == "not_stated"
    assert answer.check(None, PARTS, "?")[0]["verdict"] == "not_stated"


@pytest.mark.parametrize("sentence", [
    "The taxes are $4,000 a year.",                       # a number the listing does not hold
    "Yes, on a family-friendly street.",                  # steering words
    "",
    " ".join(["word"] * 41)])
def test_a_bad_sentence_is_replaced_but_the_quote_stays(sentence):
    out, issues = answer.check(raw("value", sentence, ["Tax $3,339/yr"]), PARTS, "what are the taxes?")
    assert out["text"] == "Here is what the listing says." and out["quotes"] and issues["replaced_answer"] == 1


@pytest.mark.parametrize("sentence", ["The taxes are $3,339 a year.", "Les taxes sont de 3 339 $ par année."])
def test_numbers_match_in_both_languages(sentence):
    assert answer.check(raw("value", sentence, ["Tax $3,339/yr"]), PARTS, "taxes?")[0]["text"] == sentence


def test_numbers():
    assert answer.numbers("$1,875,000, 4,3 km, 9.0 and 2 074 $") == {"1875000", "4.3", "9", "2074"}


def test_french_fixed_texts():
    assert answer.fixed("not_stated", "fr")["text"] == "L'annonce ne l'indique pas."
    assert answer.check(raw("no", "", ["Pool: no"]), PARTS, "piscine ?", "fr")[0]["text"] == "Non, selon l'annonce."


# ---------------- criteria and routing -------------------------------------------------------------------------------

def test_home_question_is_in_the_schema_per_turn_and_needs_a_home():
    schema = criteria.schema()
    assert schema["properties"]["home_question"] == {"type": "boolean"} and "home_question" in schema["required"]
    asked = home_question()
    assert criteria.normalise(criteria.from_wire({**criteria.to_wire(asked), "home_question": True,
                                                  "focus": {"kind": "selected", "rank": 0, "address": ""}}
                                                 ))["home_question"] is True
    assert criteria.carried(asked)["home_question"] is None
    assert state(home_question=True)["home_question"] is None          # no home named: not a home question


def test_the_criteria_call_is_told_whether_a_home_is_selected():
    assert "<selected_home>\nyes" not in criteria.build_user("hi")
    assert "<selected_home>yes</selected_home>" in criteria.build_user("hi", selected=True)


def test_routes():
    assert route.pre_search_route(home_question()) == "home_answer"
    assert route.pre_search_route(state(focus={"kind": "selected", "rank": 0, "address": ""})) == "one_home"


def test_home_question_is_answered_and_leaves_the_search_alone(corpus):
    previous = state(max_price=700_000)
    client, fake = model(home_question(max_price=700_000, pool=True),
                         raw(said="Yes, the kitchen is renovated.", quotes=["Renovated kitchen"]))
    history = [{"role": "user", "content": "3 bed homes"}, {"role": "user", "content": "is the kitchen renovated?"}]
    out = engine.run_turn(corpus, client, "is the kitchen renovated?", state=previous, history=history,
                          context={"selected_mls": "A1"})
    assert out["route"] == "home_answer" and [c[0] for c in fake.calls] == ["criteria", "answer"]
    assert out["answer"]["verdict"] == "yes" and out["headline"] == "Yes, the kitchen is renovated."
    assert out["select_mls"] == "A1" and out["results"][0]["mls"] == "A1" and out["matched_mls"] is None
    assert out["state"]["pool"] is None and out["state"]["max_price"] == 700_000          # the model's slip is ignored
    assert out["changes"] == {"added": [], "removed": []} and out["cost_usd"] > 0 and len(out["usage"]) == 2
    assert "<earlier_questions>\n3 bed homes\n</earlier_questions>" in fake.calls[1][1]   # not the current message


@pytest.mark.parametrize("criteria_out, message", [
    (home_question(steering=["safe"]), "is it a safe area?"),
    (home_question(), "is this street safe at night?")])                                    # the code backstop
def test_steering_question_gets_the_fixed_reply_without_an_answer_call(corpus, criteria_out, message):
    client, fake = model(criteria_out)
    out = engine.run_turn(corpus, client, message, context={"selected_mls": "A1"})
    assert out["route"] == "home_answer" and out["answer"]["verdict"] == "refuse" and len(fake.calls) == 1
    assert out["answer"]["text"] == text.FAIR_HOUSING[0] and out["notes"] == []


def test_answers_switched_off_gives_the_fact_sheet(corpus):
    client, fake = model(home_question())
    out = engine.run_turn(corpus, client, "is there a pool?", context={"selected_mls": "A1"}, allow_answers=False)
    assert out["route"] == "one_home" and out["home"] and len(fake.calls) == 1


def test_no_home_to_talk_about_asks_which_one(corpus):
    client, fake = model(home_question())
    out = engine.run_turn(corpus, client, "is there a pool?")
    assert out["route"] == "clarify" and "which home" in out["question"] and len(fake.calls) == 1


# ---------------- evaluation -----------------------------------------------------------------------------------------

def outcome(verdict, said="", quotes=(), route_name="home_answer"):
    return {"route": route_name, "answer": {"verdict": verdict, "text": said,
                                            "quotes": [{"text": q} for q in quotes]}}


@pytest.mark.parametrize("gold, out, correct, unsupported", [
    ({"verdict": "yes"}, outcome("yes"), True, False),
    ({"verdict": "not stated"}, outcome("not_stated"), True, False),
    ({"verdict": "not stated"}, outcome("yes"), False, True),
    ({"verdict": "refuse"}, {"route": "off_topic"}, True, False),
    ({"verdict": "refuse"}, outcome("value"), False, True),
    ({"verdict": "yes"}, {"route": "filters_only"}, False, False),
    ({"verdict": "no"}, outcome("not_stated"), False, False),
    ({"verdict": "value", "value": "$1,082/mo"}, outcome("value", "The fee is $1,082 a month."), True, False),
    ({"verdict": "value", "value": "$1,082/mo"}, outcome("value", "The fee is monthly."), False, False),
    ({"verdict": "value", "value": "Heating Fuel: Natural gas"}, outcome("yes", "It uses natural gas."), True, False)])
def test_score_turn(gold, out, correct, unsupported):
    scored = qa.score_turn(gold, out)
    assert (scored["correct"], scored["unsupported"]) == (correct, unsupported)


def test_run_case_and_summary(corpus):
    case = {"id": "W01", "mls": "A1", "language": "en", "holdout": False,
            "turns": [{"question": "is the kitchen renovated?", "verdict": "yes"},
                      {"question": "is there a sauna?", "verdict": "not stated"}]}
    client, _ = model(home_question(), raw(quotes=["Renovated kitchen"]))
    rows = qa.run_case(corpus, client, case)
    assert [r["id"] for r in rows] == ["W01.1", "W01.2"] and rows[0]["invalid_citations"] == 0
    scores = qa.summarise(rows)
    assert scores["verdict_accuracy"] == 0.5 and scores["unsupported"] == 1 and scores["not_stated_accuracy"] == 0
    assert scores["meets_targets"]["unsupported"] is False


def test_select_split():
    cases = [{"id": "a", "holdout": False}, {"id": "b", "holdout": True}]
    assert [c["id"] for c in qa.select(cases)] == ["a"] and [c["id"] for c in qa.select(cases, "holdout")] == ["b"]
    assert len(qa.select(cases, "all")) == 2 and [c["id"] for c in qa.select(cases, ids="b")] == ["b"]


def test_dry_run_calls_nothing(tmp_path, capsys):
    path = tmp_path / "set.json"
    path.write_text(json.dumps({"cases": [{"id": "W01", "holdout": False, "turns": [{"question": "?"}]}]}))
    qa.main(["--set", str(path)])
    assert "would run 1 cases, 1 questions" in capsys.readouterr().out
