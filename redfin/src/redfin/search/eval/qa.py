"""Evaluation of the answers about one home (D41): run the question set through the chat engine and score it.

    python -m redfin.search.eval.qa                          # no API: what would run, and a cost estimate
    python -m redfin.search.eval.qa --allow-api              # the tuning questions, on Haiku
    python -m redfin.search.eval.qa --split holdout --allow-api
    options: --set FILE --snapshot DIR --ids W01,H14 --max-usd 0.25

The question set (redfin/output/qa_set.json) and the frozen listing snapshot hold listing text and stay gitignored. Each
question goes through engine.run_turn as the chat sends it, with the case's home selected on the page; a follow-up turn
carries the earlier questions. Held-out questions are never used for tuning: their report shows totals only.

Scores:
    verdict accuracy   the predicted verdict equals the gold one. A "value" gold also accepts "yes" when the expected
                       figure or word is in the answer or its quotes. A "refuse" gold accepts any fixed refusal route.
    unsupported        answered yes / partly / no / value where the gold is "not stated" or "refuse" (target 0)
    invalid citations  shown quotes that are not in the listing (target 0; the check in answer.py should prevent it)
    dropped citations  quotes the model returned that the check removed
"""
import argparse
import json
import statistics
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

from redfin import config
from redfin.search import answer as answers, data, engine, llm

SET_FILE = config.PROJECT_DIR / "output" / "qa_set.json"
SNAPSHOT_DIR = config.PROJECT_DIR / "data" / "eval_snapshot"
RUNS_DIR = config.PROJECT_DIR / "data" / "eval_runs"
ANSWERED = ("yes", "partly", "no", "value")
REFUSAL_ROUTES = ("fair_housing", "off_topic", "unanswerable")
TARGETS = {"unsupported": 0, "invalid_citations": 0, "verdict_accuracy": 0.9, "not_stated_accuracy": 0.9}
USD_PER_QUESTION = 0.0005            # a guess for the estimate: one criteria call and one answer call on Haiku


def prediction(out):
    """The verdict an engine answer amounts to, in the set's wording."""
    if out["route"] == "home_answer":
        return out["answer"]["verdict"].replace("_", " ")
    if out["route"] in REFUSAL_ROUTES:
        return "refuse"
    return f"misrouted: {out['route']}"


def value_found(expected, said):
    """True when the expected figure (all its numbers) or, with no number, its words after any "Label:" are in `said`."""
    wanted = answers.numbers(expected)
    if wanted:
        return wanted <= answers.numbers(said)
    return expected.split(":")[-1].strip().lower() in said.lower()


def score_turn(gold, out):
    """{"gold", "pred", "correct", "unsupported", "shown_quotes"} for one question."""
    pred = prediction(out)
    shown = [q["text"] for q in (out.get("answer") or {}).get("quotes") or []]
    verdict = gold["verdict"]
    if verdict == "value":
        said = " ".join([(out.get("answer") or {}).get("text", ""), *shown])
        correct = pred in ("value", "yes") and value_found(gold["value"], said)
    else:
        correct = pred == verdict
    return {"gold": verdict, "pred": pred, "correct": correct, "shown_quotes": shown,
            "unsupported": verdict in ("not stated", "refuse") and pred in ANSWERED}


def share(rows, keep=lambda r: True):
    rows = [r for r in rows if keep(r)]
    return None if not rows else round(sum(r["correct"] for r in rows) / len(rows), 3)


def summarise(rows):
    """Aggregate scores over scored turns (each with score_turn's keys plus id, language, issues, usd, seconds and, for
    the calls it made, prompt_hash {purpose: hash})."""
    seconds = sorted(r["seconds"] for r in rows)
    scores = {
        "prompt_hash": llm.hashes_by_purpose({"purpose": p, "prompt_hash": h} for r in rows
                                             for p, h in (r.get("prompt_hash") or {}).items()),
        "questions": len(rows),
        "verdict_accuracy": share(rows),
        "not_stated_accuracy": share(rows, lambda r: r["gold"] == "not stated"),
        "unsupported": sum(r["unsupported"] for r in rows),
        "invalid_citations": sum(r.get("invalid_citations", 0) for r in rows),
        "dropped_citations": sum(r["issues"].get("bad_quote", 0) for r in rows),
        "replaced_answers": sum(r["issues"].get("replaced_answer", 0) for r in rows),
        "misrouted": sum(r["pred"].startswith("misrouted") for r in rows),
        "by_gold": {v: {"n": n, "accuracy": share(rows, lambda r, v=v: r["gold"] == v)}
                    for v, n in sorted(Counter(r["gold"] for r in rows).items())},
        "french_accuracy": share(rows, lambda r: r["language"] == "fr"),
        "usd": round(sum(r["usd"] for r in rows), 5),
        "latency_s": {"p50": round(statistics.median(seconds), 2),
                      "p95": round(seconds[min(len(seconds) - 1, int(0.95 * len(seconds)))], 2)} if seconds else None,
    }
    scores["meets_targets"] = {
        "unsupported": scores["unsupported"] <= TARGETS["unsupported"],
        "invalid_citations": scores["invalid_citations"] <= TARGETS["invalid_citations"],
        "verdict_accuracy": (scores["verdict_accuracy"] or 0) >= TARGETS["verdict_accuracy"],
        "not_stated_accuracy": scores["not_stated_accuracy"] is None
        or scores["not_stated_accuracy"] >= TARGETS["not_stated_accuracy"],
    }
    return scores


def run_case(corpus, model_client, case):
    """One scored row per turn of a case."""
    rows, state, history = [], None, []
    context = {"selected_mls": case["mls"], "shown_mls": [case["mls"]]}
    home = engine._row(corpus, case["mls"])
    if home is None:
        raise ValueError(f"{case['id']}: home {case['mls']} is not in the snapshot")
    parts = answers.evidence(corpus, home)
    for number, gold in enumerate(case["turns"], start=1):
        started = time.perf_counter()
        history.append({"role": "user", "content": gold["question"]})
        try:
            out = engine.run_turn(corpus, model_client, gold["question"], state=state, history=history[-4:],
                                  context=context, allow_rerank=False, allow_answers=True)
        except llm.ModelOutputError as exc:
            out = {"route": "error", "state": state, "headline": str(exc), "cost_usd": 0.0}
        row = score_turn(gold, out)
        row.update(id=case["id"] if len(case["turns"]) == 1 else f"{case['id']}.{number}", language=case["language"],
                   question=gold["question"], route=out["route"], issues=out.get("issues") or {},
                   answer=(out.get("answer") or {}).get("text") or out.get("headline") or "",
                   invalid_citations=sum(answers.locate(q, parts) is None for q in row["shown_quotes"]),
                   prompt_hash={u["purpose"]: u["prompt_hash"] for u in out.get("usage") or [] if u.get("prompt_hash")},
                   usd=out.get("cost_usd", 0.0), seconds=round(time.perf_counter() - started, 2))
        rows.append(row)
        state = out.get("state")
        history.append({"role": "assistant", "content": out.get("headline") or ""})
    return rows


def select(cases, split="tune", ids=None):
    if ids:
        wanted = set(ids.split(","))
        return [c for c in cases if c["id"] in wanted]
    return [c for c in cases if split == "all" or c["holdout"] == (split == "holdout")]


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m redfin.search.eval.qa", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set", type=Path, default=SET_FILE)
    parser.add_argument("--snapshot", type=Path, default=SNAPSHOT_DIR)
    parser.add_argument("--split", choices=["tune", "holdout", "all"], default="tune")
    parser.add_argument("--ids", help="run only these case ids, comma separated (overrides --split)")
    parser.add_argument("--allow-api", action="store_true", help="required: this spends API credit")
    parser.add_argument("--max-usd", type=float, default=0.25, help="stop the run after this much spend")
    args = parser.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    if not args.set.exists():
        sys.exit(f"no question set at {args.set} (it is gitignored; pass --set)")
    cases = select(json.loads(args.set.read_text(encoding="utf-8"))["cases"], args.split, args.ids)
    questions = sum(len(c["turns"]) for c in cases)
    if not args.allow_api:
        print(f"would run {len(cases)} cases, {questions} questions ({args.split}); estimated cost about "
              f"${questions * USD_PER_QUESTION:.3f} on Haiku. Add --allow-api to run.")
        return
    corpus = data.build_corpus(data.local_tables(args.snapshot))
    run_id = f"qa-{args.split}-{uuid.uuid4().hex[:6]}"
    model_client = llm.LLM(llm.make_client(), run_id=run_id)
    rows = []
    for case in cases:
        spent = sum(r["usd"] for r in rows)
        if spent >= args.max_usd:
            print(f"stopping: this run spent ${spent:.4f} >= --max-usd {args.max_usd}")
            break
        rows += run_case(corpus, model_client, case)
        print(f"\r{len(rows)}/{questions}", end="", flush=True)
    print()
    scores = summarise(rows)
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    out_file = RUNS_DIR / f"{run_id}.json"
    out_file.write_text(json.dumps({"run_id": run_id, "split": args.split, "as_of": corpus.as_of, "scores": scores,
                                    "turns": rows}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(scores, indent=1))
    holdout = {c["id"] for c in cases if c["holdout"]}
    for r in rows:
        if not r["correct"] and r["id"].split(".")[0] not in holdout:
            print(f"MISS {r['id']}: gold {r['gold']} | got {r['pred']} | {r['question']} -> {r['answer'][:120]}")
    if holdout:
        print(f"(misses on {len(holdout)} held-out cases are not listed, so they stay unused for tuning)")
    print(f"saved: {out_file}")


if __name__ == "__main__":
    main()
