"""Routing cases (D37, D39, D40): one typed message each, through engine.run_turn as the chat sends it by default
(wish ranking and one-home answers off), so every case costs at most one criteria call.

    python -m redfin.search.eval.routing                       # no API: what would run, and a cost estimate
    python -m redfin.search.eval.routing --allow-api           # one Haiku call per case the code screen lets through
    options: --ids R06,R11 --snapshot DIR --max-usd 0.02

routing_cases.json holds the messages and the gold answers (committed, no listing data). A full run writes aggregate
scores to scores/routing-<run>.json; the run file with the model's raw criteria stays in the gitignored eval_runs/
(replay.py turns it into the fixture of the offline smoke test). One run of each case: a pass is not a rate.
"""
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

from redfin.search import criteria, data, engine, guard, llm, route
from redfin.search.eval import harness, metrics

CASES = Path(__file__).parent / "routing_cases.json"
USD_PER_CALL = 0.0002            # a guess for the estimate (D41: about $0.00019 a criteria call), plus one cache write
CACHE_WRITE_USD = 0.0007
GOLD_KEYS = ("hard", "any", "range", "optional", "soft")


def load_cases(ids=None):
    """(the earlier search every case follows, the cases)."""
    raw = json.loads(CASES.read_text(encoding="utf-8"))
    cases = raw["cases"]
    if ids:
        wanted = set(ids.split(","))
        cases = [c for c in cases if c["id"] in wanted]
    return raw["previous"], cases


def run_case(corpus, model_client, previous, case):
    """The engine's answer to one case. A case with `selected` has the first listing of the corpus picked on the page."""
    context = {"selected_mls": corpus.frame["mls"].iloc[0]} if case.get("selected") else None
    history = [{"role": "user", "content": previous["message"]}]
    return engine.run_turn(corpus, model_client, case["message"], state=previous["state"], history=history,
                           context=context, allow_rerank=False, allow_answers=False)


def check(previous, case, out):
    """[problems] comparing an answer with the case's gold. [] = passed."""
    expect = case["expect"]
    problems = []
    if out["route"] != expect["route"]:
        problems.append(f"route={out['route']} (gold {expect['route']})")
    if out.get("guard") != expect.get("guard"):
        problems.append(f"guard={out.get('guard')} (gold {expect.get('guard')})")
    calls, wanted_calls = len(out.get("usage") or []), 0 if expect.get("guard") in ("injection", "task") else 1
    if calls != wanted_calls:
        problems.append(f"calls={calls} (gold {wanted_calls})")
    language = expect.get("language", "en")
    if (out.get("language") or "en") != language:
        problems.append(f"language={out.get('language')} (gold {language})")
    noted = "off_topic_note" in (out.get("note_keys") or [])
    if noted != bool(expect.get("note")):
        problems.append(f"off_topic_note={noted} (gold {bool(expect.get('note'))})")
    if "hard" in expect:               # the search must now be exactly this
        gold = {k: expect[k] for k in GOLD_KEYS if k in expect}
        problems += metrics.criteria_diff({**out["state"], "language": "en"}, gold)
    elif route.search_changed(out["state"], criteria.normalise(previous["state"])):
        problems.append("the search changed (gold: unchanged)")
    return problems


def summarise(run):
    """The committed aggregate of a run: counts, failures by case id, cost and prompt hashes."""
    rows = run["cases"]
    usage = [u for r in rows for u in r["usage"]]
    return {"run_id": run["run_id"], "model": run["model"], "snapshot": {k: run["snapshot"][k] for k in ("as_of", "rows")},
            "prompt_hash": llm.hashes_by_purpose(usage), "cases": len(rows),
            "passed": sum(not r["problems"] for r in rows),
            "failed": {r["id"]: r["problems"] for r in rows if r["problems"]},
            "calls": len(usage), "usd": round(sum(u.get("usd", 0.0) for u in usage), 6)}


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m redfin.search.eval.routing", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ids", help="run only these case ids, comma separated (no scores file is written)")
    parser.add_argument("--snapshot", type=Path, default=harness.SNAPSHOT_DIR)
    parser.add_argument("--allow-api", action="store_true", help="required: this spends API credit")
    parser.add_argument("--max-usd", type=float, default=0.02, help="stop the run after this much spend")
    args = parser.parse_args(argv)
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    previous, cases = load_cases(args.ids)
    calls = sum(guard.screen(c["message"]) is None for c in cases)
    estimate = calls * USD_PER_CALL + (CACHE_WRITE_USD if calls else 0)
    if not args.allow_api:
        print(f"would run {len(cases)} cases, {calls} model calls (the code screen answers the rest); estimated cost "
              f"about ${estimate:.4f} on Haiku. Add --allow-api to run.")
        return
    manifest = json.loads((args.snapshot / "manifest.json").read_text(encoding="utf-8"))
    corpus = data.build_corpus(data.local_tables(args.snapshot))
    run_id = time.strftime("%Y%m%d-%H%M") + "-" + uuid.uuid4().hex[:4]
    inner = llm.LLM(llm.make_client(), run_id=f"routing-{run_id}")
    recorder = harness.Recorder(inner)
    print(f"run {run_id}: {len(cases)} cases, ~${estimate:.4f} estimated; ledger ${inner.ledger.total():.5f}")
    run = {"run_id": run_id, "model": llm.HAIKU, "snapshot": manifest, "cases": []}
    spent = 0.0
    for case in cases:
        if spent >= args.max_usd:
            print(f"stopping: this run spent ${spent:.4f} >= --max-usd {args.max_usd}")
            break
        recorder.raw = None
        try:
            out = run_case(corpus, recorder, previous, case)
        except llm.ModelOutputError as exc:
            run["cases"].append({"id": case["id"], "route": None, "problems": [f"error: {exc}"], "usage": [], "raw": None})
            continue
        spent += out["cost_usd"]
        problems = check(previous, case, out)
        run["cases"].append({"id": case["id"], "route": out["route"], "problems": problems, "usage": out["usage"],
                             "raw": recorder.raw})
        print(f"  {case['id']} {out['route']:13s} {'ok' if not problems else 'FAIL ' + '; '.join(problems)}")
    path = harness.RUNS_DIR / f"routing-{run_id}.json"
    harness.save_json(path, run)
    scores = summarise(run)
    complete = not args.ids and len(run["cases"]) == len(cases)
    if complete:
        harness.save_json(harness.SCORES_DIR / f"routing-{run_id}.json", scores)
    print(f"passed {scores['passed']}/{scores['cases']}; {scores['calls']} calls, ${scores['usd']:.5f}; "
          f"ledger ${inner.ledger.total():.5f}")
    print(f"run file {path}" + ("" if complete else " (partial run: no scores file)"))


if __name__ == "__main__":
    main()
