"""Records the model's criteria outputs of real runs as the fixture of the offline smoke test. No API.

    python -m redfin.search.eval.replay --run RUN --routing ROUTING_RUN     # -> redfin/tests/fixtures/eval_replay.json

Only the criteria call's output is copied: the search state the model filled from the visitor's message, whose only
inputs are that message, the earlier search and yes/no "a home is selected". It holds no listing text and nothing
derived from MLS data. Rerank and answer outputs quote listings, so they are never recorded (D36); the smoke test
writes its own for a synthetic corpus. `clean` refuses anything that is not a criteria output.
"""
import argparse
import json
from pathlib import Path

from redfin import config
from redfin.search import criteria, llm
from redfin.search.eval import harness

OUT = config.PROJECT_DIR / "tests" / "fixtures" / "eval_replay.json"
MAX_STRING = 200                 # the longest a criteria field is allowed to be (criteria.normalise cuts there too)
ABOUT = ("Recorded outputs of the criteria call (the search state, nothing else) for the committed eval requests and "
         "routing cases, replayed offline by tests/test_eval_replay.py. Written by redfin.search.eval.replay; do not edit "
         "by hand. No listing text and no MLS-derived content.")


def strings(value):
    """Every string inside a JSON value."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from strings(item)


def clean(raw, where):
    """`raw` if it is a criteria output (the schema's keys only, short strings), else ValueError."""
    known = set(criteria.schema()["properties"])
    if not isinstance(raw, dict) or set(raw) - known:
        raise ValueError(f"{where}: not a criteria output")
    if any(len(s) > MAX_STRING or "http" in s for s in strings(raw)):
        raise ValueError(f"{where}: a field is too long or holds a link")
    return raw


def build(run, routing):
    """The fixture from a harness run file and a routing run file."""
    requests = {}
    for request in run["requests"]:
        turns = [t.get("raw_criteria") for t in request["turns"]]
        if any(t is None for t in turns):
            raise ValueError(f"{request['id']}: no recorded criteria output (a failed turn, or a run made before "
                             "raw outputs were kept)")
        requests[request["id"]] = [clean(t, request["id"]) for t in turns]
    cases = {c["id"]: clean(c["raw"], c["id"]) for c in routing["cases"] if c.get("raw") is not None}
    usage = [u for r in run["requests"] for t in r["turns"] for u in t.get("usage") or [] if u.get("purpose") == "criteria"]
    usage += [u for c in routing["cases"] for u in c["usage"] if u.get("purpose") == "criteria"]
    return {"about": ABOUT,
            "recorded": {"model": run["model"], "runs": [run["run_id"], f"routing-{routing['run_id']}"],
                         "prompt_hash": llm.hashes_by_purpose(usage).get("criteria", [])},
            "requests": requests, "routing": cases}


def write(fixture, path=OUT):
    """One recorded output per line, so a re-record reads as a diff."""
    line = lambda v: json.dumps(v, ensure_ascii=False)
    turns = ",\n".join(f"    {line(k)}: [\n      " + ",\n      ".join(map(line, v)) + "\n    ]"
                       for k, v in fixture["requests"].items())
    cases = ",\n".join(f"    {line(k)}: {line(v)}" for k, v in fixture["routing"].items())
    text = ('{\n  "about": ' + line(fixture["about"]) + ',\n  "recorded": ' + line(fixture["recorded"])
            + ',\n  "requests": {\n' + turns + '\n  },\n  "routing": {\n' + cases + "\n  }\n}\n")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m redfin.search.eval.replay", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="a harness run id (data/eval_runs/<id>.json)")
    parser.add_argument("--routing", required=True, help="a routing run id (data/eval_runs/routing-<id>.json)")
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args(argv)
    routing_file = harness.RUNS_DIR / f"routing-{args.routing.removeprefix('routing-')}.json"
    fixture = build(harness.load_run(args.run), json.loads(routing_file.read_text(encoding="utf-8")))
    write(fixture, args.out)
    print(f"{len(fixture['requests'])} requests, {len(fixture['routing'])} routing cases -> {args.out}")


if __name__ == "__main__":
    main()
