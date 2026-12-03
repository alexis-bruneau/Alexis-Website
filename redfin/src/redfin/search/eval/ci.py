"""The listing chat's eval on a pull request that changes a prompt (D45). Called by .github/workflows/eval_prompts.yml.

    python -m redfin.search.eval.ci versions [--src DIR] [--out FILE]   # {purpose: prompt_version} of a checkout (no API)
    python -m redfin.search.eval.ci diff BASE.json HEAD.json [--force]  # run the eval? (run=true|false, maps=... for Actions)
    python -m redfin.search.eval.ci fetch-snapshot [--maps active,sold]  # CI: the frozen corpus, read-only SAS (no API)
    python -m redfin.search.eval.ci run [--maps active,sold] [--max-usd 0.10] [--write-baseline]   # code checks vs baseline

Two chats, two subsets and two baselines (D48): a changed active prompt (criteria, rerank, answer) runs the active
subset against scores/ci-baseline.json, a changed sold prompt (criteria_sold, criteria_sold_pct, rerank_sold) the sold
subset against
scores/ci-baseline-sold.json; both when both changed or the label forces a run. One cap covers the whole run.

Owner-only, once (needs AZURE_STORAGE_CONNECTION_STRING; see LISTING_AGENT.md, "Eval in CI"):
    python -m redfin.search.eval.ci publish-snapshot    # copy the local D36 snapshot to the private redfin-eval container
    python -m redfin.search.eval.ci make-sas --out F    # write a read-only SAS URL for it to file F (never printed)

Only the code-graded checks of the phase b harness run here (criteria vs gold, route, invented MLS, filter violations,
language, quote substring check): no Opus judge, no Message Batches, no Sonnet. A request with any failing check is run
once more and a check counts only when it fails both times (model output varies). Nothing printed or written by this
module holds listing or message text: the Actions log and summary show request ids, check names and counts only.
The pure parts (prompt diff, subset, retry, aggregate, comparison, summary) are tested in redfin/tests/test_eval_ci.py.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from redfin.search.eval import harness

# The CI subset: 10 requests, 14 turns, covering plain filters (F1, F5 held out: distance + fee), a soft wish (S1),
# 3-turn chains (C1 ends in a rerank, C3 in "the cheapest one"), French (FR1 rerank, FR2 filters held out), no match (N1)
# and fair housing (H1 steering inside a search, H3 the fixed reply). Held-out ids are allowed: nothing is tuned on CI
# output. Change this list -> regenerate the baseline (`run --write-baseline` on master's prompts).
CI_IDS = ("F1", "F5", "S1", "C1", "C3", "FR1", "FR2", "N1", "H1", "H3")

# The sold chat's subset (D48): 10 requests, 14 turns: filters, a period with a data gap, over asking, a soft wish (a
# rerank), a 3-turn chain with "more recent", a one-home follow-up, a market figure, French and "cannot be visited".
CI_SOLD_IDS = ("SF1", "SD2", "SD3", "SA1", "SW2", "SC1", "SH1", "SM1", "SFR1", "SU3")
SOLD_PURPOSES = ("criteria_sold", "criteria_sold_pct", "rerank_sold")

BASELINE = harness.SCORES_DIR / "ci-baseline.json"
BASELINE_SOLD = harness.SCORES_DIR / "ci-baseline-sold.json"
DEFAULT_MAX_USD = 0.10
EVAL_CONTAINER = "redfin-eval"           # private; holds only the frozen eval corpus (D45)
SNAPSHOT_PREFIX = "snapshots/{as_of}/"
SAS_POLICY = "ci-read"                   # stored access policy: delete it to revoke every SAS made from it
SAS_ENV = "EVAL_SNAPSHOT_SAS_URL"

# check name -> metric. A turn counts at most once per check.
CHECK_METRIC = {"criteria": "criteria_failures", "route": "route_mismatches", "language": "language_errors",
                "invented": "invented", "filter_violation": "filter_violations", "bad_quote": "bad_quotes",
                "error": "errors"}
# (metric, rule): "zero" fails on any; "baseline" fails above the committed baseline.
RULES = (("invented", "zero"), ("filter_violations", "zero"), ("criteria_failures", "baseline"),
         ("route_mismatches", "baseline"), ("language_errors", "baseline"), ("bad_quotes", "baseline"),
         ("errors", "baseline"))


# ---------------- pure: prompt versions -----------------------------------------------------------------------------

def diff_prompts(base, head):
    """{"changed", "added", "removed": [purpose, ...], "same": bool} between two {purpose: version} maps."""
    base, head = base or {}, head or {}
    out = {"changed": sorted(p for p in head if p in base and head[p] != base[p]),
           "added": sorted(p for p in head if p not in base),
           "removed": sorted(p for p in base if p not in head)}
    out["same"] = not (out["changed"] or out["added"] or out["removed"])
    return out


def should_run(diff, forced=False):
    """(run?, one-line reason)."""
    if not diff["same"]:
        parts = [f"{k}: {', '.join(diff[k])}" for k in ("changed", "added", "removed") if diff[k]]
        return True, "prompts changed (" + "; ".join(parts) + ")"
    if forced:
        return True, "prompts unchanged; label run-evals is set"
    return False, "prompts unchanged"


VERSIONS_SNIPPET = r"""
import json, sys
from pathlib import Path
src = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(src))
import redfin
here = Path(redfin.__file__).resolve()
if src not in here.parents:
    sys.exit(f"imported redfin from {here}, not from {src}")
from redfin.search import llm
for name in ("criteria", "rerank", "answer"):
    try:
        __import__("redfin.search." + name)
    except ImportError:
        pass
print(json.dumps(llm.prompt_versions() if hasattr(llm, "prompt_versions") else {}, sort_keys=True))
"""


def versions_of(src):
    """{purpose: version} of the redfin package under `src` (a `.../redfin/src` folder), in a fresh interpreter so two
    checkouts never share imported modules."""
    src = Path(src).resolve()
    proc = subprocess.run([sys.executable, "-c", VERSIONS_SNIPPET, str(src)], capture_output=True, text=True,
                          cwd=str(src))
    if proc.returncode != 0:
        raise RuntimeError(f"could not read prompt versions under {src}: {proc.stderr.strip()[-500:]}")
    return json.loads(proc.stdout.strip().splitlines()[-1])


def maps_to_run(diff, forced=False):
    """Which subsets a prompt diff calls for: ["active"], ["sold"], both, or [] (the answer prompt, which both chats
    use and neither subset checks, runs the active one as before)."""
    purposes = {p for k in ("changed", "added", "removed") for p in diff.get(k, [])}
    if forced:
        return ["active", "sold"]
    out = ["active"] if purposes - set(SOLD_PURPOSES) else []
    return out + (["sold"] if purposes & set(SOLD_PURPOSES) else [])


def parse_maps(value):
    """"active,sold" -> ["active", "sold"]; raises on anything else."""
    out = list(dict.fromkeys(m.strip() for m in str(value or "").split(",") if m.strip()))
    if not out or any(m not in ("active", "sold") for m in out):
        raise ValueError(f"--maps takes active and/or sold, not {value!r}")
    return out


def subset_of(map):
    return (CI_SOLD_IDS, BASELINE_SOLD) if map == "sold" else (CI_IDS, BASELINE)


# ---------------- pure: subset, checks, retry, aggregate ------------------------------------------------------------

def select_subset(reqs, ids=CI_IDS):
    """The requests named in `ids`, in that order. Raises if one is missing or named twice."""
    if len(set(ids)) != len(ids):
        raise ValueError(f"duplicate ids in the CI subset: {ids}")
    by_id = {r["id"]: r for r in reqs}
    missing = [i for i in ids if i not in by_id]
    if missing:
        raise ValueError(f"CI subset ids not in requests.json: {missing}")
    return [by_id[i] for i in ids]


def failed_checks(check):
    """Names of the checks one harness.check_turn result fails (an error turn fails "error" only)."""
    if check.get("error"):
        return {"error"}
    out = set()
    if check["criteria_problems"]:
        out.add("criteria")
    if not check["route_ok"]:
        out.add("route")
    if not check["language_ok"]:
        out.add("language")
    if check["invented"]:
        out.add("invented")
    if check["violations"]:
        out.add("filter_violation")
    if check["bad_quotes"]:
        out.add("bad_quote")
    return out


def evaluate(reqs, run_once, can_retry):
    """Runs each request; a request with any failure runs once more and a check counts only when it fails both times.
    run_once(r) -> [set of failed check names, one per turn of r]; can_retry(r) -> bool (False: the cap does not allow
    it, the first result counts). Returns one result dict per request."""
    results = []
    for r in reqs:
        first = [set(s) for s in run_once(r)]
        res = {"id": r["id"], "turns": first, "first": first, "retried": False, "retry_skipped": False}
        if any(first):
            if can_retry(r):
                second = [set(s) for s in run_once(r)]
                res.update(retried=True, turns=[a & b for a, b in zip(first, second)])
            else:
                res["retry_skipped"] = True
        results.append(res)
    return results


def aggregate(results):
    """Metric counts (turns failing each check, after the retry rule) plus how noisy the runs were."""
    m = {metric: 0 for metric in CHECK_METRIC.values()}
    for res in results:
        for failed in res["turns"]:
            for check in failed:
                m[CHECK_METRIC[check]] += 1
    m["requests"] = len(results)
    m["turns"] = sum(len(res["turns"]) for res in results)
    m["retried"] = sum(res["retried"] for res in results)
    m["retry_skipped"] = sum(res["retry_skipped"] for res in results)
    # noise: a request that failed on its first run and passed on its retry; a (turn, check) that failed once only
    m["flaky_requests"] = sum(1 for res in results if res["retried"] and not any(res["turns"]))
    m["flaky_checks"] = sum(len(a - b) for res in results if res["retried"] for a, b in zip(res["first"], res["turns"]))
    return m


def failures(results):
    """{"C1.2": ["route", ...]}: counted failures by turn (ids and check names only)."""
    return {f"{res['id']}.{i + 1}": sorted(failed) for res in results for i, failed in enumerate(res["turns"]) if failed}


def compare(baseline_metrics, pr_metrics):
    """[{"metric", "baseline", "pr", "rule", "ok"}] and whether all pass."""
    rows = []
    for metric, rule in RULES:
        base, pr = baseline_metrics.get(metric, 0), pr_metrics.get(metric, 0)
        ok = pr == 0 if rule == "zero" else pr <= base
        rows.append({"metric": metric, "baseline": base, "pr": pr, "rule": rule, "ok": ok})
    return rows, all(r["ok"] for r in rows)


def render_summary(rows, passed, pr_failures, metrics, spend, estimate, notes=(), title="Chat eval"):
    """Markdown for the GitHub job summary: the metric table, then failing turns (ids and check names only)."""
    rule_text = {"zero": "must be 0", "baseline": "<= baseline"}
    lines = [f"### {title}: {'pass' if passed else 'FAIL'}", "",
             f"{metrics['requests']} requests, {metrics['turns']} turns, code checks only. "
             f"Spend ${spend:.4f} (estimate ${estimate:.4f}).", "",
             "| Metric | Baseline | PR | Rule | Result |", "|---|---:|---:|---|---|"]
    for r in rows:
        lines.append(f"| {r['metric']} | {r['baseline']} | {r['pr']} | {rule_text[r['rule']]} | "
                     f"{'pass' if r['ok'] else '**FAIL**'} |")
    lines += ["", f"Retried {metrics['retried']} request(s); {metrics['flaky_requests']} passed on the retry "
                  f"({metrics['flaky_checks']} check(s) failed once only)."
              + (f" {metrics['retry_skipped']} retry(ies) skipped: the cap." if metrics["retry_skipped"] else "")]
    if pr_failures:
        lines += ["", "**Failing turns** (failed on both runs):", ""]
        lines += [f"- `{tid}`: {', '.join(checks)}" for tid, checks in pr_failures.items()]
    if notes:
        lines += ["", *[f"> {n}" for n in notes]]
    return "\n".join(lines) + "\n"


def _own_versions(versions, map):
    """The versions of the prompts one chat uses: a sold prompt change does not make the active baseline stale."""
    keep = (lambda p: p in SOLD_PURPOSES) if map == "sold" else (lambda p: p not in SOLD_PURPOSES)
    return {p: v for p, v in (versions or {}).items() if keep(p)}


def baseline_notes(baseline, base_versions, head_versions, map="active"):
    """Warnings that do not fail the job (a stale baseline)."""
    notes = []
    baseline = {**baseline, "prompt_versions": _own_versions(baseline.get("prompt_versions"), map)}
    if base_versions is not None:
        base_versions = _own_versions(base_versions, map) or None      # a base without this chat has nothing to compare
    if head_versions is not None:
        head_versions = _own_versions(head_versions, map)
    if base_versions is not None and baseline.get("prompt_versions") != base_versions:
        notes.append("The baseline was made with other prompts than the merge base's; after merging a prompt change, "
                     "refresh it: `python -m redfin.search.eval.ci run --write-baseline` on master.")
    if head_versions is not None and baseline.get("prompt_versions") == head_versions:
        notes.append("This PR's prompts are the baseline's prompts.")
    return notes


# ---------------- files and GitHub Actions --------------------------------------------------------------------------

def file_hashes(directory):
    """{file name: first 16 hex of sha256} of the parquet files in `directory` (the harness manifest's format)."""
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()[:16] for p in sorted(Path(directory).glob("*.parquet"))}


def verify_snapshot(directory, expected):
    """[problems] when the parquet files in `directory` differ from `expected` ({name: hash}); [] = the frozen corpus."""
    got = file_hashes(directory)
    problems = [f"missing {n}" for n in expected if n not in got]
    problems += [f"{n} differs" for n in expected if n in got and got[n] != expected[n]]
    problems += [f"unexpected {n}" for n in got if n not in expected]
    return problems


def load_baseline(path=BASELINE):
    if not Path(path).exists():
        sys.exit(f"no baseline at {path}: run `python -m redfin.search.eval.ci run --write-baseline` on master's prompts")
    return json.loads(Path(path).read_text(encoding="utf-8"))


def github_output(**values):
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            for k, v in values.items():
                handle.write(f"{k}={v}\n")


def write_summary(text, path=None):
    path = path or os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(text)
    print(text)


# ---------------- commands ------------------------------------------------------------------------------------------

def cmd_versions(args):
    src = Path(args.src) if args.src else Path(harness.__file__).resolve().parents[3]
    text = json.dumps(versions_of(src), sort_keys=True)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    print(text)


def cmd_diff(args):
    base = json.loads(Path(args.base).read_text(encoding="utf-8"))
    head = json.loads(Path(args.head).read_text(encoding="utf-8"))
    diff = diff_prompts(base, head)
    run, reason = should_run(diff, forced=args.force)
    maps = maps_to_run(diff, forced=args.force)
    github_output(run=str(run).lower(), maps=",".join(maps))
    if not run:
        write_summary(f"### Chat eval: skipped\n\n{reason} (no API call).\n")
    else:
        print(f"{reason}; subsets: {', '.join(maps)}")


def _container_from_sas():
    url = os.environ.get(SAS_ENV, "")
    if not url:
        sys.exit(f"{SAS_ENV} is not set")
    from azure.storage.blob import ContainerClient
    return ContainerClient.from_container_url(url)


def cmd_fetch_snapshot(args):
    """Downloads the frozen corpus of the baselines asked for into the harness's snapshot folder and checks every hash.
    Errors are reported by type only: an SDK message can echo the request URL, and the URL holds the SAS."""
    baselines = {m: load_baseline(subset_of(m)[1]) for m in parse_maps(args.maps)}
    snap = {"files": {}}
    for map, baseline in baselines.items():
        for name, digest in baseline["snapshot"]["files"].items():
            if snap["files"].setdefault(name, digest) != digest:
                sys.exit(f"the baselines name different {name}: refresh them on one snapshot")
    # both chats' files live in the folder named after the active snapshot's day
    prefix = SNAPSHOT_PREFIX.format(as_of=next(iter(baselines.values()))["snapshot"].get("folder")
                                    or next(iter(baselines.values()))["snapshot"]["as_of"])
    dest = Path(args.dest) if args.dest else harness.SNAPSHOT_DIR
    dest.mkdir(parents=True, exist_ok=True)
    try:
        client = _container_from_sas()
        for name in [*snap["files"], "manifest.json"]:
            data = client.get_blob_client(prefix + name).download_blob().readall()
            (dest / name).write_bytes(data)
    except SystemExit:
        raise
    except Exception as exc:
        sys.exit(f"could not download the eval snapshot ({type(exc).__name__}); check the {SAS_ENV} secret "
                 f"(expired? policy {SAS_POLICY} deleted?), and that `publish-snapshot` has been run since the "
                 f"snapshot gained files")
    problems = verify_snapshot(dest, snap["files"])
    if problems:
        sys.exit(f"the downloaded snapshot is not the baseline's corpus: {problems}")
    print(f"snapshot for {', '.join(baselines)}: {len(snap['files'])} files, hashes match")


def _account_from_conn():
    from redfin import config
    if not config.AZURE_CONN_STR:
        sys.exit("AZURE_STORAGE_CONNECTION_STRING is not set (.env or environment)")
    parts = dict(p.split("=", 1) for p in config.AZURE_CONN_STR.split(";") if "=" in p)
    return parts["AccountName"], parts["AccountKey"]


def cmd_publish_snapshot(args):
    """Owner, once: uploads the local frozen snapshot to the private eval container (never overwrites a blob) and sets
    the read-only stored access policy that CI's SAS is tied to."""
    from azure.core.exceptions import ResourceExistsError
    from azure.storage.blob import AccessPolicy, ContainerSasPermissions
    from redfin.storage import azure_store
    info = harness.manifest()
    problems = verify_snapshot(harness.SNAPSHOT_DIR, info["files"])
    if problems:
        sys.exit(f"local snapshot does not match its manifest: {problems}")
    client = azure_store._client(EVAL_CONTAINER)          # created private when missing
    if client.get_container_properties().public_access:
        sys.exit(f"container {EVAL_CONTAINER} allows public access: refusing to upload listing data")
    prefix = SNAPSHOT_PREFIX.format(as_of=info["as_of"])
    for name in [*info["files"], "manifest.json"]:
        try:
            client.upload_blob(prefix + name, (harness.SNAPSHOT_DIR / name).read_bytes(), overwrite=False)
            print(f"uploaded {prefix}{name}")
        except ResourceExistsError:
            print(f"kept {prefix}{name} (already there; frozen blobs are never overwritten)")
    start = datetime.now(timezone.utc) - timedelta(minutes=5)
    policy = AccessPolicy(permission=ContainerSasPermissions(read=True), start=start,
                          expiry=start + timedelta(days=args.days))
    client.set_container_access_policy(signed_identifiers={SAS_POLICY: policy}, public_access=None)
    print(f"policy {SAS_POLICY}: read only, until {policy.expiry:%Y-%m-%d}")


def cmd_make_sas(args):
    """Writes https://<account>.blob.core.windows.net/redfin-eval?<sas> to --out, tied to the stored policy."""
    from azure.storage.blob import generate_container_sas
    account, key = _account_from_conn()
    token = generate_container_sas(account, EVAL_CONTAINER, account_key=key, policy_id=SAS_POLICY)
    out = Path(args.out)
    out.write_text(f"https://{account}.blob.core.windows.net/{EVAL_CONTAINER}?{token}", encoding="utf-8")
    print(f"SAS URL written to {out} (not printed). Paste it into the GitHub secret {SAS_ENV}, then delete the file.")


def _prepare(map, write_baseline):
    """One chat's part of a run: its subset, corpus, baseline and cost estimate. Exits when the corpus is not the one
    its baseline was made on."""
    ids, path = subset_of(map)
    baseline = None if write_baseline else load_baseline(path)
    reqs = select_subset(harness.load_requests(map=map), ids)
    corpus = harness.load_corpus(map)
    hashes = file_hashes(harness.SNAPSHOT_DIR)
    if baseline:
        if any(hashes.get(n) != h for n, h in baseline["snapshot"]["files"].items()):
            sys.exit(f"the local snapshot is not the {map} baseline's corpus: scores would not be comparable")
        if list(baseline["ids"]) != list(ids):
            sys.exit(f"the {map} baseline was made on another subset: regenerate it with --write-baseline")
    turns, _, usd = harness.estimate(corpus, reqs)
    return {"map": map, "ids": ids, "path": path, "baseline": baseline, "reqs": reqs, "corpus": corpus,
            "hashes": hashes, "turns": turns, "usd": usd}


def _snapshot_record(part):
    """What a baseline records about its corpus: the day, the row count and the hashes of the files it read."""
    info = harness.manifest()
    if part["map"] == "sold":
        files = {n: part["hashes"][n] for n in harness.SOLD_CORPUS_FILES}
        return {"as_of": part["corpus"].as_of, "folder": info["as_of"], "rows": part["corpus"].size, "files": files}
    files = {n: h for n, h in info["files"].items() if n not in harness.SOLD_SNAPSHOT_FILES}
    return {"as_of": info["as_of"], "rows": info["rows"], "files": files}


def cmd_run(args):
    from redfin.search import llm
    maps = parse_maps(args.maps)
    parts = [_prepare(m, args.write_baseline) for m in maps]
    usd = sum(p["usd"] for p in parts)
    worst = 2 * usd                                       # every request retried once
    print(f"CI eval ({', '.join(maps)}): {sum(len(p['reqs']) for p in parts)} requests, "
          f"{sum(p['turns'] for p in parts)} turns, ~${usd:.4f} (worst case with retries ${worst:.4f}), "
          f"cap ${args.max_usd}")
    ledger = harness.check_spend(worst, args.max_usd)     # exits when the estimate passes the cap or the ledger budget
    rec = harness.Recorder(llm.LLM(llm.make_client(), ledger=ledger, run_id=f"eval-ci-{time.strftime('%Y%m%d-%H%M')}"))
    spent = [0.0]                                         # one cap for every subset of this run
    versions = llm.prompt_versions()
    base_versions = json.loads(Path(args.base_versions).read_text(encoding="utf-8")) if args.base_versions else None
    all_passed = True
    for part in parts:
        corpus, turn_usd = part["corpus"], part["usd"] / part["turns"]
        mls_index = {m: i for i, m in enumerate(corpus.frame["mls"])}

        def run_once(r):
            done, cost = harness.run_request(corpus, rec, r, spent_before=spent[0], max_usd=args.max_usd,
                                             turn_usd=turn_usd)
            spent[0] += cost
            out = []
            for i, t in enumerate(r["turns"]):
                turn = done[i] if i < len(done) else {"error": "not run (an earlier turn failed)"}
                out.append(failed_checks(harness.check_turn(corpus, mls_index, turn, t["expect"])))
            return out

        def can_retry(r):
            return spent[0] + turn_usd * len(r["turns"]) < args.max_usd

        before = spent[0]
        try:
            results = evaluate(part["reqs"], run_once, can_retry)
        except llm.BudgetExceeded as exc:
            sys.exit(f"stopped at the cap, no verdict: {exc}; spent ${spent[0]:.4f}")
        metrics = aggregate(results)
        fails = failures(results)
        cost = spent[0] - before
        print(f"{part['map']}: spent ${cost:.4f} (estimate ${part['usd']:.4f})")
        if args.write_baseline:
            about = ("CI eval baseline (D45): aggregates of the CI subset on master's prompts, code checks only, after "
                     "the retry rule. No listing or message text.")
            if part["map"] == "sold":
                about = about.replace("CI eval baseline (D45)", "Sold chat CI eval baseline (D48)")
            out = {"about": about, "made": time.strftime("%Y-%m-%d"), "model": llm.HAIKU, "ids": list(part["ids"]),
                   "prompt_versions": _own_versions(versions, part["map"]), "snapshot": _snapshot_record(part),
                   "metrics": metrics, "failures": fails, "spend_usd": round(cost, 5)}
            harness.save_json(part["path"], out)
            print(json.dumps({"metrics": metrics, "failures": fails}, indent=1))
            print(f"baseline -> {part['path']}")
            continue
        rows, passed = compare(part["baseline"]["metrics"], metrics)
        title = "Chat eval" if part["map"] == "active" else "Sold chat eval"
        write_summary(render_summary(rows, passed, fails, metrics, cost, part["usd"],
                                     baseline_notes(part["baseline"], base_versions, versions, part["map"]),
                                     title=title), args.summary)
        all_passed &= passed
    if not all_passed:
        sys.exit(1)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m redfin.search.eval.ci", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("versions")
    p.add_argument("--src", help="a redfin/src folder (default: this checkout)")
    p.add_argument("--out")
    p.set_defaults(fn=cmd_versions)
    p = sub.add_parser("diff")
    p.add_argument("base")
    p.add_argument("head")
    p.add_argument("--force", action="store_true", help="run even when the prompts are unchanged (label run-evals)")
    p.set_defaults(fn=cmd_diff)
    p = sub.add_parser("fetch-snapshot")
    p.add_argument("--dest", help="folder to download into (default: the harness snapshot folder)")
    p.add_argument("--maps", default="active", help="active, sold or active,sold")
    p.set_defaults(fn=cmd_fetch_snapshot)
    p = sub.add_parser("publish-snapshot")
    p.add_argument("--days", type=int, default=365, help="how long the read-only policy lasts (default 365)")
    p.set_defaults(fn=cmd_publish_snapshot)
    p = sub.add_parser("make-sas")
    p.add_argument("--out", required=True)
    p.set_defaults(fn=cmd_make_sas)
    p = sub.add_parser("run")
    p.add_argument("--max-usd", type=float, default=DEFAULT_MAX_USD)
    p.add_argument("--write-baseline", action="store_true")
    p.add_argument("--maps", default="active", help="active, sold or active,sold (--write-baseline writes only these)")
    p.add_argument("--base-versions", help="JSON from `versions` on the merge base (for the stale-baseline note)")
    p.add_argument("--summary", help="markdown file to append to (default: $GITHUB_STEP_SUMMARY, if set)")
    p.set_defaults(fn=cmd_run)
    args = parser.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
