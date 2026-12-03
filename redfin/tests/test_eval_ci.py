"""redfin.search.eval.ci (D45): prompt diff, subset, retry rule, aggregates, baseline comparison, summary. Offline."""
import json

import pytest

from redfin.search.eval import ci, harness


# ---------------- prompt versions ------------------------------------------------------------------------------------

def test_unchanged_prompts_skip():
    v = {"criteria": "a", "rerank": "b"}
    d = ci.diff_prompts(v, dict(v))
    assert d["same"] and ci.should_run(d) == (False, "prompts unchanged")


def test_a_changed_prompt_runs_and_is_named():
    d = ci.diff_prompts({"criteria": "a", "rerank": "b"}, {"criteria": "a2", "rerank": "b"})
    assert d == {"changed": ["criteria"], "added": [], "removed": [], "same": False}
    run, reason = ci.should_run(d)
    assert run and "criteria" in reason


def test_a_new_or_removed_purpose_counts_as_a_change():
    d = ci.diff_prompts({"criteria": "a"}, {"criteria": "a", "answer": "c"})
    assert d["added"] == ["answer"] and ci.should_run(d)[0]
    d = ci.diff_prompts({}, {"criteria": "a"})        # a base before prompt_versions existed
    assert d["added"] == ["criteria"] and ci.should_run(d)[0]
    d = ci.diff_prompts({"criteria": "a", "answer": "c"}, {"criteria": "a"})
    assert d["removed"] == ["answer"] and ci.should_run(d)[0]


def test_the_label_forces_a_run():
    run, reason = ci.should_run(ci.diff_prompts({"x": "1"}, {"x": "1"}), forced=True)
    assert run and "run-evals" in reason


def test_versions_of_this_checkout_match_the_imported_modules():
    from redfin.search import answer, criteria, llm, rerank  # noqa: F401  (registers the prompts)
    src = harness.config.PROJECT_DIR / "src"
    assert ci.versions_of(src) == llm.prompt_versions()


# ---------------- subset ---------------------------------------------------------------------------------------------

def test_the_ci_subset_exists_and_covers_the_categories():
    reqs = ci.select_subset(harness.load_requests())
    assert [r["id"] for r in reqs] == list(ci.CI_IDS) and len(reqs) == 10
    cats = {r["category"] for r in reqs}
    assert {"filters", "chain", "french", "no_match", "fair_housing"} <= cats


def test_subset_selection_keeps_order_and_rejects_missing_or_duplicate_ids():
    reqs = [{"id": "A"}, {"id": "B"}, {"id": "C"}]
    assert [r["id"] for r in ci.select_subset(reqs, ("C", "A"))] == ["C", "A"]
    with pytest.raises(ValueError, match="not in requests.json"):
        ci.select_subset(reqs, ("A", "Z"))
    with pytest.raises(ValueError, match="duplicate"):
        ci.select_subset(reqs, ("A", "A"))


def test_the_committed_baseline_matches_the_subset_and_holds_no_text():
    base = json.loads(ci.BASELINE.read_text(encoding="utf-8"))
    assert base["ids"] == list(ci.CI_IDS)
    assert set(base["metrics"]) >= {m for m, _ in ci.RULES}
    assert set(base["failures"]) <= {f"{r['id']}.{i + 1}" for r in ci.select_subset(harness.load_requests())
                                     for i in range(len(r["turns"]))}
    assert all(set(v) <= set(ci.CHECK_METRIC) for v in base["failures"].values())
    assert set(base) == {"about", "made", "model", "ids", "prompt_versions", "snapshot", "metrics", "failures",
                         "spend_usd"}
    assert set(base["snapshot"]) == {"as_of", "rows", "files"}
    assert all(isinstance(v, int) for v in base["metrics"].values())


# ---------------- checks, retry, aggregate ---------------------------------------------------------------------------

def check(**kw):
    out = {"criteria_problems": [], "route_ok": True, "invented": [], "violations": [], "quotes": 0, "bad_quotes": 0,
           "language_ok": True, "error": None}
    out.update(kw)
    return out


def test_failed_checks_names_each_check():
    assert ci.failed_checks(check()) == set()
    got = ci.failed_checks(check(criteria_problems=["x"], route_ok=False, language_ok=False, invented=["M1"],
                                 violations=["M2"], bad_quotes=1))
    assert got == {"criteria", "route", "language", "invented", "filter_violation", "bad_quote"}
    assert ci.failed_checks(check(error="boom", route_ok=False, criteria_problems=["error: boom"])) == {"error"}


def fake_runner(script):
    """script: {request id: [first result, second result, ...]}, each a list of failure sets per turn."""
    calls = {}

    def run_once(r):
        n = calls.get(r["id"], 0)
        calls[r["id"]] = n + 1
        return script[r["id"]][n]
    return run_once, calls


def test_a_failure_is_retried_and_counts_only_when_it_repeats():
    reqs = [{"id": "A"}, {"id": "B"}, {"id": "C"}]
    run_once, calls = fake_runner({
        "A": [[set()]],                                       # passes: not retried
        "B": [[{"route"}], [set()]],                          # flaky: passes on the retry
        "C": [[{"criteria", "route"}, set()], [{"criteria"}, {"language"}]],   # criteria repeats; the rest does not
    })
    results = ci.evaluate(reqs, run_once, lambda r: True)
    assert calls == {"A": 1, "B": 2, "C": 2}
    assert [r["turns"] for r in results] == [[set()], [set()], [{"criteria"}, set()]]
    m = ci.aggregate(results)
    assert m["criteria_failures"] == 1 and m["route_mismatches"] == 0 and m["language_errors"] == 0
    assert m["retried"] == 2 and m["flaky_requests"] == 1 and m["flaky_checks"] == 2
    assert m["turns"] == 4 and m["requests"] == 3
    assert ci.failures(results) == {"C.1": ["criteria"]}


def test_without_room_under_the_cap_the_first_result_counts():
    run_once, calls = fake_runner({"A": [[{"invented"}]]})
    results = ci.evaluate([{"id": "A"}], run_once, lambda r: False)
    assert calls == {"A": 1} and results[0]["retry_skipped"]
    assert ci.aggregate(results)["invented"] == 1 and ci.aggregate(results)["retry_skipped"] == 1


# ---------------- baseline comparison --------------------------------------------------------------------------------

BASE = {"criteria_failures": 2, "route_mismatches": 1, "language_errors": 0, "invented": 0, "filter_violations": 0,
        "bad_quotes": 0, "errors": 0}


def verdict(**pr):
    rows, passed = ci.compare(BASE, {**BASE, **pr})
    return passed, {r["metric"]: r["ok"] for r in rows}


def test_equal_to_the_baseline_passes():
    assert verdict()[0]


@pytest.mark.parametrize("metric", ["invented", "filter_violations"])
def test_any_invented_mls_or_filter_violation_fails(metric):
    passed, ok = verdict(**{metric: 1})
    assert not passed and not ok[metric]


def test_zero_rules_fail_even_when_the_baseline_had_some():
    rows, passed = ci.compare({**BASE, "invented": 3}, {**BASE, "invented": 1})
    assert not passed


@pytest.mark.parametrize("metric", ["criteria_failures", "route_mismatches", "language_errors", "bad_quotes", "errors"])
def test_above_the_baseline_fails_and_at_or_below_passes(metric):
    passed, ok = verdict(**{metric: BASE[metric] + 1})
    assert not passed and not ok[metric]
    if BASE[metric]:
        assert verdict(**{metric: BASE[metric] - 1})[0]


# ---------------- summary --------------------------------------------------------------------------------------------

def test_summary_has_the_table_and_ids_and_check_names_only():
    metrics = {**BASE, "criteria_failures": 3, "requests": 10, "turns": 14, "retried": 2, "retry_skipped": 0,
               "flaky_requests": 1, "flaky_checks": 1}
    rows, passed = ci.compare(BASE, metrics)
    text = ci.render_summary(rows, passed, {"C3.3": ["criteria"], "H1.1": ["criteria", "route"]}, metrics,
                             0.0213, 0.0165, ["stale baseline"])
    assert text.startswith("### Chat eval: FAIL")
    assert "| Metric | Baseline | PR | Rule | Result |" in text
    assert "| criteria_failures | 2 | 3 | <= baseline | **FAIL** |" in text
    assert "| invented | 0 | 0 | must be 0 | pass |" in text
    assert "- `H1.1`: criteria, route" in text and "$0.0213" in text and "> stale baseline" in text
    rows, passed = ci.compare(BASE, {**metrics, "criteria_failures": 2})
    assert ci.render_summary(rows, passed, {}, metrics, 0.0, 0.0).startswith("### Chat eval: pass")


def test_baseline_notes_flag_a_stale_baseline():
    base = {"prompt_versions": {"criteria": "a"}}
    assert ci.baseline_notes(base, {"criteria": "a"}, {"criteria": "b"}) == []
    assert "refresh" in ci.baseline_notes(base, {"criteria": "old"}, {"criteria": "b"})[0]


# ---------------- snapshot -------------------------------------------------------------------------------------------

def test_verify_snapshot_detects_a_changed_missing_or_extra_file(tmp_path):
    (tmp_path / "a.parquet").write_bytes(b"one")
    (tmp_path / "b.parquet").write_bytes(b"two")
    expected = ci.file_hashes(tmp_path)
    assert ci.verify_snapshot(tmp_path, expected) == []
    (tmp_path / "a.parquet").write_bytes(b"changed")
    (tmp_path / "b.parquet").unlink()
    (tmp_path / "c.parquet").write_bytes(b"new")
    assert sorted(ci.verify_snapshot(tmp_path, expected)) == ["a.parquet differs", "missing b.parquet",
                                                               "unexpected c.parquet"]


def test_diff_command_writes_the_actions_output_and_summary(tmp_path, monkeypatch):
    (tmp_path / "b.json").write_text('{"criteria": "a"}')
    (tmp_path / "h.json").write_text('{"criteria": "a"}')
    monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / "out"))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "sum"))
    ci.main(["diff", str(tmp_path / "b.json"), str(tmp_path / "h.json")])
    assert (tmp_path / "out").read_text() == "run=false\nmaps=\n"
    assert "prompts unchanged" in (tmp_path / "sum").read_text(encoding="utf-8")
    (tmp_path / "h.json").write_text('{"criteria": "b"}')
    ci.main(["diff", str(tmp_path / "b.json"), str(tmp_path / "h.json")])
    assert (tmp_path / "out").read_text() == "run=false\nmaps=\nrun=true\nmaps=active\n"


# ---------------- the sold chat (D48) --------------------------------------------------------------------------------

@pytest.mark.parametrize("changed, maps", [
    ([], []), (["criteria"], ["active"]), (["rerank"], ["active"]), (["answer"], ["active"]),
    (["criteria_sold"], ["sold"]), (["rerank_sold"], ["sold"]), (["criteria", "criteria_sold"], ["active", "sold"])])
def test_a_changed_prompt_runs_its_own_chats_subset(changed, maps):
    diff = ci.diff_prompts({p: "a" for p in changed} or {"criteria": "a"}, {p: "b" for p in changed} or {"criteria": "a"})
    assert ci.maps_to_run(diff) == maps
    assert ci.maps_to_run(diff, forced=True) == ["active", "sold"]


def test_adding_the_sold_prompts_runs_the_sold_subset_only():
    diff = ci.diff_prompts({"criteria": "a"}, {"criteria": "a", "criteria_sold": "b", "rerank_sold": "c"})
    assert ci.maps_to_run(diff) == ["sold"] and ci.should_run(diff)[0]


def test_parse_maps():
    assert ci.parse_maps("active") == ["active"] and ci.parse_maps("sold, active,sold") == ["sold", "active"]
    for bad in ("", "rented", None):
        with pytest.raises(ValueError):
            ci.parse_maps(bad)


def test_the_sold_subset_exists_and_covers_the_categories():
    reqs = ci.select_subset(harness.load_requests(map="sold"), ci.CI_SOLD_IDS)
    assert len(reqs) == 10
    assert {r["category"] for r in reqs} >= {"filters", "dates", "asking", "soft", "chain", "one_home", "market",
                                              "french", "unanswerable"}
    assert any(t["expect"]["route"] == "rerank" for r in reqs for t in r["turns"])


def test_the_sold_baseline_matches_its_subset_and_holds_no_text():
    base = json.loads(ci.BASELINE_SOLD.read_text(encoding="utf-8"))
    assert base["ids"] == list(ci.CI_SOLD_IDS)
    # a baseline made before D50 has no percentage prompt; the subset never uses it
    assert {"criteria_sold", "rerank_sold"} <= set(base["prompt_versions"]) <= set(ci.SOLD_PURPOSES)
    assert set(base["snapshot"]) == {"as_of", "folder", "rows", "files"}
    assert set(base["snapshot"]["files"]) == set(harness.SOLD_CORPUS_FILES)
    active = json.loads(ci.BASELINE.read_text(encoding="utf-8"))
    for name, digest in base["snapshot"]["files"].items():              # shared files are the same frozen ones
        assert active["snapshot"]["files"].get(name, digest) == digest
    assert base["snapshot"]["folder"] == active["snapshot"]["as_of"]
    assert all(isinstance(v, int) for v in base["metrics"].values())


def test_a_stale_note_looks_only_at_that_chats_prompts():
    baseline = {"prompt_versions": {"criteria": "a", "rerank": "b"}}
    head = {"criteria": "a", "rerank": "b", "criteria_sold": "x"}
    assert ci.baseline_notes(baseline, {"criteria": "a", "rerank": "b"}, head) == [
        "This PR's prompts are the baseline's prompts."]
    sold = {"prompt_versions": {"criteria_sold": "x"}}
    assert ci.baseline_notes(sold, {"criteria": "a"}, head, "sold") == ["This PR's prompts are the baseline's prompts."]


def test_fetch_snapshot_downloads_the_files_of_the_baselines_asked_for(tmp_path, monkeypatch):
    blobs = {f"snapshots/2026-11-28/{n}": n.encode() for n in ("a.parquet", "s.parquet", "t.parquet", "manifest.json")}

    class Blob:
        def __init__(self, name):
            self.name = name

        def download_blob(self):
            data = blobs[self.name]
            return type("D", (), {"readall": lambda self: data})()

    monkeypatch.setattr(ci, "_container_from_sas", lambda: type("C", (), {"get_blob_client": lambda self, n: Blob(n)})())
    digest = lambda n: ci.hashlib.sha256(n.encode()).hexdigest()[:16]
    active = {"snapshot": {"as_of": "2026-11-28", "rows": 1, "files": {n: digest(n) for n in ("a.parquet", "s.parquet")}}}
    sold = {"snapshot": {"as_of": "2026-11-26", "folder": "2026-11-28", "rows": 1,
                         "files": {n: digest(n) for n in ("s.parquet", "t.parquet")}}}
    monkeypatch.setattr(ci, "load_baseline", lambda path=ci.BASELINE: sold if path == ci.BASELINE_SOLD else active)
    for maps, expected in (("active", {"a.parquet", "s.parquet"}), ("sold", {"s.parquet", "t.parquet"}),
                           ("active,sold", {"a.parquet", "s.parquet", "t.parquet"})):
        dest = tmp_path / maps.replace(",", "-")
        ci.main(["fetch-snapshot", "--maps", maps, "--dest", str(dest)])
        assert {p.name for p in dest.glob("*.parquet")} == expected and (dest / "manifest.json").exists()
