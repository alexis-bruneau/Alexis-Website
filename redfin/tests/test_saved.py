"""redfin.saved (saved searches, D54): offline, with a fake model and in-memory tables.

The listings and the geography are those of test_search.py. A "next day" is the same tables with another census day,
listings added or removed and texts changed.
"""
import json
import re
from types import SimpleNamespace

import pytest
from azure.core.exceptions import ResourceNotFoundError

from redfin.saved import daily, judge, match, run
from redfin.saved.store import SavedStore
from redfin.search import criteria, data, llm, verify
from test_search import corpus, listing, nb, tables  # noqa: F401  (corpus and nb are fixtures)

ALL = [m for m in ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "B1", "C1")]


# ---------------- in-memory tables and a fake judge ------------------------------------------------------------------
class Table:
    def __init__(self):
        self.rows = {}

    def upsert_entity(self, entity, mode=None):
        self.rows[(entity["PartitionKey"], entity["RowKey"])] = dict(entity)

    def get_entity(self, pk, rk):
        if (pk, rk) not in self.rows:
            raise ResourceNotFoundError("missing")
        return dict(self.rows[(pk, rk)])

    def delete_entity(self, pk, rk):
        self.rows.pop((pk, rk), None)

    def query_entities(self, query_filter, parameters=None):
        return [dict(r) for (pk, _), r in sorted(self.rows.items()) if pk == parameters["pk"]]

    def list_entities(self):
        return [dict(r) for _, r in sorted(self.rows.items())]

    def submit_transaction(self, operations):
        assert len(operations) <= 100
        assert len({op[1]["PartitionKey"] for op in operations}) == 1, "one partition per transaction"
        for kind, entity, *_ in operations:
            if kind == "delete":
                self.delete_entity(entity["PartitionKey"], entity["RowKey"])
            else:
                self.upsert_entity(entity)


class Tables(dict):
    def __call__(self, name):
        return self.setdefault(name, Table())


class Judge:
    """Matches a candidate when its description holds `word`; quotes that word with the text around it."""

    def __init__(self, word="kitchen", quote=None, stop_reason="end_turn"):
        self.word, self.quote, self.stop_reason, self.seen = word, quote, stop_reason, []

    def create(self, **kwargs):
        user = kwargs["messages"][0]["content"]
        assert kwargs["system"][0]["text"] == judge.SYSTEM
        matches, batch = [], []
        for position, card in re.findall(r'<listing position="(\d+)">\n(.*?)\n</listing>', user, re.S):
            batch.append(re.search(r"MLS (\w+)", card).group(1))
            description = card.split("Description: ")[1]
            found = re.search(rf"[^.]*{self.word}[^.]*", description, re.I)
            if found:
                matches.append({"position": int(position), "reason": f"Mentions the {self.word}.",
                                "quote": self.quote or " ".join(found.group(0).split()[:20])})
        self.seen.append(batch)
        return SimpleNamespace(content=[SimpleNamespace(type="text", text=json.dumps({"matches": matches}))],
                               stop_reason=self.stop_reason,
                               usage=SimpleNamespace(input_tokens=1000, output_tokens=200, cache_read_input_tokens=0,
                                                     cache_creation_input_tokens=0))

    @property
    def judged(self):
        return [mls for batch in self.seen for mls in batch]


def model_of(messages, ledger=None, budget=5.0):
    return llm.LLM(SimpleNamespace(messages=messages), ledger=ledger or llm.Ledger(path=None), budget_usd=budget)


def day_corpus(nb, as_of="2026-11-28", add=(), remove=(), texts=None, prices=None):
    out = tables()
    listings, text, features, location = (out[k] for k in ("listings", "text", "features", "location"))
    for mls, description in add:
        listings.loc[len(listings)] = listing(mls, 0.5, 0.5, 555_000, 3, "Townhouse", 0)
        text.loc[len(text)] = {"mls": mls, "description": description, "highlight_tags": [], "key_facts": [],
                               "ai_summary": "", "ai_details": "{}"}
        features.loc[len(features)] = {**features.iloc[0].to_dict(), "mls": mls}
        location.loc[len(location)] = {**location.iloc[0].to_dict(), "property_id": f"P{mls}"}
    for mls, description in (texts or {}).items():
        text.loc[text["mls"] == mls, "description"] = description
    for mls, price in (prices or {}).items():
        listings.loc[listings["mls"] == mls, "list_price"] = price
    out["listings"] = listings[~listings["mls"].isin(remove)].assign(as_of=as_of)
    return data.build_corpus(out, nb)


def prompt_search(store, soft="renovated kitchen", search_id="s1", user_id="u1", **hard):
    state = criteria.normalise({"soft": [{"text": soft, "terms": soft.split()}] if soft else [], **hard})
    return put(store, "prompt", {"state": state}, search_id, user_id, prompt=soft)


def put(store, kind, crit, search_id="s1", user_id="u1", prompt="", name="Mine"):
    search = {"id": search_id, "user_id": user_id, "name": name, "kind": kind, "prompt": prompt, "criteria": crit,
              "version": 1, "created_at": "2026-11-28T00:00:00"}
    store.put_search(search)
    return store.search(user_id, search_id)


@pytest.fixture()
def store():
    return SavedStore(Tables())


def new_mls(store, search):
    search = store.search(search["user_id"], search["id"])
    return sorted(m for m, r in store.matches(search["id"]).items() if run.is_new(r, search))


# ---------------- criteria and hard filters --------------------------------------------------------------------------
def found(corpus, kind, crit):
    return sorted(corpus.frame["mls"].iloc[match.candidates(corpus, kind, crit)])


def test_a_filter_search_uses_the_maps_area_and_filters(corpus):
    filters = {"max_price": 600_000, "beds": [3]}
    assert found(corpus, "filters", {"area": {"type": "all"}, "filters": filters}) == ["A1", "A2", "A5", "A6", "A7"]
    assert found(corpus, "filters", {"area": {"type": "neighbourhood", "id": 3002}, "filters": {}}) == ["B1"]
    circle = {"type": "circle", "center": [0.5, 0.5], "radius_km": 1}
    assert found(corpus, "filters", {"area": circle, "filters": {}}) == ["A1"]
    newest_first = match.candidates(corpus, "filters", {"area": {"type": "all"}, "filters": {"max_dom": 3}})
    assert list(corpus.frame["mls"].iloc[newest_first]) == ["A1", "A2", "A3"]


def test_a_prompt_search_applies_hard_criteria_without_relaxing_and_ranks_by_the_wish(corpus):
    state = criteria.normalise({"beds_min": 3, "max_price": 560_000,
                                "soft": [{"text": "renovated kitchen", "terms": ["kitchen"]}]})
    positions = match.candidates(corpus, "prompt", {"state": state})
    mls = list(corpus.frame["mls"].iloc[positions])
    assert sorted(mls) == ["A1", "A5", "A6"] and mls[-1] != "A1"
    nothing = criteria.normalise({"max_price": 1000})
    assert match.candidates(corpus, "prompt", {"state": nothing}) == []


def test_only_sane_filters_and_areas_are_kept(nb):
    assert match.clean_filters({"max_price": 600000.0, "beds": [4, 3], "ptypes": ["Townhome"], "changes": [],
                                "min_dom": None}) == {"max_price": 600000, "beds": [3, 4], "ptypes": ["Townhome"]}
    for bad in ({"max_price": -1}, {"max_price": "1"}, {"beds": [9]}, {"ptypes": ["Castle"]}, {"surprise": 1},
                {"min_price": 5, "max_price": 4}, {"changes": ["sideways"]}, {"max_dom": True}, None):
        with pytest.raises(ValueError):
            match.clean_filters(bad)
    assert match.clean_area({"type": "all"}, nb) == {"type": "all"}
    assert match.clean_area({"type": "neighbourhood", "id": 3001}, nb) == {"type": "neighbourhood", "id": 3001}
    assert match.clean_area({"type": "circle", "center": [45.4, -75.7], "radius_km": 3}, nb)["radius_km"] == 3
    for bad in (None, {"type": "box"}, {"type": "neighbourhood", "id": 99}, {"type": "circle", "center": [0, 0],
                "radius_km": 3}, {"type": "circle", "center": [45.4, -75.7], "radius_km": 500}):
        with pytest.raises(ValueError):
            match.clean_area(bad, nb)
    with pytest.raises(ValueError):
        match.clean_name("   ")
    with pytest.raises(ValueError):
        match.clean_name("x" * 41)
    assert match.clean_name("  Kanata \n homes ") == "Kanata homes"


def test_the_chat_still_gets_five_picks_and_a_saved_search_every_match(corpus):
    rows = [{**corpus.frame.iloc[i].to_dict(), "_position": i} for i in range(9)]
    picks = [{"position": i, "quote": "", "reason": "Fine."} for i in range(1, 10)]
    assert len(verify.verify(picks, rows, range(9), criteria.empty_state())[0]) == 5
    assert len(verify.verify(picks, rows, range(9), criteria.empty_state(), max_picks=9)[0]) == 9
    assert judge.PURPOSE not in llm.prompt_versions()           # the chat eval's registry holds the chat's prompts only


# ---------------- one search ----------------------------------------------------------------------------------------
def test_a_filter_search_keeps_first_seen_and_only_later_arrivals_are_new(store, nb):
    search = put(store, "filters", {"area": {"type": "neighbourhood", "id": 3001}, "filters": {"max_price": 600_000}})
    messages = Judge()
    first, error = run.run_one(store, day_corpus(nb), search, model=model_of(messages))
    assert error is None and not messages.seen and first["matched"] == 6 and first["new_count"] == 0
    second, _ = run.run_one(store, day_corpus(nb, "2026-11-29", add=[("A8", "A new one.")], remove=["A2"]), first)
    assert second["matched"] == 6 and second["new_count"] == 1 and new_mls(store, second) == ["A8"]
    rows = store.matches("s1")
    assert "A2" not in rows and rows["A1"]["first_seen"] == "2026-11-28" and rows["A1"]["last_seen"] == "2026-11-29"
    third, _ = run.run_one(store, day_corpus(nb, "2026-11-30", add=[("A8", "A new one.")], remove=["A2"]), second)
    assert third["new_count"] == 0 and store.matches("s1")["A8"]["first_seen"] == "2026-11-29"


def test_the_first_run_judges_the_best_candidates_and_the_rest_waits(store, nb):
    messages = Judge()
    current, _ = run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(messages), limit=3)
    # four homes mention a kitchen: the first batch is three of them, not the three newest
    assert len(messages.seen) == 1 and set(messages.judged) < {"A1", "A5", "A6", "A7"} and len(messages.judged) == 3
    assert current["candidates"] == 9 and current["pending"] == 6 and current["matched"] == 3
    row = store.matches("s1")["A7"]
    assert row["quote"] == "Kitchen renovated in 2022" and row["rank"] in (1, 2, 3)


def test_a_cached_verdict_never_calls_the_model_again_until_the_text_changes(store, nb):
    messages = Judge()
    current, _ = run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(messages))
    assert sorted(messages.judged) == ALL and current["pending"] == 0
    again = Judge()
    same, _ = run.run_one(store, day_corpus(nb, "2026-11-29", prices={"A1": 400_000}), current, model=model_of(again))
    assert again.seen == [] and same["matched"] == 4 and same["new_count"] == 0       # a price change is not a new verdict
    changed = Judge()
    after, _ = run.run_one(store, day_corpus(nb, "2026-11-30", texts={"A2": "Now with a new kitchen."},
                                             add=[("A8", "Chef kitchen.")]), same, model=model_of(changed))
    assert sorted(changed.judged) == ["A2", "A8"]
    assert after["matched"] == 6 and after["new_count"] == 2 and new_mls(store, after) == ["A2", "A8"]


def test_homes_reached_later_from_the_first_day_are_not_new(store, nb):
    search = prompt_search(store, soft="backyard")
    current, _ = run.run_one(store, day_corpus(nb), search, model=model_of(Judge("kitchen")), limit=2)
    assert current["pending"] == 7
    later, _ = run.run_one(store, day_corpus(nb, "2026-11-29"), current, model=model_of(Judge("kitchen")))
    assert later["pending"] == 0 and later["matched"] == 4 and later["new_count"] == 0
    assert {r["first_seen"] for r in store.matches("s1").values()} == {"2026-11-28"}


def test_an_old_match_waiting_for_a_new_verdict_loses_a_quote_that_is_gone(store, nb):
    current, _ = run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(Judge()))
    assert store.matches("s1")["A5"]["quote"]
    after, _ = run.run_one(store, day_corpus(nb, "2026-11-29", texts={"A5": "Sold as is."}), current)   # no model
    assert after["pending"] == 1 and store.matches("s1")["A5"]["quote"] == ""


def test_an_invented_quote_is_dropped_and_the_reason_comes_from_the_listing(store, nb):
    run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(Judge(quote="gold plated taps")))
    row = store.matches("s1")["A1"]
    assert row["quote"] == "" and "Mentions" not in row["reason"] and row["reason"]


def test_an_unusable_answer_leaves_the_batch_pending(store, nb):
    current, error = run.run_one(store, day_corpus(nb), prompt_search(store),
                                 model=model_of(Judge(stop_reason="max_tokens")))
    assert isinstance(error, llm.ModelOutputError) and current["pending"] == 9 and current["matched"] == 0


def test_a_search_deleted_or_changed_while_it_ran_gets_nothing_written(store, nb):
    corpus_ = day_corpus(nb)
    plan = run.plan(store, corpus_, prompt_search(store))
    run.judge_batch(store, corpus_, plan, plan.order, model_of(Judge()))
    store.delete_search("u1", "s1")
    run.judge_batch(store, corpus_, plan, plan.order[:1], model_of(Judge()))      # a late write
    assert run.commit(store, corpus_, plan) is None
    assert not store.matches("s1") and not store.ranked("s1")
    plan = run.plan(store, corpus_, prompt_search(store, search_id="s2"))
    store.put_search({**store.search("u1", "s2"), "version": 2})
    assert run.commit(store, corpus_, plan) is None and not store.matches("s2")


def test_deleting_a_users_searches_removes_their_matches_and_cache_only(store, nb):
    for search_id, user_id in (("s1", "u1"), ("s2", "u1"), ("s3", "u2")):
        run.run_one(store, day_corpus(nb), prompt_search(store, search_id=search_id, user_id=user_id),
                    model=model_of(Judge()))
    store.delete_user("u1")
    assert [s["id"] for s in store.all_searches()] == ["s3"]
    assert not store.matches("s1") and not store.ranked("s2") and store.matches("s3") and store.ranked("s3")


# ---------------- the daily job -------------------------------------------------------------------------------------
def users(store, *ids):
    for user_id in ids:
        store.table("users").upsert_entity({"PartitionKey": "user", "RowKey": user_id})


def run_daily(store, corpus_, messages, cap=5.0, day="2026-11-29", log=None):
    ledger = daily.DayLedger(store, day)
    lines = [] if log is None else log
    report = daily.run(store, lambda: corpus_, lambda: model_of(messages, ledger, cap), log=lines.append)
    return report, ledger


def test_the_daily_run_judges_only_what_is_new(store, nb):
    users(store, "u1")
    run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(Judge()))
    put(store, "filters", {"area": {"type": "all"}, "filters": {"max_dom": 7}}, search_id="s2")
    messages = Judge()
    report, ledger = run_daily(store, day_corpus(nb, "2026-11-29", add=[("A8", "Big kitchen.")]), messages)
    assert messages.judged == ["A8"] and report["judged"] == 1 and report["errors"] == 0
    assert report["searches"] == 2 and report["pending"] == 0 and report["new"] == 1   # s2's first run: nothing new
    assert ledger.this_run == pytest.approx(0.0002) and store.spent("2026-11-29") == pytest.approx(0.0002)


def test_the_days_cap_stops_the_run_and_a_second_run_gets_no_new_budget(store, nb, monkeypatch):
    monkeypatch.setattr(judge, "BATCH", 2)
    monkeypatch.setattr(run, "batches", lambda mls, size=2: [mls[i:i + 2] for i in range(0, len(mls), 2)])
    users(store, "u1", "u2")
    prompt_search(store, search_id="s1", user_id="u1")
    prompt_search(store, search_id="s2", user_id="u2")
    messages, lines = Judge(), []
    report, ledger = run_daily(store, day_corpus(nb), messages, cap=0.0003, log=lines)     # room for two calls
    assert len(messages.seen) == 2 and report["budget_stop"] and report["errors"] == 0
    assert report["judged"] == 4 and report["pending"] == 14
    assert store.search("u1", "s1")["pending"] == 7 and store.search("u2", "s2")["pending"] == 7   # one batch each
    assert any("cap" in line for line in lines)
    again = Judge()
    report, _ = run_daily(store, day_corpus(nb), again, cap=0.0003, log=lines)
    assert again.seen == [] and report["budget_stop"]
    next_day = Judge()
    run_daily(store, day_corpus(nb), next_day, cap=5.0, day="2026-11-30")
    assert len(next_day.judged) == 14


def test_a_cap_of_zero_never_calls_and_still_writes_the_filter_searches(store, nb):
    users(store, "u1")
    prompt_search(store)
    put(store, "filters", {"area": {"type": "all"}, "filters": {}}, search_id="s2")
    messages = Judge()
    report, _ = run_daily(store, day_corpus(nb), messages, cap=0)
    assert messages.seen == [] and len(store.matches("s2")) == 9 and not store.matches("s1")


def test_new_arrivals_go_before_the_backlog(store, nb):
    users(store, "u1")
    run.run_one(store, day_corpus(nb), prompt_search(store), model=model_of(Judge()), limit=1)
    messages = Judge()
    run_daily(store, day_corpus(nb, "2026-11-29", add=[("A8", "A plain home.")]), messages)
    assert messages.seen[0] == ["A8"] and len(messages.seen) == 2 and len(messages.seen[1]) == 8


def test_without_a_key_the_matches_are_still_written(store, nb):
    users(store, "u1")
    prompt_search(store)
    put(store, "filters", {"area": {"type": "all"}, "filters": {}}, search_id="s2")

    def no_key():
        raise RuntimeError("ANTHROPIC_API_KEY is not set")
    report = daily.run(store, lambda: day_corpus(nb), no_key, log=lambda line: None)
    assert report["errors"] == 1 and len(store.matches("s2")) == 9 and report["pending"] == 9


def test_orphans_are_removed_but_not_when_the_users_table_reads_empty(store, nb):
    prompt_search(store, search_id="s1", user_id="gone")
    put(store, "filters", {"area": {"type": "all"}, "filters": {}}, search_id="s2", user_id="admin")
    searches = store.all_searches()
    assert daily.purge_orphans(store, searches)[1] == 0 and len(store.all_searches()) == 2
    users(store, "someone")
    assert daily.purge_orphans(store, store.all_searches(), dry_run=True)[1] == 1 and len(store.all_searches()) == 2
    kept, removed = daily.purge_orphans(store, store.all_searches())
    assert removed == 1 and [s["id"] for s in kept] == ["s2"] == [s["id"] for s in store.all_searches()]


def test_no_searches_reads_no_listings(store):
    def load():
        raise AssertionError("loaded")
    assert daily.run(store, load, load, log=lambda line: None)["searches"] == 0


def test_a_dry_run_writes_nothing_and_calls_nothing(store, nb):
    users(store, "u1")
    prompt_search(store)

    def no_model():
        raise AssertionError("a model was made")
    report = daily.run(store, lambda: day_corpus(nb), no_model, dry_run=True, log=lambda line: None)
    assert report["to_judge"] == 9 and report["calls"] == 1
    assert not store.matches("s1") and not store.ranked("s1") and "run_as_of" not in store.search("u1", "s1")


def test_the_log_holds_counts_only(store, nb):
    users(store, "user-secret")
    put(store, "prompt", {"state": criteria.normalise({"soft": [{"text": "secretwish", "terms": []}]})},
        search_id="searchsecret", user_id="user-secret", prompt="secretprompt", name="secretname")

    class Broken:
        def create(self, **kwargs):
            raise RuntimeError("secretdetail")
    lines = []
    report = daily.run(store, lambda: day_corpus(nb), lambda: model_of(Broken()), log=lines.append)
    out = "\n".join(lines) + daily.summary(report, 0.25)
    assert report["errors"] == 1 and "RuntimeError" in out
    for secret in ("secret", "A1", "B1"):
        assert secret not in out


def test_the_cap_is_read_safely(monkeypatch):
    monkeypatch.delenv(daily.CAP_ENV, raising=False)
    assert daily.daily_cap() == 0.25
    monkeypatch.setenv(daily.CAP_ENV, "")             # an unset repository variable arrives as an empty string
    assert daily.daily_cap() == 0.25
    monkeypatch.setenv(daily.CAP_ENV, "0")
    assert daily.daily_cap() == 0
    for bad in ("lots", "-1", "inf", "nan"):
        monkeypatch.setenv(daily.CAP_ENV, bad)
        with pytest.raises(ValueError):
            daily.daily_cap()
