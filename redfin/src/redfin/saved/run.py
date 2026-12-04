"""One saved search on one snapshot: what must be judged, the verdicts, and the new set of matches.

    plan(...)    the candidates (hard filters), the cache, and which candidates need a verdict:
                   fresh     arrived (or changed its text) after the search's first run: judged first
                   backlog   there since the first run, not judged yet (the first run judges only the best FIRST_RUN)
    judge_batch  one model call; the verdicts go to the cache at once, so a paid verdict is never lost
    commit       the matches replaced, the search's counts updated

A verdict is cached per (search, MLS, text hash): a listing is paid for once, until its text changes. A filter search,
or a prompt search without wishes, has no model call: every candidate matches.

Dates are the snapshot's census day (`corpus.as_of`), never the clock. `first_seen` is kept while a listing stays a
match. A listing is "New" when first_seen is the latest run's day and not the first run's: nothing is new on the day a
search is saved, and a listing that was already there then is not new when the backlog reaches it later.
"""
from dataclasses import dataclass, field

from redfin.saved import judge as judges
from redfin.saved import match
from redfin.search import cards
from redfin.search.llm import ModelOutputError
from redfin.search.verify import quote_ok

FIRST_RUN = 80           # verdicts bought when a search is saved or changed (the best text matches); the rest daily


@dataclass
class Plan:
    search: dict
    state: dict              # the prompt state when there are wishes to judge, else None
    order: list              # candidate MLS numbers, in rank order
    positions: dict          # mls -> corpus position
    hashes: dict             # mls -> text hash today
    cache: dict              # mls -> verdict row
    previous: dict           # mls -> match row of the last run (same version)
    as_of: str
    first_as_of: str
    fresh: list = field(default_factory=list)
    backlog: list = field(default_factory=list)
    unsaved: set = field(default_factory=set)      # cache rows not written yet

    def pending(self):
        """How many candidates have no verdict on today's text."""
        if self.state is None:
            return 0
        return sum(1 for m in self.order if self.cache[m].get("text_hash") != self.hashes[m])


def _row(corpus, position):
    row = corpus.frame.iloc[position].to_dict()
    row["_position"] = position
    return row


def plan(store, corpus, search):
    kind, criteria, version = search["kind"], search["criteria"], search["version"]
    positions = match.candidates(corpus, kind, criteria)
    mls = [str(m) for m in corpus.frame["mls"].iloc[positions]]
    at = dict(zip(mls, positions))
    order = list(at)
    as_of = corpus.as_of
    first = search.get("first_as_of") or as_of
    previous = {m: r for m, r in store.matches(search["id"]).items() if r.get("v") == version}
    state = match.prompt_state(criteria) if match.wishes(kind, criteria) else None
    out = Plan(search=search, state=state, order=order, positions=at, hashes={}, cache={}, previous=previous,
               as_of=as_of, first_as_of=first)
    if state is None:
        return out
    cache = {m: r for m, r in store.ranked(search["id"]).items() if r.get("v") == version}
    columns = corpus.frame[["clean_description", "highlights"]]
    for m in order:
        out.hashes[m] = match.text_hash(columns.iloc[at[m]].to_dict())
        row = cache.get(m)
        if row is None:
            row = cache[m] = {"v": version, "since": as_of}
            out.unsaved.add(m)
        if row.get("text_hash") != out.hashes[m]:
            changed = row.get("text_hash") is not None
            (out.fresh if changed or row.get("since") != first else out.backlog).append(m)
    out.cache = cache
    return out


def judge_batch(store, corpus, plan_, batch, model):
    """Judges `batch` (MLS numbers of one plan) with one call and writes the verdicts."""
    rows = [_row(corpus, plan_.positions[m]) for m in batch]
    matched, _ = judges.judge(model, plan_.state, rows, [corpus.cards[plan_.positions[m]] for m in batch])
    for m in batch:
        row = plan_.cache[m]
        verdict = matched.get(m)
        if verdict is not None and row.get("match") is False:
            row["since"] = plan_.as_of            # it did not match before its text changed: new to the buyer
        row.update(text_hash=plan_.hashes[m], match=verdict is not None, quote=(verdict or {}).get("quote", ""),
                   reason=(verdict or {}).get("reason", ""))
    store.put_ranked(plan_.search["id"], {m: plan_.cache[m] for m in batch})
    plan_.unsaved -= set(batch)


def batches(mls, size=judges.BATCH):
    return [mls[i:i + size] for i in range(0, len(mls), size)]


def match_rows(corpus, plan_):
    """{mls: match row} of the listings that match now."""
    out = {}
    descriptions = corpus.frame["clean_description"] if plan_.state is not None else None
    # a "pool" search matches private and shared pools: the stored reason says which one each home has (D60)
    wants_pool = (plan_.search["kind"] == "prompt"
                  and match.prompt_state(plan_.search["criteria"]).get("pool") is True)
    for m in plan_.order:
        verdict = plan_.cache.get(m) if plan_.state is not None else None
        if plan_.state is not None and not verdict.get("match"):
            continue
        previous = plan_.previous.get(m)
        if previous:
            first_seen = previous["first_seen"]
        elif verdict and verdict.get("since") == plan_.first_as_of:
            first_seen = plan_.first_as_of
        else:
            first_seen = plan_.as_of
        quote = (verdict or {}).get("quote") or ""
        if quote and not quote_ok(quote, descriptions.iloc[plan_.positions[m]]):
            quote = ""                            # the text changed and the new verdict is not bought yet
        reason = (verdict or {}).get("reason") or ""
        if wants_pool and (kind := cards.pool_kind(corpus.frame.iloc[plan_.positions[m]].to_dict())):
            label = cards.POOL_LABELS[kind][0]
            reason = f"{label[0].upper()}{label[1:]}. {reason}".strip()
        out[m] = {"v": plan_.search["version"], "rank": len(out) + 1, "quote": quote,
                  "reason": reason, "first_seen": first_seen, "last_seen": plan_.as_of}
    return out


def is_new(row, search):
    return row.get("first_seen") == search.get("run_as_of") and row.get("first_seen") != search.get("first_as_of")


def commit(store, corpus, plan_):
    """Writes the run's result. Returns the updated search, or None when the search was deleted or changed while it
    ran (then nothing is written, and a deleted search's leftovers are removed)."""
    search_id, user_id = plan_.search["id"], plan_.search["user_id"]
    current = store.search(user_id, search_id)
    if current is None:
        store.purge_results(search_id)
        return None
    if current["version"] != plan_.search["version"]:
        return None
    if plan_.unsaved:                             # candidates seen but not judged yet: remember when they appeared
        store.put_ranked(search_id, {m: plan_.cache[m] for m in plan_.unsaved})
        plan_.unsaved.clear()
    rows = match_rows(corpus, plan_)
    store.replace_matches(search_id, rows)
    current.update(first_as_of=plan_.first_as_of, run_as_of=plan_.as_of, candidates=len(plan_.order),
                   matched=len(rows), pending=plan_.pending())
    current["new_count"] = sum(is_new(r, current) for r in rows.values())    # not "new": a C# keyword (table property)
    if store.search(user_id, search_id) is None:  # deleted while we wrote
        store.purge_results(search_id)
        return None
    store.put_search(current)
    return current


def run_one(store, corpus, search, model=None, limit=FIRST_RUN):
    """The run when a search is saved or changed: at most `limit` candidates judged, best text matches first, and the
    matches written. An unusable model answer skips its batch; anything else (budget, allowance, the API down) stops.
    What is not judged stays pending for the daily job. Returns (updated search or None, the last exception or None)."""
    current = plan(store, corpus, search)
    error = None
    if current.state is not None and model is not None:
        wanted = set(current.fresh) | set(current.backlog)
        todo = [m for m in current.order if m in wanted][:limit]
        for batch in batches(todo):
            try:
                judge_batch(store, corpus, current, batch, model)
            except ModelOutputError as exc:
                error = exc
            except Exception as exc:
                error = exc
                break
    return commit(store, corpus, current), error
