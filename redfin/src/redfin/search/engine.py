"""One chat turn, end to end: criteria -> route -> filters (+ relax) -> shortlist -> rerank -> verify -> answer.

`run_turn` is a typed message (one criteria call, maybe one rerank call); `run_action` is a button (no criteria call).
Both return a JSON-friendly dict; the answer text (`summary`, `notes`) is written in code from counts and columns, so
it never states a fact the data does not hold. Results are cached per (state, snapshot, rerank model).
"""
import copy
import json
import time
from collections import OrderedDict

from redfin.search import cards, criteria, llm as llm_mod, route as routes, stats
from redfin.search.relax import relax
from redfin.search.rerank import SHORTLIST_SIZE, rerank
from redfin.search.retrieve import retrieve
from redfin.search.verify import MAX_PICKS, verify

UNKNOWN_LABELS = {"garage": "don't state a garage", "basement_finished": "don't say whether the basement is finished",
                  "pool": "don't mention a pool", "fireplace": "don't mention a fireplace",
                  "max_tax": "don't state the property tax", "max_fee": "don't state the condo fee",
                  "min_parking": "don't state the parking", "min_stories": "don't state the storeys",
                  "max_stories": "don't state the storeys", "max_rail_km": "have no rail-station distance",
                  "min_walk_score": "have no walk score", "min_transit_score": "have no transit score",
                  "school": "have no school list"}


class ResultCache:
    def __init__(self, size=256):
        self.size, self._data = size, OrderedDict()

    @staticmethod
    def key(state, as_of, model):
        return json.dumps({"s": state, "a": as_of, "m": model}, sort_keys=True)

    def get(self, key):
        if key in self._data:
            self._data.move_to_end(key)
            return copy.deepcopy(self._data[key])
        return None

    def put(self, key, value):
        self._data[key] = copy.deepcopy(value)
        self._data.move_to_end(key)
        while len(self._data) > self.size:
            self._data.popitem(last=False)

    def clear(self):
        self._data.clear()


def _result_item(rank, row, reason, quote="", reason_source="columns", wishes=None):
    return {"rank": rank, **cards.facts(row), "quote": quote, "reason": reason, "reason_source": reason_source,
            "wishes_met": wishes or []}


def _rows(corpus, positions):
    frame = corpus.frame
    out = []
    for pos in positions:
        row = frame.iloc[pos].to_dict()
        row["_position"] = pos
        out.append(row)
    return out


def _unknown_notes(unknown):
    return [f"{n} listing{'s' if n != 1 else ''} {UNKNOWN_LABELS.get(k, 'lack that field')} and were left out."
            for k, n in unknown.items() if n]


def _summary(route, corpus, matched, shown, relaxed):
    searched = f"Searched {corpus.size:,} active listings (as of {corpus.as_of})."
    if route == "no_match":
        return f"{searched} None match{' even after widening the search' if relaxed else ''}."
    widened = " after widening the search" if relaxed else ""
    return f"{searched} {matched:,} match{'es' if matched != 1 else ''}{widened}; showing {shown}."


def search(corpus, state, model_client=None, cache=None, rerank_model=llm_mod.HAIKU):
    """The search half of a turn (everything after the criteria call). Uses the API only on the rerank route."""
    started = time.perf_counter()
    key = ResultCache.key(state, corpus.as_of, rerank_model) if cache is not None else None
    if key and (hit := cache.get(key)) is not None:
        hit.update(cached=True, usage=[], cost_usd=0.0, seconds=round(time.perf_counter() - started, 3))
        return hit

    notes, records, issues = routes.fixed_notes(state), [], {}
    first = retrieve(corpus, state)
    if state.get("areas") and len(first.unresolved_areas) == len(state["areas"]):
        names = ", ".join(first.unresolved_areas)
        return {"route": "clarify", "cached": False, "state": state, "effective_state": state, "results": [],
                "question": f"I couldn't find {names} in Ottawa. Which neighbourhood do you mean?",
                "summary": "", "notes": notes, "relaxed": [], "issues": {}, "as_of": corpus.as_of,
                "counts": {"searched": corpus.size, "matched": 0}, "usage": [], "cost_usd": 0.0,
                "seconds": round(time.perf_counter() - started, 3)}
    if first.unresolved_areas:
        notes.append(f"I couldn't find {', '.join(first.unresolved_areas)}; searched the other areas.")

    found, effective, relaxed = relax(corpus, state)
    notes += _unknown_notes(found.unknown_dropped)
    route = routes.search_route(effective, found.matched)
    rows = _rows(corpus, found.positions)
    results, shortlist_size = [], 0

    if route == "rerank":
        query = [w["text"] for w in effective["soft"]] + [t for w in effective["soft"] for t in w["terms"]]
        scores = corpus.bm25.scores(query, found.positions)
        if max(scores.values(), default=0.0) <= 0.0:
            wishes = ", ".join(w["text"] for w in effective["soft"])
            notes.append(f"None of the {found.matched:,} matching listings mention {wishes}; showing the newest instead.")
            relaxed.append("soft wishes dropped")
            route = "filters_only"
        else:
            order = sorted(range(len(rows)), key=lambda i: (-scores[rows[i]["_position"]], i))[:SHORTLIST_SIZE]
            shortlist = [rows[i] for i in order]
            shortlist_size = len(shortlist)
            if model_client is None:
                raise RuntimeError("the rerank route needs a model client")
            picks, record = rerank(model_client, effective, [corpus.cards[r["_position"]] for r in shortlist],
                                   model=rerank_model)
            records.append(record)
            verified, issues = verify(picks, shortlist, found.positions, effective)
            results = [_result_item(i, p["row"], p["reason"], p["quote"], p["reason_source"], p["wishes_met"])
                       for i, p in enumerate(verified, start=1)]
            if not results:
                notes.append("No listing clearly matched your wishes; these are the ones whose descriptions use those "
                             "words most.")
                results = [_result_item(i, r, cards.column_reason(r, effective))
                           for i, r in enumerate(shortlist[:MAX_PICKS], start=1)]

    if route == "filters_only":
        results = [_result_item(i, r, cards.column_reason(r, effective)) for i, r in enumerate(rows[:MAX_PICKS], 1)]
    elif route == "few_matches":
        wishes = ", ".join(w["text"] for w in effective["soft"])
        notes.append(f"Only {found.matched} listing{'s' if found.matched != 1 else ''} match the filters, so I show "
                     f"{'them' if found.matched != 1 else 'it'} without checking: {wishes}.")
        results = [_result_item(i, r, cards.column_reason(r, effective)) for i, r in enumerate(rows, 1)]
    if relaxed and route != "no_match":
        notes.insert(0, "Nothing matched exactly, so I widened the search: " + "; ".join(relaxed) + ".")

    out = {"route": route, "cached": False, "state": state, "effective_state": effective, "results": results,
           "question": None, "summary": _summary(route, corpus, found.matched, len(results), relaxed), "notes": notes,
           "relaxed": relaxed, "issues": issues, "as_of": corpus.as_of,
           "counts": {"searched": corpus.size, "with_text": corpus.stats.get("with_text"), "matched": found.matched,
                      "shortlist": shortlist_size, "unknown_dropped": found.unknown_dropped},
           "usage": records, "cost_usd": round(sum(r["usd"] for r in records), 6),
           "seconds": round(time.perf_counter() - started, 3)}
    if key:
        cache.put(key, {**out, "usage": [], "cost_usd": 0.0})
    return out


def run_turn(corpus, model_client, message, state=None, history=None, cache=None, rerank_model=llm_mod.HAIKU):
    """A typed message: one criteria call, then the route the new state calls for."""
    started = time.perf_counter()
    new_state, record = criteria.extract(model_client, message, state, history)
    pre = routes.pre_search_route(new_state)
    if pre == "market_stats":
        answer = stats.compute(corpus, new_state)
        notes = answer["notes"] + routes.fixed_notes(new_state)
        kept = dict(new_state, market=None)   # a statistics question does not carry into the next turn; its filters do
        out = {"route": "market_stats" if not answer["question"] else "clarify", "cached": False, "state": kept,
               "effective_state": new_state, "results": [], "stats": answer["stats"], "question": answer["question"],
               "summary": answer["summary"], "notes": notes, "relaxed": [], "issues": {}, "as_of": corpus.as_of,
               "counts": {"searched": 0 if corpus.sold is None else len(corpus.sold), "matched": 0}, "usage": [],
               "cost_usd": 0.0}
    elif pre:
        question = (new_state.get("clarify") or "What are you looking for: a price range, an area, a type of home or "
                    "a number of bedrooms?") if pre == "clarify" else None
        out = {"route": pre, "cached": False, "state": new_state, "effective_state": new_state, "results": [],
               "question": question, "summary": "", "notes": routes.fixed_notes(new_state), "relaxed": [],
               "issues": {}, "as_of": corpus.as_of, "counts": {"searched": corpus.size, "matched": 0}, "usage": [],
               "cost_usd": 0.0}
    else:
        out = search(corpus, new_state, model_client, cache, rerank_model)
    record["route"] = out["route"]
    out["usage"] = [record, *out["usage"]]
    out["cost_usd"] = round(sum(r["usd"] for r in out["usage"]), 6)
    out["seconds"] = round(time.perf_counter() - started, 3)
    _log(model_client, out)
    return out


def _log(model_client, out):
    log = getattr(model_client, "log_turn", None)
    if callable(log):
        log(out)


def run_action(corpus, state, action, reference_price=None, model_client=None, cache=None,
               rerank_model=llm_mod.HAIKU):
    """A button: the state changes in code (no criteria call). Searches again; reranks only if the route needs it."""
    new_state = criteria.apply_action(state, action, reference_price)
    out = search(corpus, new_state, model_client, cache, rerank_model)
    out["action"] = action
    out["route_after_action"] = out["route"]
    out["route"] = "ui_action" if not out["usage"] else out["route"]
    _log(model_client, out)
    return out
