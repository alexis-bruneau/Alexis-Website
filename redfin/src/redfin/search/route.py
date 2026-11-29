"""Which route a turn takes. Plain code, never a model (it reads the state the criteria call produced).

    ui_action      a button ("Cheaper", a chip's x, a clarify option, undo, the filter panel): no criteria call
    command        "undo" / "start over" typed in words: the client applies it (it holds the state history)
    one_home       a question about one home ("tell me about the cheapest one", a clicked pin): facts from its row
    market_stats   a question about SOLD homes (average/median price, count, days on market, sold vs asking): numbers
                   computed in code from the sold data (stats.py), no listing search, no rerank
    clarify        nothing to search on: one question back, no search
    fair_housing   only steering wishes (safety, "family-friendly", school quality...): fixed reply, no search
    unanswerable   only things the data cannot answer (sq ft, year built, commute, price forecasts): fixed reply
    no_match       the filters (after relaxation) match nothing
    filters_only   no soft wish (or ranking switched off): filtered listings, newest first, reasons from columns
    few_matches    soft wishes but 5 or fewer listings match: show them, no rerank, say the wishes were not checked
    rerank         soft wishes and more than 5 matches: BM25 shortlist + rerank (off in the web chat for now)

A request that mixes steering or unanswerable parts with real criteria searches on the real criteria and attaches the
fixed note for the rest. Identical requests on the same snapshot are answered from the result cache (engine.py), which
is recorded as `cached`, not as a route.
"""
from redfin.search.criteria import has_anchor

MAX_RESULTS = 5

PRE_SEARCH = ("command", "one_home", "market_stats", "clarify", "fair_housing", "unanswerable")
ROUTES = ("ui_action", *PRE_SEARCH, "no_match", "filters_only", "few_matches", "rerank")


def pre_search_route(state):
    """The route when the turn should not search listings, else None."""
    if state.get("command"):
        return "command"
    if state.get("focus"):
        return "one_home"
    if state.get("market"):
        return "market_stats"
    if has_anchor(state):
        return None
    if state.get("steering"):
        return "fair_housing"
    if state.get("unanswerable"):
        return "unanswerable"
    return "clarify"


def search_route(state, matched):
    """Route once the filters have run: matched = listings left after relaxation."""
    if matched == 0:
        return "no_match"
    if not state.get("soft"):
        return "filters_only"
    if matched <= MAX_RESULTS:
        return "few_matches"
    return "rerank"


def fixed_notes(state):
    """The fixed notes (text.render keys) a turn carries for its steering and unanswerable parts."""
    notes = [{"key": "fair_housing"}] if state.get("steering") else []
    return notes + [{"key": "unanswerable", "topic": u} for u in state.get("unanswerable") or []]
