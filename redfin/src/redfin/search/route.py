"""Which route a turn takes. Plain code, never a model (it reads the state the criteria call produced).

    ui_action      a button ("Cheaper", removing a filter chip): no criteria call (engine.run_action)
    market_stats   a question about SOLD homes (average/median price, count, days on market, sold vs asking): numbers
                   computed in code from the sold data (stats.py), no listing search, no rerank
    clarify        nothing to search on: one question back, no search
    fair_housing   only steering wishes (safety, "family-friendly", school quality...): fixed reply, no search
    unanswerable   only things the data cannot answer (sq ft, year built, commute, price forecasts): fixed reply
    no_match       the filters (after relaxation) match nothing
    filters_only   no soft wish: filtered listings, newest first, reasons from columns, no rerank
    few_matches    soft wishes but 5 or fewer listings match: show them, no rerank, say the wishes were not checked
    rerank         soft wishes and more than 5 matches: BM25 shortlist + rerank

A request that mixes steering or unanswerable parts with real criteria searches on the real criteria and attaches the
fixed note for the rest. Identical requests on the same snapshot are answered from the result cache (engine.py), which
is recorded as `cached`, not as a route.
"""
from redfin.search.criteria import has_anchor

MAX_RESULTS = 5

PRE_SEARCH = ("market_stats", "clarify", "fair_housing", "unanswerable")
ROUTES = ("ui_action", *PRE_SEARCH, "no_match", "filters_only", "few_matches", "rerank")

FAIR_HOUSING_REPLY = ("I can't rank homes or areas by safety, crime, who lives there, \"family-friendly\" or school "
                      "quality. I can search on things a listing states: bedrooms, yard, garage, basement, price, or "
                      "distance to a park, a school, a rail station or a grocery store.")
UNANSWERABLE_REPLIES = {
    "square_footage": "Square footage is missing from almost every listing, so I can't filter on it; bedrooms, "
                      "bathrooms, storeys and lot size are available.",
    "year_built": "The year a home was built isn't in the listing data, so I can't filter on it.",
    "commute_time": "I can't estimate commute times; I can filter on distance to the nearest rail station and on "
                    "walk and transit scores.",
    "market_forecast": "I can't predict prices or say when to buy; I can give sold-price figures, like the average "
                       "sale price this year.",
    "other": "That isn't something the listing data covers.",
}


def pre_search_route(state):
    """'market_stats' / 'clarify' / 'fair_housing' / 'unanswerable' when the turn should not search listings, else None."""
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
    """The fixed sentences a turn carries for its steering and unanswerable parts (also used when it searches)."""
    notes = []
    if state.get("steering"):
        notes.append(FAIR_HOUSING_REPLY)
    notes += [UNANSWERABLE_REPLIES[u] for u in state.get("unanswerable") or []]
    return notes
