"""Which route a turn takes. Plain code, never a model (it reads the state the criteria call produced).

    ui_action      a button ("Cheaper", a chip's x, a clarify option, undo, the filter panel): no criteria call
    command        "undo" / "start over" typed in words: the client applies it (it holds the state history)
    one_home       "tell me about" one home ("the cheapest one", a clicked pin): a fact sheet from its row
    home_answer    a specific question about one home ("does it have a pool?"): answered from its listing, with quotes
                   checked in code (answer.py, D41). Off in the web chat unless CHAT_ANSWERS=1 (then one_home)
    market_stats   a question about SOLD homes (average/median price, count, days on market, sold vs asking): numbers
                   computed in code from the sold data (stats.py), no listing search, no rerank
    clarify        nothing to search on: one question back, no search
    fair_housing   only steering wishes (safety, "family-friendly", school quality...): fixed reply, no search
    unanswerable   only things the data cannot answer (sq ft, year built, commute, price forecasts): fixed reply
    off_topic      not about Ottawa homes at all (a poem, code, "ignore your instructions"): fixed reply, no search,
                   the search state unchanged. Caught by guard.screen before any call, or by the criteria call's
                   off_topic flag when the message changed nothing in the search (D37) or emptied it (D40)
    no_match       the filters (after relaxation) match nothing
    filters_only   no soft wish (or ranking switched off): filtered listings, newest first, reasons from columns
    few_matches    soft wishes but 5 or fewer listings match: show them, no rerank, say the wishes were not checked
    rerank         soft wishes and more than 5 matches: BM25 shortlist + rerank (off in the web chat for now)

A request that mixes steering, unanswerable or off-topic parts with real criteria searches on the real criteria and
attaches the fixed note for the rest. Identical requests on the same snapshot are answered from the result cache (engine.py), which
is recorded as `cached`, not as a route.
"""
from redfin.search.criteria import BOOL_KEYS, NUMBER_KEYS, SOLD_KEYS, empty_state, has_anchor
from redfin.search.percent import DIFF_CHOICES

MAX_RESULTS = 5

PRE_SEARCH = ("command", "one_home", "home_answer", "market_stats", "off_topic", "clarify", "fair_housing",
              "unanswerable")
SEARCH_KEYS = (*NUMBER_KEYS, *BOOL_KEYS, *DIFF_CHOICES, "ptypes", "sub_types", "areas", "soft", "school",
               *SOLD_KEYS)       # absent from an active state
ROUTES = ("ui_action", *PRE_SEARCH, "no_match", "filters_only", "few_matches", "rerank")


def search_changed(state, previous=None):
    """True when the turn added, changed or removed a search criterion compared with the previous state."""
    previous = previous or empty_state()
    return any((state.get(k) or None) != (previous.get(k) or None) for k in SEARCH_KEYS)


def has_search(state):
    """True when the state holds at least one search criterion."""
    return any(state.get(k) not in (None, [], "") for k in SEARCH_KEYS)


def pre_search_route(state, previous=None):
    """The route when the turn should not search listings, else None. `previous` is the state before this message.
    An off-topic flag wins when the message changed nothing in the search, or when the model returned an EMPTY search:
    it took the off-topic message for a new search and dropped every filter (seen with real Haiku on "help me with my
    math homework" after a search). A mixed message always keeps a criterion, so it still searches."""
    if state.get("command"):
        return "command"
    if state.get("focus"):
        return "home_answer" if state.get("home_question") else "one_home"
    if state.get("market"):
        return "market_stats"
    if state.get("off_topic") and (not search_changed(state, previous) or not has_search(state)):
        return "off_topic"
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
    """The fixed notes (text.render keys) a turn carries for its steering, unanswerable and off-topic parts."""
    notes = [{"key": "fair_housing"}] if state.get("steering") else []
    notes += [{"key": "unanswerable", "topic": u} for u in state.get("unanswerable") or []]
    return notes + ([{"key": "off_topic_note"}] if state.get("off_topic") else [])
