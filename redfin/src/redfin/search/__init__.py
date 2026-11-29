"""Listing search: a plain-language request -> up to 5 active listings with verified evidence (P12, LISTING_AGENT.md).

One turn, in order (engine.run_turn):

    criteria   Haiku turns the message (+ previous state, last 4 turns) into a SearchState dict   (1 API call)
    route      plain code picks the route from that state; never a model
    retrieve   hard filters: the map's own filters (analytics.active_filters) + the D32 fields
    relax      nothing matched? widen in a fixed order, and say what was widened
    text_index BM25 shortlist (~40) over cleaned descriptions, query = soft wishes + their synonyms
    rerank     Haiku picks up to 5 by position 1..N, with a quote and a reason            (1 API call)
    verify     code: positions in range, quotes are exact substrings of that listing's description, no steering reasons

Pure except llm.py (the only module that talks to the Anthropic API) and data.py (reads silver from Azure or a local copy).
No clock in the search path: dates come from the snapshot (`as_of`, `page_day`).
"""
