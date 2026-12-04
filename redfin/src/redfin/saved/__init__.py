"""Saved searches (docs/ACCOUNTS_PLAN.md phase 4, D54): at most two per user, over the homes for sale.

Used by two callers with the same code: the web app (app/searches.py, once when a search is saved or changed) and the
daily job after the scrape (`python -m redfin.saved.daily`, .github/workflows/saved_searches.yml).

    match   what a search is (its criteria), which listings pass its hard filters, and the words describing it
    judge   the one model call: which of a batch of listings meet the wishes (Haiku), checked in code
    store   the Azure tables
    run     one search on one snapshot: what to judge, the verdicts, the new set of matches
    daily   every search, under the day's spend cap
"""
