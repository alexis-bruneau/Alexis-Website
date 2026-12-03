"""HOW MUCH a price differs, in percent (D50), on both maps: the state fields and the matching rule. Pure.

The model only extracts these four fields; all arithmetic and filtering is in code.
    diff_min_pct, diff_max_pct   the size, always positive; either or both (in criteria.NUMBER_KEYS)
    diff_direction               "down" (below the earlier price), "up", or None for either way
    diff_basis                   which earlier price, one of sale_filters.DIFF_BASES:
                                     sold    "last" = the asking price when it sold, "original" = the first asking price
                                     active  "original" = the first asking price, "last" = the most recent price change
Without a size, direction and basis are always empty. A leaf module: criteria, retrieve, stats and cards all use it.
"""
from redfin.analytics.sale_filters import DIFF_BASES

DIFF_NUMBERS = ("diff_min_pct", "diff_max_pct")
DIFF_CHOICES = {"diff_direction": ("down", "up"), "diff_basis": DIFF_BASES}
DIFF_KEYS = (*DIFF_NUMBERS, *DIFF_CHOICES)
PCT_DECIMALS = 6           # "at least 7%" must include exactly 7%, which floating point gives as 7.000000000000001


def has_diff(state):
    """True when the state asks how much a price differs (a size in percent)."""
    return any((state or {}).get(k) is not None for k in DIFF_NUMBERS)


def pct_matches(percent, state):
    """True where a signed percentage (a pandas Series, negative = below) meets the state's size and direction, both
    bounds included. A direction is strict: "down" never matches 0. NaN never matches."""
    size = percent.abs().round(PCT_DECIMALS)
    mask = percent.notna()
    if state.get("diff_direction") == "down":
        mask &= percent < 0
    elif state.get("diff_direction") == "up":
        mask &= percent > 0
    if state.get("diff_min_pct") is not None:
        mask &= size >= state["diff_min_pct"]
    if state.get("diff_max_pct") is not None:
        mask &= size <= state["diff_max_pct"]
    return mask
