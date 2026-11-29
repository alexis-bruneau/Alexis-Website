"""Relaxation when the hard filters match nothing: fixed order, done in code, every step stated in the answer.

Order (LISTING_AGENT.md §1, stage 2b): soft wishes (handled in engine.py: when no matched listing mentions them, they are
dropped and the answer says so), then area widened by about 2 km, price +5%, price +10%, bedrooms -1. Steps accumulate
(price +10% replaces +5%) and stop at the first that matches anything. Structured requirements (garage, basement, rail
distance, tax...) are never relaxed: dropping one silently would answer a different question.
"""
import copy

from redfin.search.retrieve import AREA_BUFFER_DEG, retrieve


def steps(state):
    """[(label, state, area_buffer_deg)] to try after the original, in order. Only steps that change something."""
    out, current, buffer = [], copy.deepcopy(state), 0.0
    if state.get("areas"):
        buffer = AREA_BUFFER_DEG
        out.append(("area widened by about 2 km", copy.deepcopy(current), buffer))
    if state.get("max_price"):
        for pct in (5, 10):
            current = copy.deepcopy(current)
            current["max_price"] = int(round(state["max_price"] * (1 + pct / 100)))
            out.append((f"price up to ${current['max_price']:,} (+{pct}%)", current, buffer))
    if state.get("beds_min") and state["beds_min"] > 1:
        current = copy.deepcopy(current)
        current["beds_min"] = state["beds_min"] - 1
        if current.get("beds_max") is not None and current["beds_max"] < current["beds_min"]:
            current["beds_max"] = current["beds_min"]
        out.append((f"{current['beds_min']}+ bedrooms instead of {state['beds_min']}+", current, buffer))
    return out


def relax(corpus, state):
    """(Retrieved, effective state, [labels of the steps applied]). Unchanged when the original state matches."""
    found = retrieve(corpus, state)
    if found.matched:
        return found, state, []
    applied = []
    for label, candidate, buffer in steps(state):
        applied.append(label)
        attempt = retrieve(corpus, candidate, area_buffer_deg=buffer)
        if attempt.matched:
            attempt.unresolved_areas = found.unresolved_areas
            return attempt, candidate, applied
    return found, state, applied
