"""Relaxation when the hard filters match nothing: done in code, and stated in the answer.

Only two things are ever loosened: soft wishes (handled in engine.py: when no matched listing mentions them, they are
dropped and the answer says so) and the area, widened by about 2 km. Everything the buyer put a number or a requirement
on is kept: bedrooms, price, a percentage ("10% under asking", D50), garage, basement, rail distance, tax... Loosening
one of those would answer a different question (D55: a bedroom minimum and a price limit used to be loosened here).
When nothing meets them the answer says nothing matches, and its buttons offer to remove one filter.

Step labels are text.render notes ({"key": "relax_area"}), so they read in the answer's language.
"""
import copy

from redfin.search.retrieve import AREA_BUFFER_DEG, retrieve


def steps(state):
    """[(label note, state, area_buffer_deg)] to try after the original, in order. Only steps that change something."""
    if not state.get("areas"):
        return []
    return [({"key": "relax_area"}, copy.deepcopy(state), AREA_BUFFER_DEG)]


def relax(corpus, state):
    """(Retrieved, effective state, [label notes of the steps applied]). Unchanged when the original state matches."""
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
