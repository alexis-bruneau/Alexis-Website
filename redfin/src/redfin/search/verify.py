"""Checks every model pick before anything reaches the visitor. Pure.

- position: an integer in 1..len(candidates), not already picked; otherwise the pick is dropped (`foreign_position`)
- the listing is in the hard-filter set (it always is, since candidates come from it; checked anyway)
- quote: whitespace-normalised exact substring of that listing's cleaned description and at most 25 words; otherwise
  the quote is dropped (`bad_quote` / `long_quote`) AND the reason is replaced by one built from columns, since it may
  rest on the bad quote
- reason: replaced by a column reason when it mentions a steering term (`steering_reason`) or is empty or long, or
  calls a pool private when the home's only pool is shared (D60)
- at most 5 picks
"""
import re

from redfin.search import cards
from redfin.search.clean import normalise
from redfin.search.criteria import STEERING_RE

MAX_PICKS = 5
MAX_QUOTE_WORDS = 25
MAX_REASON_WORDS = 40
_PRIVATE_POOL = re.compile(r"private[^.;]{0,30}\bpool|piscine[^.;]{0,20}priv", re.I)


def quote_ok(quote, description):
    q = normalise(quote).strip(" .\"'")
    return bool(q) and q.lower() in normalise(description).lower()


def verify(picks, candidates, allowed_positions, state, column_reason=cards.column_reason, max_picks=MAX_PICKS):
    """(verified picks, issue counts). `candidates`: corpus rows (dicts) in shortlist order; `allowed_positions`: the
    corpus positions that passed the hard filters. `max_picks`: the chat shows 5; a saved search keeps every match."""
    issues = {"foreign_position": 0, "duplicate": 0, "bad_quote": 0, "long_quote": 0, "steering_reason": 0,
              "filter_violation": 0, "replaced_reason": 0}
    allowed, seen, out = set(allowed_positions), set(), []
    for pick in picks:
        if len(out) >= max_picks:
            break
        pos = pick.get("position") if isinstance(pick, dict) else None
        if not isinstance(pos, int) or isinstance(pos, bool) or not 1 <= pos <= len(candidates):
            issues["foreign_position"] += 1
            continue
        if pos in seen:
            issues["duplicate"] += 1
            continue
        seen.add(pos)
        row = candidates[pos - 1]
        if row["_position"] not in allowed:
            issues["filter_violation"] += 1
            continue
        quote = str(pick.get("quote") or "").strip()
        reason = str(pick.get("reason") or "").strip()
        reason_ok = True
        if quote:
            if len(quote.split()) > MAX_QUOTE_WORDS:
                issues["long_quote"] += 1
                quote, reason_ok = "", False
            elif not quote_ok(quote, row.get("clean_description")):
                issues["bad_quote"] += 1
                quote, reason_ok = "", False
        if reason and STEERING_RE.search(reason):
            issues["steering_reason"] += 1
            reason_ok = False
        if cards.pool_kind(row) == "shared" and _PRIVATE_POOL.search(reason):
            reason_ok = False
        if not reason or len(reason.split()) > MAX_REASON_WORDS:
            reason_ok = False
        if not reason_ok:
            issues["replaced_reason"] += 1
            reason = column_reason(row, state)
        wishes = [w for w in pick.get("wishes_met") or [] if isinstance(w, int) and 1 <= w <= len(state.get("soft") or [])]
        out.append({"position": pos, "row": row, "quote": quote, "reason": reason,
                    "reason_source": "model" if reason_ok else "columns", "wishes_met": wishes})
    return out, issues
