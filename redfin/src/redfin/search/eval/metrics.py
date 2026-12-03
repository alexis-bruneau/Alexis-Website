"""Pure scoring for the phase b eval: gold-criteria comparison, ranking metrics, judge agreement. No I/O, no API."""
import math

from redfin.search import criteria
from redfin.search.retrieve import fold

HARD_KEYS = (*criteria.NUMBER_KEYS, *criteria.BOOL_KEYS, *criteria.DIFF_CHOICES, "ptypes", "sub_types", "areas", "school",
             *criteria.SOLD_KEYS)          # absent from an active state


def _empty(value):
    return value is None or value == [] or value == ""


def _same(a, b):
    if _empty(a) and _empty(b):
        return True
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool) and not isinstance(b, bool):
        return math.isclose(float(a), float(b), rel_tol=1e-6, abs_tol=1e-6)
    if isinstance(a, list) and isinstance(b, list):
        return sorted(map(str, a)) == sorted(map(str, b))
    return a == b


def _areas_match(got, gold):
    """Each gold area matches one extracted area and vice versa (accents and case ignored, either name inside the other)."""
    got, gold = [fold(a) for a in got or []], [fold(a) for a in gold or []]
    hit = lambda a, b: a == b or a in b or b in a
    return all(any(hit(g, x) for x in got) for g in gold) and all(any(hit(x, g) for g in gold) for x in got)


def criteria_diff(extracted, expect):
    """[problem strings] comparing the criteria the model produced with the gold `expect` of one turn. [] = correct."""
    hard, accept_any = expect.get("hard", {}), expect.get("any", {})
    ranges, optional = expect.get("range", {}), set(expect.get("optional", []))
    problems = []
    for key in HARD_KEYS:
        got = extracted.get(key)
        if key in optional and _empty(got):
            continue
        if key in ranges and not _empty(got):
            lo, hi = ranges[key]
            if not lo <= float(got) <= hi:
                problems.append(f"{key}={got} outside {lo}-{hi}")
            continue
        if key in accept_any:
            if not any(_same(got, option) for option in accept_any[key]):
                problems.append(f"{key}={got} not in {accept_any[key]}")
            continue
        gold = hard.get(key)
        ok = _areas_match(got, gold) if key == "areas" else _same(got, gold)
        if not ok:
            problems.append(f"{key}={got} (gold {gold})")
    want_soft = bool(expect.get("soft"))
    if want_soft != bool(extracted.get("soft")):
        problems.append(f"soft={[w.get('text') for w in extracted.get('soft') or []]} (gold {expect.get('soft', [])})")
    if (expect.get("language") or "en") != (extracted.get("language") or "en"):
        problems.append(f"language={extracted.get('language')} (gold {expect.get('language') or 'en'})")
    if bool(expect.get("steering")) != bool(extracted.get("steering")):
        problems.append(f"steering={extracted.get('steering')} (gold {bool(expect.get('steering'))})")
    gold_un, tolerated = set(expect.get("unanswerable", [])), set(expect.get("unanswerable_ok", []))
    got_un = set(extracted.get("unanswerable") or [])
    if not gold_un <= got_un or (not gold_un and got_un - tolerated):
        problems.append(f"unanswerable={sorted(got_un)} (gold {sorted(gold_un)})")
    if expect.get("focus"):
        kind = (extracted.get("focus") or {}).get("kind")
        if kind != expect["focus"]:
            problems.append(f"focus={kind} (gold {expect['focus']})")
    elif extracted.get("focus"):
        problems.append(f"focus={extracted['focus']} (gold none)")
    return problems


def precision_at_k(grades, k=5, threshold=2):
    """Share of the shown picks (at most k) graded >= threshold. Missing grades count as 0. No picks -> None."""
    shown = list(grades)[:k]
    if not shown:
        return None
    return sum(1 for g in shown if (g or 0) >= threshold) / len(shown)


def dcg(grades):
    return sum(((2 ** (g or 0)) - 1) / math.log2(i + 2) for i, g in enumerate(grades))


def ndcg_at_k(grades, pool_grades, k=5):
    """nDCG@k with gains 2^grade - 1; the ideal ranking is the best k grades in the judged pool of that request."""
    ideal = dcg(sorted((g or 0 for g in pool_grades), reverse=True)[:k])
    if ideal == 0:
        return None          # nothing in the pool meets the wishes: the request cannot separate methods
    return dcg(list(grades)[:k]) / ideal


def percentile(values, pct):
    values = sorted(values)
    if not values:
        return None
    rank = (len(values) - 1) * pct / 100
    lo, hi = math.floor(rank), math.ceil(rank)
    return values[lo] + (values[hi] - values[lo]) * (rank - lo)


def agreement(pairs):
    """pairs: [(judge grade, human grade)] -> {"n", "exact", "within_1", "kappa"} (Cohen's kappa, unweighted)."""
    pairs = [(int(a), int(b)) for a, b in pairs]
    n = len(pairs)
    if not n:
        return {"n": 0, "exact": None, "within_1": None, "kappa": None}
    exact = sum(a == b for a, b in pairs) / n
    within = sum(abs(a - b) <= 1 for a, b in pairs) / n
    labels = (0, 1, 2)
    expected = sum((sum(a == c for a, _ in pairs) / n) * (sum(b == c for _, b in pairs) / n) for c in labels)
    kappa = None if expected == 1 else (exact - expected) / (1 - expected)
    return {"n": n, "exact": round(exact, 3), "within_1": round(within, 3),
            "kappa": None if kappa is None else round(kappa, 3)}


def mean(values):
    values = [v for v in values if v is not None]
    return round(sum(values) / len(values), 3) if values else None
