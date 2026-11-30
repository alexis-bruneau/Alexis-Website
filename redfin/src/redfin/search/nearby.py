""""Sold nearby" in the listing chat (experiment, D38): which home the chat is about, the offer line, the blocks, and
the typed question. Pure: no Flask, no clock. The sales come from similar.pick_similar; every sentence and number here is
written in code, in English or French, and none of it judges a price.

The web app uses it only with SOLD_NEARBY_ENABLED (app/sold_nearby.py):
    offer_for(corpus, focus(context), state, lang)    the click route: the offer line and the block a tap opens
    turn(...) / action(...)                           the chat's answers, called by engine.run_turn / run_action

Focus is {"kind": "one_home" | "results" | "compare" | "several" | "which" | "none", "mls": [...]}. The page reports
facts (what was picked, what the last answer was about); the rules that read them are `focus` below.

The comparison row (`compare_block`) is computed here but has no screen yet: the chat cannot compare homes.
"""
import hashlib
import json
import re
from datetime import date
from statistics import median
from urllib.parse import urlencode

import pandas as pd

from redfin.search import criteria, llm, similar, stats, text
from redfin.search.criteria import carried, has_anchor

MIN_OFFER = 2
OTTAWA = (45.4215, -75.6972)
ALL_OTTAWA_KM = 60
APPLIED_KEYS = ("price", "beds", "baths_min", "ptypes", "areas")     # the filters sold rows can answer
MAX_PICK = 3

NOUNS = {"Condo": (("condo", "condos"), ("copropriété", "copropriétés")),
         "Townhome": (("townhome", "townhomes"), ("maison en rangée", "maisons en rangée")),
         "Single-family": (("single-family home", "single-family homes"), ("maison unifamiliale", "maisons unifamiliales")),
         "Multi-family": (("multi-family home", "multi-family homes"), ("immeuble à logements", "immeubles à logements"))}
FR_SHORT_MONTHS = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juill.", "août", "sept.", "oct.", "nov.", "déc."]


def _say(lang, en, fr):
    return fr if lang == "fr" else en


# ---------------- focus ----------------------------------------------------------------------------------------------

def _mls_list(value, limit=MAX_PICK):
    return [str(m)[:20] for m in value if m][:limit] if isinstance(value, list) else []


def clean_focus(raw):
    """What the page sent about the focus, bounded: {"picked": str | [str] | None, "answer": {"kind", "mls"}}."""
    raw = raw if isinstance(raw, dict) else {}
    picked = raw.get("picked")
    picked = _mls_list(picked) if isinstance(picked, list) else str(picked)[:20] if picked else None
    answer = raw.get("answer") if isinstance(raw.get("answer"), dict) else {}
    kind = answer.get("kind") if answer.get("kind") in ("one_home", "results", "compare", "which") else "none"
    return {"picked": picked or None, "answer": {"kind": kind, "mls": _mls_list(answer.get("mls"))}}


def focus(context):
    """Which home(s) the chat is about. A home picked on the map or in a list wins over the last answer."""
    context = clean_focus(context)
    picked, answer = context["picked"], context["answer"]
    mls = answer["mls"]

    def is_(kind, homes):
        return {"kind": kind, "mls": homes}

    if isinstance(picked, str):
        return is_("one_home", [picked])
    if picked:                                          # a pin that holds several homes
        return is_("one_home" if len(picked) == 1 else "several", picked)
    if answer["kind"] == "compare" and len(mls) >= 2:
        return is_("compare", mls)
    if answer["kind"] == "one_home" and mls:
        return is_("one_home", mls[:1])
    if answer["kind"] == "results" and mls:
        return is_("one_home" if len(mls) == 1 else "results", mls)
    if answer["kind"] == "which":
        return is_("which", mls)
    return is_("none", [])


def answer_focus(out):
    """What an engine answer was about, for the page to send back."""
    if out.get("sold_focus"):
        return out["sold_focus"]
    route = out.get("route_after_action") or out.get("route")
    results = _mls_list([r.get("mls") for r in out.get("results") or []])
    if route == "one_home" and results:
        return {"kind": "one_home", "mls": results[:1]}
    matched = out.get("matched_mls")
    if matched:
        mls = results or _mls_list(matched)
        return {"kind": "one_home" if len(matched) == 1 else "results", "mls": mls}
    return {"kind": "none", "mls": []}


# ---------------- formatting -----------------------------------------------------------------------------------------

def _short_day(iso, end, lang):
    day = date.fromisoformat(iso)
    year = "" if end is None or day.year == end.year else (f" {day.year}" if lang == "fr" else f", {day.year}")
    if lang == "fr":
        return f"{day.day} {FR_SHORT_MONTHS[day.month - 1]}{year}"
    return f"{text.EN_MONTHS[day.month - 1][:3]} {day.day}{year}"


def _distance(metres, lang):
    if metres < 1000:
        return f"{max(10, int(round(metres / 10) * 10))} m"
    km = f"{metres / 1000:.1f}"
    return f"{km.replace('.', ',') if lang == 'fr' else km} km"


def _pct(value, lang):
    out = f"{value:.1f}"
    return f"{out.replace('.', ',')} %" if lang == "fr" else f"{out}%"


def _period(months, widened, lang):
    if widened:
        return _say(lang, f"widened to {months} months", f"élargi à {months} mois")
    return _say(lang, f"last {months} months", f"{months} derniers mois")


def _count(n, lang, one=("sale", "sales"), un=("vente", "ventes")):
    word = text.plural(n, *(un if lang == "fr" else one))
    return f"{n:,} {word}".replace(",", " " if lang == "fr" else ",")


def _noun(group, n, lang):
    en, fr = NOUNS.get(group, (("home", "homes"), ("propriété", "propriétés")))
    return text.plural(n, *(fr if lang == "fr" else en))


def _labels(lang):
    return {"fold": _say(lang, "Fold", "Réduire"), "open": _say(lang, "Open", "Ouvrir"),
            "show": _say(lang, "Show", "Voir"), "dismiss": _say(lang, "Dismiss this offer", "Fermer cette offre")}


def sold_map_link(params):
    """A link that opens the sold map on an area, period and filters (static/js/sold_link.js reads the fragment)."""
    return "/ottawa_map#" + urlencode({"sn": 1, **{k: v for k, v in params.items() if v not in (None, "")}})


# ---------------- one home -------------------------------------------------------------------------------------------

def _row_of(corpus, mls):
    hit = corpus.frame[corpus.frame["mls"] == str(mls)]
    return hit.iloc[0].to_dict() if len(hit) else None


def _reason(result, home, lang):
    """The best thing to say about the shown sales, and the period when it was widened."""
    rows = result["rows"]
    n_building = sum(r["why"] == "building" for r in rows)
    n_street = sum(r["why"] == "street" for r in rows)
    farthest = max(r["distance_m"] for r in rows)
    if n_building:
        out = _say(lang, f"{n_building} in this building", f"{n_building} dans cet immeuble")
    elif n_street:
        out = _say(lang, f"{n_street} on the same street", f"{n_street} sur la même rue")
    elif farthest <= similar.NEAR_M:
        out = _say(lang, "within 500 m", "à moins de 500 m")
    elif any(r["tier"] == 4 for r in rows):
        out = _say(lang, "within 3 km", "à moins de 3 km")
    else:
        out = _say(lang, "same neighbourhood", "même quartier")
    if result["widened"]:
        out += _say(lang, f", {result['months']} months", f", {result['months']} mois")
    return out


def _price_range(rows, lang):
    low, high = min(r["price"] for r in rows), max(r["price"] for r in rows)
    a, b = text.short_money(low, lang), text.short_money(high, lang)
    if a == b:
        return _say(lang, f"at {a}", f"à {a}")
    return _say(lang, f"from {a} to {b}", f"de {a} à {b}")


def _short_offer_line(result, home, lang):
    """The offer's second line for a narrow box: the same reason and prices in fewer letters."""
    reason = _reason(result, home, lang).replace(" months", " mo")
    prices = [r["price"] for r in result["rows"]]
    low, high = (text.short_money(v, lang) for v in (min(prices), max(prices)))
    return f"{reason} · {low}" if low == high else f"{reason} · {low}–{high}"


def _view_row(number, row, end, lang):
    beds = f"{row['beds']:g}" if row["beds"] is not None else "–"
    baths = f"{row['baths']:g}" if row["baths"] is not None else "–"
    why = {"building": _say(lang, "Same building", "Même immeuble"), "street": _say(lang, "Same street", "Même rue"),
           "address": _say(lang, "Same address", "Même adresse")}.get(row["why"]) or _distance(row["distance_m"], lang)
    pct = row["pct_of_asking"]
    return {"n": number, "price": text.money(row["price"], lang), "short": text.short_money(row["price"], lang),
            "pct": None if pct is None else _pct(pct, lang), "under_asking": pct is not None and round(pct, 1) < 100,
            "sold": _say(lang, "Sold ", "Vendu ") + _short_day(row["sold_date"], end, lang),
            "address": row["address"] or _say(lang, "Address not shown", "Adresse non affichée"),
            "home": f"{beds} {_say(lang, 'bd', 'ch.')} · {baths} {_say(lang, 'ba', 'sdb')}", "why": why,
            "far": row["tier"] == 4, "in_building": row["why"] == "building",
            "latitude": row["latitude"], "longitude": row["longitude"]}


def home_block(corpus, mls, lang="en", result=None):
    """The "Sold nearby" block of one active home, or None when no sale is like it. `offer` is None below MIN_OFFER."""
    row = _row_of(corpus, mls)
    if row is None:
        return None
    home = similar.home_of(row)
    result = result or similar.pick_similar(corpus.sold, home)
    rows = result["rows"]
    if not rows:
        return None
    address = home["address"] or home["mls"]
    n, area = len(rows), result["area"]
    stacked = sum(r["why"] == "building" for r in rows)
    link = sold_map_link({"lat": f"{area['latitude']:.6f}", "lng": f"{area['longitude']:.6f}", "r": area["radius_km"],
                          "type": area["group"], "from": area["start"].date().isoformat(),
                          "to": area["end"].date().isoformat()})
    more = area["total"] > n
    offer = None
    if n >= MIN_OFFER:
        offer = {"key": f"home:{home['mls']}",
                 "title": _say(lang, f"Sold near {address} · {_count(n, lang)}",
                               f"Vendu près de {address} · {_count(n, lang)}"),
                 "line": f"{_reason(result, home, lang)} · {_price_range(rows, lang)}",
                 "short_line": _short_offer_line(result, home, lang)}
    return {
        "kind": "home", "key": f"home:{home['mls']}", "mls": home["mls"], "count": n, "offer": offer,
        "title": _say(lang, f"Sold nearby · {address}", f"Vendu à proximité · {address}"),
        "folded": _say(lang, f"Sold nearby {address} · {_count(n, lang)}",
                       f"Vendu à proximité de {address} · {_count(n, lang)}"),
        "period": _period(result["months"], result["widened"], lang),
        "rows": [_view_row(i, r, result["end"], lang) for i, r in enumerate(rows, 1)],
        "home": {"latitude": home["latitude"], "longitude": home["longitude"]},
        "stack": _say(lang, f"{stacked} sold in this building", f"{stacked} vendus dans cet immeuble")
        if stacked else None,
        "pins": _say(lang, f"Sold pins · {n}", f"Ventes sur la carte · {n}"),
        "map_button": _say(lang, "Show the sale on the map" if n == 1 else f"Show the {n} sales on the map",
                           "Voir la vente sur la carte" if n == 1 else f"Voir les {n} ventes sur la carte"),
        "footer": _say(lang, f"All {area['total']:,} on the Sold map" if more else "Open on the Sold map",
                       f"Les {area['total']} sur la carte des ventes" if more else "Ouvrir la carte des ventes"),
        "link": link, "labels": _labels(lang),
    }


def home_sentence(corpus, home, result, lang="en"):
    """One sentence answering "what did similar homes sell for?", from the same result as the block."""
    rows, months = result["rows"], result["months"]
    if not rows:
        if result["why_none"] == "no_data":
            return text.render({"key": "market_unavailable"}, lang)
        if result["why_none"] == "no_location":
            return _say(lang, "This home has no location, so I can't find sales near it.",
                        "Cette propriété n'a pas d'emplacement, je ne peux donc pas trouver de ventes proches.")
        if result["why_none"] == "other_type":
            return _say(lang, "I only compare condos, townhomes, single-family and multi-family homes.",
                        "Je ne compare que les copropriétés, les maisons en rangée, les maisons unifamiliales et les "
                        "immeubles à logements.")
        noun = _noun(home["group"], 1, lang)
        return _say(lang, f"No similar sale: no {noun} close enough (same building, within 500 m, or with about the "
                          f"same bedrooms in the neighbourhood or within 3 km) is among the sales collected over the "
                          f"last {months} months.",
                    f"Aucune vente semblable : aucune {noun} assez proche (même immeuble, à moins de 500 m, ou avec "
                    f"environ le même nombre de chambres dans le quartier ou à moins de 3 km) parmi les ventes "
                    f"recueillies sur les {months} derniers mois.")
    n = len(rows)
    prices = [r["price"] for r in rows]
    pcts = [r["pct_of_asking"] for r in rows if r["pct_of_asking"] is not None]
    noun = _noun(home["group"], n, lang)
    if n == 1:
        out = _say(lang, f"1 similar {noun} sold nearby in the last {months} months, for {text.money(prices[0], lang)}",
                   f"1 {noun} semblable vendue à proximité au cours des {months} derniers mois, pour "
                   f"{text.money(prices[0], lang)}")
    else:
        low, high, mid = (text.money(v, lang) for v in (min(prices), max(prices), median(prices)))
        out = _say(lang, f"{n} similar {noun} sold nearby in the last {months} months, from {low} to {high} "
                         f"(median {mid})",
                   f"{n} {noun} semblables vendues à proximité au cours des {months} derniers mois, de {low} à {high} "
                   f"(médiane {mid})")
    if pcts:
        value = _pct(median(pcts), lang)
        if n == 1:
            out += _say(lang, f", at {value} of asking", f", à {value} du prix demandé")
        else:
            out += _say(lang, f", at a median {value} of asking", f", à une médiane de {value} du prix demandé")
    return out + "."


# ---------------- the same filters on sold homes -----------------------------------------------------------------------

def _filtered_rows(corpus, state, ids):
    sold = corpus.sold
    mask = sold["sold_date"].notna() & (sold["price"] > 0)
    if state.get("ptypes"):
        mask &= sold["group"].isin(state["ptypes"])
    for key, column, at_least in (("beds_min", "beds", True), ("beds_max", "beds", False),
                                  ("baths_min", "baths", True), ("min_price", "price", True),
                                  ("max_price", "price", False)):
        if state.get(key) is not None:
            mask &= (sold[column] >= state[key]) if at_least else (sold[column] <= state[key])
    if ids is not None:
        mask &= sold["neighbourhood_id"].isin(ids)
    return sold[mask]


def filters_block(corpus, state, lang="en"):
    """Count and median sold price for the search's filters and area, or None when none of them applies to sold homes
    or there are no sales. It is the market for the search, so it is never called "similar"."""
    from redfin.search import engine
    state = carried(criteria.normalise(state or {}))
    end = similar.latest_sale(corpus.sold)
    chips = engine.chips(state, lang)
    applied = [c["label"] for c in chips if c["key"] in APPLIED_KEYS]
    if end is None or not applied:
        return None
    ids, unresolved = None, []
    if state.get("areas"):
        ids, unresolved = stats.area_ids(corpus, state["areas"])
        if not ids:
            return None
        applied = [c["label"] for c in chips if c["key"] in APPLIED_KEYS and c["key"] != "areas"]
        applied.append(", ".join(a for a in state["areas"] if a not in unresolved))
    rows = _filtered_rows(corpus, state, ids)
    for months in (similar.MONTHS, similar.WIDE_MONTHS):
        start = similar.window_start(end, months)
        recent = rows[(rows["sold_date"] >= start) & (rows["sold_date"] < end + pd.Timedelta(days=1))]
        if len(recent) >= similar.ENOUGH:
            break
    n, widened = len(recent), months == similar.WIDE_MONTHS
    if not n:
        return None
    mid = text.money(float(recent["price"].median()), lang)
    group = state["ptypes"][0] if len(state.get("ptypes") or []) == 1 else None
    if group:
        what = _say(lang, f"{n:,} {_noun(group, n, lang)} sold", f"{n} {_noun(group, n, lang)} vendues")
    else:
        what = _count(n, lang)
    sentence = _say(lang, f"{what} with these filters in the last {months} months, median {mid}.",
                    f"{what} avec ces filtres au cours des {months} derniers mois, médiane {mid}.")
    notes = []
    skipped = [c["label"] for c in chips if c["key"] not in APPLIED_KEYS]
    if skipped:
        notes.append(_say(lang, f"Not applied to sold homes: {', '.join(skipped)}.",
                          f"Non appliqué aux ventes : {', '.join(skipped)}."))
    if unresolved:
        notes.append(text.render({"key": "area_partial", "names": ", ".join(unresolved)}, lang))
    gaps = stats.coverage_gaps(corpus.sold, start.date(), end.date())
    if gaps:
        notes.append(text.render({"key": "market_gaps", "ranges": stats.month_ranges(gaps, lang),
                                  "single": len(gaps) == 1}, lang))
    params = {"type": ",".join(state.get("ptypes") or []), "min": state.get("min_price"),
              "max": state.get("max_price"), "from": start.date().isoformat(), "to": end.date().isoformat()}
    if state.get("beds_min") is not None or state.get("beds_max") is not None:
        low = state.get("beds_min") or 1
        high = 5 if state.get("beds_max") is None else min(state["beds_max"], 5)
        params["beds"] = ",".join(str(b) for b in range(min(low, 5), high + 1)) or "5"
    if ids is not None and len(ids) == 1:
        params["nb"] = next(iter(ids))
    else:
        params.update(lat=OTTAWA[0], lng=OTTAWA[1], r=ALL_OTTAWA_KM)
        if ids is not None:
            notes.append(_say(lang, "The Sold map opens on all of Ottawa: it selects one neighbourhood at a time.",
                              "La carte des ventes s'ouvre sur tout Ottawa : un seul quartier à la fois."))
    key = "filters:" + hashlib.sha1(json.dumps({"s": state, "l": lang}, sort_keys=True).encode()).hexdigest()[:12]
    title = _say(lang, "Sold with these filters", "Ventes avec ces filtres")
    offer = None
    if n >= MIN_OFFER:
        offer = {"key": key, "title": f"{title} · {_count(n, lang)}",
                 "line": " · ".join([*applied, _period(months, widened, lang)])}
    return {"kind": "filters", "key": key, "count": n, "offer": offer, "title": title,
            "folded": f"{title} · {_count(n, lang)}", "period": _period(months, widened, lang),
            "summary": sentence, "detail": " · ".join(applied), "notes": notes,
            "footer": _say(lang, "Open on the Sold map", "Ouvrir la carte des ventes"),
            "link": sold_map_link(params), "labels": _labels(lang)}


# ---------------- a comparison (no screen yet) ------------------------------------------------------------------------

def compare_block(corpus, mls_list, lang="en"):
    """Each home's median similar sale with the number of sales behind it ("too few" below MIN_OFFER)."""
    cells = []
    for mls in mls_list[:MAX_PICK]:
        row = _row_of(corpus, mls)
        matches = similar.pick_similar(corpus.sold, similar.home_of(row))["matches"] if row else []
        n = len(matches)
        mid = median(r["price"] for r in matches) if n >= MIN_OFFER else None
        cells.append({"mls": str(mls), "count": n, "median": mid,
                      "text": f"{text.short_money(mid, lang)} ({n})" if mid is not None
                      else _say(lang, "too few", "trop peu")})
    if len(cells) < 2 or all(c["median"] is None for c in cells):
        return None
    key = "compare:" + ",".join(c["mls"] for c in cells)
    offer = {"key": key,
             "title": _say(lang, "Add recent sales to the comparison", "Ajouter les ventes récentes à la comparaison"),
             "line": _say(lang, f"median of similar sales for each of the {len(cells)} homes",
                          f"médiane des ventes semblables pour chacune des {len(cells)} propriétés")}
    return {"kind": "compare", "key": key, "offer": offer, "cells": cells,
            "title": _say(lang, "Similar sold, median", "Ventes semblables, médiane"), "labels": _labels(lang)}


# ---------------- the click route --------------------------------------------------------------------------------------

def offer_for(corpus, focused, state=None, lang="en"):
    """{"focus", "offer": the line above the chat box or None, "block": what a tap on it adds (no second request)}."""
    lang = "fr" if lang == "fr" else "en"
    block = None
    if focused["kind"] == "one_home":
        block = home_block(corpus, focused["mls"][0], lang)
    elif focused["kind"] == "results":
        block = filters_block(corpus, state, lang)
    elif focused["kind"] == "compare":
        block = compare_block(corpus, focused["mls"], lang)
    offer = block["offer"] if block else None
    return {"focus": focused, "offer": offer, "block": block if offer else None}


# ---------------- typed questions and buttons ----------------------------------------------------------------------------

# Backstop for the plain phrasings, so they work even when the model misses the field. "homes for sale like this" is a
# search, not this question.
SIMILAR_RE = re.compile(
    r"\b(similar|comparable)\b[^?.!]*\b(sold|sell|sales\b|(?<!for )sale\b)"
    r"|\b(sold|sales)\b[^?.!]*\b(similar|comparable)\b"
    r"|\bwhat('s| has| have)? sold (near|around|close to|nearby)"
    r"|\b(semblables?|similaires?|comparables?)\b[^?.!]*\b(vendue?s?|ventes)\b"
    r"|\b(vendue?s?|ventes)\b[^?.!]*\b(semblables?|similaires?|comparables?)\b",
    re.IGNORECASE)

SIMILAR_RULE = """
- similar_sales: true ONLY when this message asks what homes similar to, or near, a particular home for sale (or the homes
  just shown) SOLD for: "what did similar homes sell for?", "comparable sales for this one", "what sold near 12 Main St?".
  A statistics question that names its own type or area is market, not similar_sales; "homes for sale like this" is a
  search. When true, set market asked = false, keep the search criteria unchanged, and set focus only if the message
  itself points to one home."""


def extract(model_client, message, state=None, history=None, model=llm.HAIKU):
    """criteria.extract with the one extra field. Returns (state, record, asked about similar sales)."""
    schema = criteria.schema()
    schema["properties"]["similar_sales"] = {"type": "boolean"}
    schema["required"] = sorted(schema["properties"])
    raw, record = model_client.call(model=model, purpose="criteria", system=criteria.SYSTEM + SIMILAR_RULE,
                                    user=criteria.build_user(message, state, history), schema=schema, max_tokens=3000,
                                    effort="low")
    asked = bool(isinstance(raw, dict) and raw.get("similar_sales")) or bool(SIMILAR_RE.search(message))
    return criteria.normalise(criteria.from_wire(raw)), record, asked


def handles(new_state, asked, context):
    """True when this turn is about similar sales: asked now, or the answer to "Which one?"."""
    if new_state.get("command"):
        return False
    return asked or bool((context or {}).get("asked_which") and new_state.get("focus"))


def _answer(corpus, previous, lang, **extra):
    from redfin.search import engine
    kept = carried(previous)
    back = engine.suggestions("one_home", kept, [], corpus, lang)
    return {"route": "similar_sales", "cached": False, "state": kept, "effective_state": kept, "results": [],
            "question": None, "summary": "", "notes": [], "relaxed": [], "issues": {}, "as_of": corpus.as_of,
            "counts": {"searched": 0, "matched": 0}, "usage": [], "cost_usd": 0.0, "matched_mls": None,
            "select_mls": None, "suggestions": back, "sold_block": None, "asked_which": False,
            "sold_focus": {"kind": "none", "mls": []}, **extra}


def answer_home(corpus, state, mls, lang):
    """The block for one home plus its sentence, or why there is no similar sale."""
    row = _row_of(corpus, mls)
    if row is None:
        return _answer(corpus, state, lang, question=text.render({"key": "home_not_found"}, lang))
    home = similar.home_of(row)
    result = similar.pick_similar(corpus.sold, home)
    sentence = home_sentence(corpus, home, result, lang)
    return _answer(corpus, state, lang, summary=sentence, headline=sentence,
                   sold_block=home_block(corpus, home["mls"], lang, result), select_mls=home["mls"],
                   sold_focus={"kind": "one_home", "mls": [home["mls"]]})


def answer_filters(corpus, state, lang):
    block = filters_block(corpus, state, lang)
    if block is None:
        sentence = _say(lang, "I found no sales to count for these filters. Price, bedrooms, bathrooms, property type "
                              "and area are the filters that apply to sold homes.",
                        "Aucune vente à compter pour ces filtres. Le prix, les chambres, les salles de bain, le type "
                        "et le secteur sont les filtres qui s'appliquent aux ventes.")
        return _answer(corpus, state, lang, summary=sentence, headline=sentence)
    # the answer says the sentence; the block under it keeps the notes and the sold map link
    return _answer(corpus, state, lang, summary=block["summary"], headline=block["summary"],
                   sold_block={**block, "said": True})


def which_one(corpus, state, candidates, asked_before, lang):
    """Ask once which home, with a button for each (at most 3) and one for the search's filters."""
    homes = [r for r in (_row_of(corpus, m) for m in candidates[:MAX_PICK]) if r]
    buttons = []
    if asked_before:
        question = _say(lang, "Click a home on the map to see the recent sales like it.",
                        "Cliquez une propriété sur la carte pour voir les ventes semblables.")
    else:
        buttons = [{"label": r["address"] or str(r["mls"]), "action": {"type": "similar", "mls": str(r["mls"])}}
                   for r in homes]
        question = (_say(lang, "Similar to which home? Pick one, or click it on the map.",
                         "Semblable à quelle propriété ? Choisissez-en une ou cliquez-la sur la carte.") if homes else
                    _say(lang, "Similar to which home? Click one on the map or pick a result.",
                         "Semblable à quelle propriété ? Cliquez-en une sur la carte."))
    if has_anchor(state) and filters_block(corpus, state, lang):
        buttons.append({"label": _say(lang, "Sales with these filters", "Ventes avec ces filtres"),
                        "action": {"type": "sold_filters"}})
    return _answer(corpus, state, lang, question=question, suggestions=buttons, asked_which=True,
                   sold_focus={"kind": "which", "mls": [str(r["mls"]) for r in homes]})


def turn(corpus, new_state, previous, context=None):
    """A typed message about similar sales. The home is the one the message names, else the one in focus."""
    from redfin.search import engine
    context = context or {}
    lang = new_state.get("language") or "en"
    previous = {**previous, "language": lang}
    focused = focus(context.get("sold_focus"))
    wanted = new_state.get("focus")
    if wanted and not (wanted.get("kind") == "selected" and not context.get("selected_mls")):
        row, question, buttons = engine.resolve_home(corpus, new_state, wanted, context)
        if row is not None:
            return answer_home(corpus, previous, row["mls"], lang)
        if buttons:                                               # an address that matches several homes
            buttons = [{"label": b["label"], "action": {"type": "similar", "mls": b["action"]["mls"]}}
                       for b in buttons]
            return _answer(corpus, previous, lang, question=question, suggestions=buttons, asked_which=True,
                           sold_focus={"kind": "which", "mls": [b["action"]["mls"] for b in buttons]})
        if wanted.get("kind") == "address":
            return _answer(corpus, previous, lang, question=question)
    if focused["kind"] == "one_home":
        return answer_home(corpus, previous, focused["mls"][0], lang)
    candidates = focused["mls"] or [str(m) for m in context.get("shown_mls") or []]
    return which_one(corpus, previous, candidates, bool(context.get("asked_which")), lang)


def action(corpus, previous, pressed):
    """The two buttons: {"type": "similar", "mls": ...} and {"type": "sold_filters"}. No API call."""
    lang = previous.get("language") or "en"
    if pressed.get("type") == "sold_filters":
        return answer_filters(corpus, previous, lang)
    if not pressed.get("mls"):
        raise ValueError("similar needs an mls")
    return answer_home(corpus, previous, str(pressed["mls"])[:20], lang)
