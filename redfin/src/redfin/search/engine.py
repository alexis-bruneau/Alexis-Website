"""One chat turn, end to end: criteria -> route -> filters (+ relax) -> shortlist -> rerank -> verify -> answer.

`run_turn` is a typed message (one criteria call, maybe one rerank or answer call); `run_action` is a button (no
criteria call). Both return a JSON-friendly dict. Every sentence (`summary`, `notes`, `question`) is written in code
from counts and columns (text.py), in the visitor's language, so it never states a fact the data does not hold. The one
exception is the answer to a question about one home (route home_answer, D41): a model writes that sentence from the
home's listing, and answer.check shows it only with a quote the listing really holds.

What the page needs comes with every answer (the chat drives the map):
    state           the search state to send back next turn (per-turn fields cleared)
    chips           the "Searching" strip: [{key, label[, index]}]; a chip's x sends {"type": "remove", "key", "index"}
    changes         {"added": [labels], "removed": [labels]} compared with the previous state
    matched_mls     every listing that matches the filters (up to MAX_MAP)
    ranked_mls      the homes the rerank picked for the wishes (route rerank with at least one verified pick), else
                    None. The page shows these on the map and list instead of matched_mls: a wish was asked, and
                    only these were checked against it
    select_mls      the home to highlight (one_home)
    suggestions     buttons: [{label, action}] (free, no API call) or [{label, message}] (a new typed turn)
    timings         seconds of the non-model steps that ran ({"filters", "bm25", "verify"}); each model call's own
                    seconds are in its usage record. For the chat telemetry (D44); never shown to the visitor
Results are cached per (state, snapshot, rerank model, ranking on/off).

`on_progress` (D47, optional on run_turn, run_action and search): called once, after the criteria call and the filters
and just before the rerank call, with `progress_event`'s dict (state, chips, changes, counts, a "Checking N homes"
headline written in code). Never on another route or a cache hit, and nothing from the rerank goes into it: the page
can show the filters while the slow call runs, never an unverified pick or quote.
"""
import copy
import json
import time
from collections import OrderedDict

from redfin.search import answer as answers, cards, criteria, guard, llm as llm_mod, route as routes, stats, text
from redfin.search.criteria import carried, has_anchor
from redfin.search.relax import relax
from redfin.search.rerank import SHORTLIST_SIZE, rerank
from redfin.search.retrieve import fold, retrieve
from redfin.search.verify import MAX_PICKS, verify

MAX_MAP = 3000


class ResultCache:
    def __init__(self, size=256):
        self.size, self._data = size, OrderedDict()

    @staticmethod
    def key(state, as_of, model, allow_rerank=True):
        return json.dumps({"s": state, "a": as_of, "m": model, "r": allow_rerank}, sort_keys=True)

    def get(self, key):
        if key in self._data:
            self._data.move_to_end(key)
            return copy.deepcopy(self._data[key])
        return None

    def put(self, key, value):
        self._data[key] = copy.deepcopy(value)
        self._data.move_to_end(key)
        while len(self._data) > self.size:
            self._data.popitem(last=False)

    def clear(self):
        self._data.clear()


# ---------------- the "Searching" strip ------------------------------------------------------------------------------

def chips(state, lang="en"):
    """One chip per filter in the state, in the strip's order. `key` is what a remove action names."""
    fr = lang == "fr"
    m = (lambda v: text.short_money(v, lang))
    out = []

    def add(key, label, **extra):
        out.append({"key": key, "label": label, **extra})

    lo, hi = state.get("min_price"), state.get("max_price")
    if lo is not None and hi is not None:
        add("price", f"{m(lo)}–{m(hi)}")
    elif hi is not None:
        add("price", f"≤ {m(hi)}")
    elif lo is not None:
        add("price", f"≥ {m(lo)}")
    bl, bh = state.get("beds_min"), state.get("beds_max")
    beds = "ch." if fr else "beds"
    if bl is not None and bh is not None:
        add("beds", f"{bl} {beds}" if bl == bh else f"{bl}–{bh} {beds}")
    elif bl is not None:
        add("beds", f"{bl}+ {beds}")
    elif bh is not None:
        add("beds", f"≤ {bh} {beds}")
    if state.get("baths_min") is not None:
        add("baths_min", f"{state['baths_min']:g}+ {'sdb' if fr else 'baths'}")
    if state.get("ptypes"):
        add("ptypes", ", ".join(state["ptypes"]))
    if state.get("sub_types"):
        add("sub_types", ", ".join(state["sub_types"]))
    if state.get("areas"):
        add("areas", ", ".join(state["areas"]))
    if state.get("max_dom") is not None:
        add("max_dom", f"≤ {state['max_dom']} {'jours' if fr else 'days listed'}")
    if state.get("price_cut") is True:
        add("price_cut", "▼ Prix réduit" if fr else "▼ Price cut")
    flags = {"garage": ("Garage", "No garage", "Garage", "Sans garage"),
             "basement_finished": ("Finished basement", "Unfinished basement", "Sous-sol fini", "Sous-sol non fini"),
             "pool": ("Pool", "No pool", "Piscine", "Sans piscine"),
             "fireplace": ("Fireplace", "No fireplace", "Foyer", "Sans foyer")}
    for key, (yes, no, oui, non) in flags.items():
        if state.get(key) is not None:
            add(key, (oui if state[key] else non) if fr else (yes if state[key] else no))
    if state.get("min_parking") is not None:
        add("min_parking", f"{'Stationnement' if fr else 'Parking'} {state['min_parking']}+")
    if state.get("max_stories") == 1 and state.get("min_stories") in (None, 1):
        add("max_stories", "1 étage" if fr else "1 storey")
    else:
        if state.get("min_stories") is not None:
            add("min_stories", f"≥ {state['min_stories']} {'étages' if fr else 'storeys'}")
        if state.get("max_stories") is not None:
            add("max_stories", f"≤ {state['max_stories']} {'étages' if fr else 'storeys'}")
    if state.get("max_rail_km") is not None:
        add("max_rail_km", f"{'Gare' if fr else 'Rail'} ≤ {state['max_rail_km']:g} km")
    if state.get("min_walk_score") is not None:
        add("min_walk_score", f"{'Marche' if fr else 'Walk'} ≥ {state['min_walk_score']}")
    if state.get("min_transit_score") is not None:
        add("min_transit_score", f"{'Transport' if fr else 'Transit'} ≥ {state['min_transit_score']}")
    if state.get("max_tax") is not None:
        add("max_tax", f"{'Impôt' if fr else 'Tax'} ≤ {m(state['max_tax'])}")
    if state.get("max_fee") is not None:
        add("max_fee", f"{'Frais' if fr else 'Fee'} ≤ {text.money(state['max_fee'], lang)}")
    if state.get("school"):
        add("school", f"{'Près de' if fr else 'Near'} {state['school']}")
    for i, wish in enumerate(state.get("soft") or []):
        add("soft", f"“{wish['text']}”", index=i)
    return out


def changes(previous, new, lang="en"):
    before = {c["label"] for c in chips(previous or criteria.empty_state(), lang)}
    after = [c["label"] for c in chips(new, lang)]
    return {"added": [label for label in after if label not in before],
            "removed": sorted(before - set(after))}


# ---------------- suggestions (buttons) ------------------------------------------------------------------------------

def _labels(lang):
    fr = lang == "fr"
    return {
        "first": "Parlez-moi de la première" if fr else "Tell me about the first one",
        "cuts": "Seulement les prix réduits" if fr else "Only price cuts",
        "cheaper": "Moins cher" if fr else "Cheaper",
        "back": "Revenir aux résultats" if fr else "Back to the results",
        "homes_like": "Propriétés à vendre semblables" if fr else "Homes for sale like this",
        "six_months": "Même chose, 6 derniers mois" if fr else "Same for the last 6 months",
        "without": "Sans « {label} » : {n} {homes}" if fr else "Without “{label}”: {n} {homes}",
        "under600": "Moins de 600 k$" if fr else "Under $600k",
        "600to800": "600 k$ à 800 k$" if fr else "$600k–$800k",
        "over800": "Plus de 800 k$" if fr else "Over $800k",
        "beds3": "3 chambres et plus" if fr else "3+ bedrooms",
        "rail": "Près d'une gare" if fr else "Near a rail station",
    }


def suggestions(route, state, results, corpus, lang="en"):
    L = _labels(lang)
    if route in ("filters_only", "few_matches", "rerank") and results:
        out = [{"label": L["first"], "action": {"type": "focus", "mls": results[0]["mls"]}}]
        if not state.get("price_cut"):
            out.append({"label": L["cuts"], "action": {"type": "set", "values": {"price_cut": True}}})
        top = max(r["list_price"] or 0 for r in results)
        out.append({"label": L["cheaper"], "action": {"type": "cheaper", "reference_price": top}})
        return out
    if route == "no_match":
        options = []
        for chip in chips(state, lang):
            if chip["key"] in ("soft",):
                continue
            trial = criteria.apply_action(state, {"type": "remove", "key": chip["key"]})
            if not has_anchor(trial):
                continue
            n = retrieve(corpus, trial).matched
            if n:
                options.append((n, chip))
        options.sort(key=lambda t: -t[0])
        word = ("propriété", "propriétés") if lang == "fr" else ("home", "homes")
        return [{"label": L["without"].format(label=c["label"], n=n, homes=text.plural(n, *word)),
                 "action": {"type": "remove", "key": c["key"]}} for n, c in options[:3]]
    if route in ("one_home", "home_answer"):
        return [{"label": L["back"], "action": {"type": "restore"}}] if has_anchor(state) else []
    if route == "market_stats":
        out = [{"label": L["six_months"], "message": L["six_months"]}]
        if has_anchor(state):
            out.append({"label": L["homes_like"], "action": {"type": "restore"}})
        return out
    if route in ("clarify", "fair_housing", "unanswerable", "off_topic"):
        options = [{"label": L["under600"], "action": {"type": "set", "values": {"max_price": 600000}}},
                   {"label": L["600to800"], "action": {"type": "set", "values": {"min_price": 600000,
                                                                                 "max_price": 800000}}},
                   {"label": L["over800"], "action": {"type": "set", "values": {"min_price": 800000}}},
                   {"label": L["beds3"], "action": {"type": "set", "values": {"beds_min": 3}}},
                   {"label": L["rail"], "action": {"type": "set", "values": {"max_rail_km": 1.0}}}]
        return options if route == "clarify" else options[3:]
    return []


# ---------------- one home -------------------------------------------------------------------------------------------

def _row(corpus, mls):
    frame = corpus.frame
    hit = frame.index[frame["mls"] == str(mls)]
    if not len(hit):
        return None
    row = frame.iloc[int(hit[0])].to_dict()
    row["_position"] = int(hit[0])
    return row


def resolve_home(corpus, state, focus, context):
    """(row or None, question or None, suggestion buttons) for a focus {"kind", "rank", "address"} or {"mls"}."""
    lang = state.get("language") or "en"
    context = context or {}
    shown = [str(m) for m in context.get("shown_mls") or []]
    not_found = text.render({"key": "home_not_found"}, lang)
    kind = focus.get("kind")
    if focus.get("mls"):
        row = _row(corpus, focus["mls"])
        return row, None if row else not_found, []
    if kind == "selected":
        row = _row(corpus, context.get("selected_mls")) if context.get("selected_mls") else None
        return row, None if row else not_found, []
    if kind == "shown_rank":
        rank = focus.get("rank") or 1
        row = _row(corpus, shown[rank - 1]) if 1 <= rank <= len(shown) else None
        return row, None if row else not_found, []
    if kind in ("cheapest", "most_expensive", "newest", "longest_listed"):
        base = carried(state)
        if has_anchor(base):
            positions = retrieve(corpus, base).positions
        elif shown:
            positions = [r["_position"] for r in (_row(corpus, m) for m in shown) if r]
        else:
            positions = list(range(corpus.size))
        if not positions:
            return None, not_found, []
        sub = corpus.frame.iloc[positions]
        column = "list_price" if kind in ("cheapest", "most_expensive") else "days_on_market"
        values = sub[column].astype("float64")
        if values.isna().all():
            return None, not_found, []
        pick = values.idxmin() if kind in ("cheapest", "newest") else values.idxmax()
        return _row(corpus, corpus.frame.at[pick, "mls"]), None, []
    if kind == "address":
        key = fold(focus.get("address"))
        if not key:
            return None, not_found, []
        frame = corpus.frame
        hits = frame[frame["address"].map(fold).str.contains(key, regex=False)]
        if len(hits) == 1:
            return _row(corpus, hits.iloc[0]["mls"]), None, []
        if len(hits) > 1:
            top = hits.head(3)
            buttons = [{"label": a, "action": {"type": "focus", "mls": str(mls)}}
                       for a, mls in zip(top["address"], top["mls"])]
            return None, text.render({"key": "home_ambiguous", "names": ", ".join(top["address"])}, lang), buttons
    return None, not_found, []


def home_details(row, lang="en"):
    """The structured facts of one home and a one-paragraph description built from them (no model)."""
    fr = lang == "fr"
    f = cards.finite
    price, original, diff = f(row.get("list_price")), f(row.get("original_price")), f(row.get("price_vs_original"))
    dom = f(row.get("days_on_market"))
    when = row.get("last_change_date")
    when = text.day(when, lang) if isinstance(when, str) and when else None
    if diff and original:
        pct = abs(diff) / original * 100
        if fr:
            way = "baissé" if diff < 0 else "monté"
            history = (f"{way} de {text.money(abs(diff), lang)} ({pct:.1f} %".replace(".", ",")
                       + f") depuis le prix initial de {text.money(original, lang)}")
            history += f", dernier changement le {when}" if when else ""
        else:
            way = "down" if diff < 0 else "up"
            history = f"{way} {text.money(abs(diff), lang)} ({pct:.1f}%) from the original {text.money(original, lang)}"
            history += f", last change on {when}" if when else ""
    else:
        history = "aucun changement de prix" if fr else "no price change"
    beds, baths = f(row.get("beds")), f(row.get("baths"))
    ptype = cards.property_label(row)
    if fr:
        listed = f"En vente depuis {dom:.0f} jours." if dom is not None else ""
        body = f"{beds or 0:g} ch., {baths or 0:g} sdb, {ptype}."
    else:
        listed = f"Listed {dom:.0f} day{'s' if dom != 1 else ''} ago." if dom is not None else ""
        body = f"{beds or 0:g} bed, {baths or 0:g} bath {ptype.lower()}."
    sentence = " ".join(p for p in (f"{text.money(price, lang)}, {history}.", listed, body) if p)
    tri = {True: "oui" if fr else "yes", False: "non" if fr else "no"}
    unknown = "non indiqué" if fr else "not stated"
    km = (lambda v: f"{f(v):.1f} km" if f(v) is not None else unknown)
    num = (lambda v: f"{f(v):.0f}" if f(v) is not None else unknown)
    labels = (("Impôt foncier", "Frais de copropriété", "Garage", "Sous-sol", "Stationnement", "Indice de marche",
               "Indice de transport", "Gare la plus proche", "Quartier") if fr else
              ("Property tax", "Condo fee", "Garage", "Basement", "Parking", "Walk score", "Transit score",
               "Nearest rail station", "Neighbourhood"))
    basement = cards.basement_text(row)
    basement = (unknown if basement == "not stated" else
                {"finished": "fini", "unfinished": "non fini", "none": "aucun"}[basement] if fr else basement)
    per_year, per_month = ("an", "mois") if fr else ("yr", "mo")
    facts = [
        (labels[0], f"{text.money(row.get('tax_annual'), lang)}/{per_year}" if f(row.get("tax_annual")) else unknown),
        (labels[1], f"{text.money(row.get('assoc_fee'), lang)}/{per_month}" if f(row.get("assoc_fee")) else unknown),
        (labels[2], tri.get(row.get("has_garage"), unknown)),
        (labels[3], basement),
        (labels[4], num(row.get("parking_total"))),
        (labels[5], num(row.get("walk_score"))),
        (labels[6], num(row.get("transit_score"))),
        (labels[7], km(row.get("nearest_rail_km"))),
        (labels[8], row.get("neighbourhood_name") or unknown),
    ]
    return {"sentence": sentence, "facts": [{"label": a, "value": b} for a, b in facts],
            "as_of": row.get("page_day") or row.get("as_of")}


def one_home(corpus, state, focus, context=None):
    lang = state.get("language") or "en"
    kept = carried(state)
    row, question, buttons = resolve_home(corpus, state, focus, context)
    base = {"cached": False, "state": kept, "effective_state": kept, "relaxed": [], "issues": {}, "as_of": corpus.as_of,
            "counts": {"searched": corpus.size, "matched": 0}, "usage": [], "cost_usd": 0.0, "notes": [],
            "summary": "", "matched_mls": None}
    if row is None:
        return {**base, "route": "clarify", "results": [], "question": question, "select_mls": None,
                "home": None, "suggestions": buttons}
    details = home_details(row, lang)
    item = _result_item(1, row, details["sentence"])
    return {**base, "route": "one_home", "results": [item], "question": None, "select_mls": item["mls"],
            "home": details, "summary": details["sentence"],
            "suggestions": suggestions("one_home", kept, [item], corpus, lang)}


def home_answer(corpus, model_client, message, previous, new_state, history=None, context=None):
    """A specific question about one home (D41). The search the visitor built stays as it was. A steering question
    (safety, "family-friendly"...) gets the fixed refusal with no answer call; anything else makes one call whose
    quotes are checked in code (answer.check)."""
    lang = new_state.get("language") or "en"
    resolve_state = {**previous, "language": lang}
    row, question, buttons = resolve_home(corpus, resolve_state, new_state["focus"], context)
    base = {"cached": False, "state": previous, "effective_state": previous, "relaxed": [], "issues": {},
            "as_of": corpus.as_of, "counts": {"searched": corpus.size, "matched": 0}, "usage": [], "cost_usd": 0.0,
            "notes": [n for n in routes.fixed_notes(new_state) if n["key"] == "off_topic_note"], "summary": "",
            "matched_mls": None}
    if row is None:
        return _finish({**base, "route": "clarify", "results": [], "question": question, "select_mls": None,
                        "suggestions": buttons}, lang)
    if new_state.get("steering") or criteria.STEERING_RE.search(message):
        reply, issues, records = answers.fixed("refuse", lang), {}, []
        reply["text"] = text.render({"key": "fair_housing"}, lang)
    else:
        earlier = [t.get("content", "") for t in history or [] if t.get("role") == "user"]
        if earlier and earlier[-1].strip() == message.strip():     # the page's history already holds this message
            earlier = earlier[:-1]
        reply, issues, record = answers.ask(model_client, corpus, row, message, earlier, lang)
        records = [record]
    item = _result_item(1, row, reply["text"])
    day = row.get("page_day") or row.get("as_of")
    return _finish({**base, "route": "home_answer", "answer": reply, "issues": issues, "results": [item],
                    "question": None, "select_mls": item["mls"], "headline": reply["text"], "summary": reply["text"],
                    "data_note": text.render({"key": "listing_as_of", "day": day}, lang), "usage": records,
                    "suggestions": suggestions("home_answer", previous, [item], corpus, lang)}, lang)


# ---------------- search ---------------------------------------------------------------------------------------------

def _result_item(rank, row, reason, quote="", reason_source="columns", wishes=None):
    return {"rank": rank, **cards.facts(row), "quote": quote, "reason": reason, "reason_source": reason_source,
            "wishes_met": wishes or [], "price_changes": cards.finite(row.get("price_changes")),
            "price_vs_original": cards.finite(row.get("price_vs_original"))}


def _rows(corpus, positions):
    frame = corpus.frame
    out = []
    for pos in positions:
        row = frame.iloc[pos].to_dict()
        row["_position"] = pos
        out.append(row)
    return out


def _since(step):
    return round(time.perf_counter() - step, 4)


def _finish(out, lang):
    out["note_keys"] = [n["key"] for n in out["notes"]]
    out["notes"] = [text.render(n, lang) for n in out["notes"]]
    return out


def search(corpus, state, model_client=None, cache=None, rerank_model=llm_mod.HAIKU, allow_rerank=True,
           on_progress=None):
    """The search half of a turn (everything after the criteria call). Uses the API only on the rerank route.
    `on_progress(info)` is called just before the rerank call with what the filters found (no picks exist yet)."""
    started = time.perf_counter()
    state = carried(state)
    lang = state.get("language") or "en"
    key = ResultCache.key(state, corpus.as_of, rerank_model, allow_rerank) if cache is not None else None
    if key and (hit := cache.get(key)) is not None:
        hit.update(cached=True, usage=[], cost_usd=0.0, timings={}, seconds=round(time.perf_counter() - started, 3))
        return hit

    notes, records, issues = routes.fixed_notes(state), [], {}
    timings = {}                 # seconds of the steps that are not model calls (the calls time themselves)
    step = time.perf_counter()
    first = retrieve(corpus, state)
    if state.get("areas") and len(first.unresolved_areas) == len(state["areas"]):
        question = text.render({"key": "area_unknown", "names": ", ".join(first.unresolved_areas)}, lang)
        return _finish({"route": "clarify", "cached": False, "state": state, "effective_state": state, "results": [],
                        "question": question, "summary": "", "notes": notes, "relaxed": [], "issues": {},
                        "as_of": corpus.as_of, "counts": {"searched": corpus.size, "matched": 0},
                        "matched_mls": None, "select_mls": None, "usage": [], "cost_usd": 0.0,
                        "suggestions": [], "timings": {"filters": _since(step)},
                        "seconds": round(time.perf_counter() - started, 3)}, lang)
    if first.unresolved_areas:
        notes.append({"key": "area_partial", "names": ", ".join(first.unresolved_areas)})

    found, effective, relaxed = relax(corpus, state)
    timings["filters"] = _since(step)
    notes += [{"key": "unknown_dropped", "filter": k, "n": n} for k, n in found.unknown_dropped.items() if n]
    route = routes.search_route(effective, found.matched)
    rows = _rows(corpus, found.positions)
    results, shortlist_size, ranked, unchecked = [], 0, False, False
    wishes = ", ".join(w["text"] for w in effective.get("soft") or [])

    if route == "rerank" and not allow_rerank:
        notes.append({"key": "soft_unchecked", "wishes": wishes})
        route, unchecked = "filters_only", True
    if route == "rerank":
        query = [w["text"] for w in effective["soft"]] + [t for w in effective["soft"] for t in w["terms"]]
        step = time.perf_counter()
        scores = corpus.bm25.scores(query, found.positions)
        timings["bm25"] = _since(step)
        if max(scores.values(), default=0.0) <= 0.0:
            notes.append({"key": "soft_dropped", "n": found.matched, "wishes": wishes})
            relaxed.append({"key": "relax_soft"})
            route = "filters_only"
        else:
            order = sorted(range(len(rows)), key=lambda i: (-scores[rows[i]["_position"]], i))[:SHORTLIST_SIZE]
            shortlist = [rows[i] for i in order]
            shortlist_size = len(shortlist)
            if model_client is None:
                raise RuntimeError("the rerank route needs a model client")
            if on_progress is not None:
                on_progress({"state": state, "matched": found.matched, "searched": corpus.size,
                             "shortlist": shortlist_size, "wishes": wishes})
            picks, record = rerank(model_client, effective, [corpus.cards[r["_position"]] for r in shortlist],
                                   model=rerank_model)
            records.append(record)
            step = time.perf_counter()
            verified, issues = verify(picks, shortlist, found.positions, effective)
            timings["verify"] = _since(step)
            results = [_result_item(i, p["row"], p["reason"], p["quote"], p["reason_source"], p["wishes_met"])
                       for i, p in enumerate(verified, start=1)]
            ranked = bool(results)
            if not results:
                notes.append({"key": "no_clear_match"})
                results = [_result_item(i, r, cards.column_reason(r, effective))
                           for i, r in enumerate(shortlist[:MAX_PICKS], start=1)]

    if route == "filters_only":
        results = [_result_item(i, r, cards.column_reason(r, effective)) for i, r in enumerate(rows[:MAX_PICKS], 1)]
    elif route == "few_matches":
        notes.append({"key": "few_unchecked", "n": found.matched, "wishes": wishes})
        results = [_result_item(i, r, cards.column_reason(r, effective)) for i, r in enumerate(rows, 1)]
    real_relax = [r for r in relaxed if r["key"] != "relax_soft"]
    if real_relax and route != "no_match":
        notes.insert(0, {"key": "widened", "steps": real_relax})

    searched = text.render({"key": "searched", "n": corpus.size, "as_of": corpus.as_of}, lang)
    if route == "no_match":
        tail = text.render({"key": "none_match", "widened": bool(real_relax)}, lang)
    elif ranked:
        tail = text.render({"key": "ranked", "matched": found.matched, "shown": len(results), "wishes": wishes,
                            "filtered": found.matched < corpus.size}, lang)
    else:
        tail = text.render({"key": "matches", "matched": found.matched, "shown": len(results),
                            "widened": bool(real_relax), "newest": route == "filters_only",
                            "unchecked": unchecked}, lang)
    out = {"route": route, "cached": False, "state": state, "effective_state": effective, "results": results,
           "question": None, "summary": f"{searched} {tail}", "headline": tail, "data_note": searched, "notes": notes,
           "relaxed": [text.render(r, lang) for r in relaxed], "issues": issues, "as_of": corpus.as_of,
           "counts": {"searched": corpus.size, "with_text": corpus.stats.get("with_text"), "matched": found.matched,
                      "shortlist": shortlist_size, "unknown_dropped": found.unknown_dropped},
           "matched_mls": [r["mls"] for r in rows[:MAX_MAP]], "select_mls": None,
           "ranked_mls": [r["mls"] for r in results] if ranked else None,
           "suggestions": suggestions(route, effective if route != "no_match" else state, results, corpus, lang),
           "usage": records, "cost_usd": round(sum(r["usd"] for r in records), 6), "timings": timings,
           "seconds": round(time.perf_counter() - started, 3)}
    _finish(out, lang)
    if key:
        cache.put(key, {**out, "usage": [], "cost_usd": 0.0})
    return out


# ---------------- turns ----------------------------------------------------------------------------------------------

def progress_event(info, previous, lang):
    """What the page may show while the rerank runs (D47): the filters and counts, and a sentence written in code.
    Built only from the state and the filters' counts, never from the rerank."""
    return {"state": info["state"], "chips": chips(info["state"], lang), "changes": changes(previous, info["state"], lang),
            "counts": {"matched": info["matched"], "searched": info["searched"], "checking": info["shortlist"]},
            "headline": text.render({"key": "checking", "matched": info["matched"], "shortlist": info["shortlist"],
                                     "wishes": info["wishes"]}, lang),
            "language": lang}


def _progress(on_progress, previous, lang):
    if on_progress is None:
        return None
    return lambda info: on_progress(progress_event(info, previous, lang))


def _decorate(out, previous, lang):
    out["chips"] = chips(out["state"], lang)
    out["changes"] = changes(previous, out["state"], lang)
    out["language"] = lang
    out.setdefault("suggestions", [])
    out.setdefault("matched_mls", None)
    out.setdefault("ranked_mls", None)
    out.setdefault("select_mls", None)
    out.setdefault("timings", {})
    return out


def off_topic_turn(corpus, previous, lang="en", guard_reason="model", started=None):
    """The fixed off-topic reply: no search, the search state left as it was (D37)."""
    out = {"route": "off_topic", "guard": guard_reason, "cached": False, "state": previous, "effective_state": previous,
           "results": [], "question": text.render({"key": "off_topic"}, lang), "summary": "", "notes": [],
           "relaxed": [], "issues": {}, "as_of": corpus.as_of, "counts": {"searched": 0, "matched": 0}, "usage": [],
           "cost_usd": 0.0, "suggestions": suggestions("off_topic", previous, [], corpus, lang)}
    if started is not None:
        out["seconds"] = round(time.perf_counter() - started, 3)
    return _finish(out, lang)


def run_turn(corpus, model_client, message, state=None, history=None, context=None, cache=None,
             rerank_model=llm_mod.HAIKU, allow_rerank=True, allow_answers=True, on_progress=None):
    """A typed message: the code guard, then one criteria call, then the route the new state calls for. A message the
    guard catches (prompt injection, "write me a poem") gets the off-topic reply with no model call at all.
    `allow_answers` False: a question about one home gets its fact sheet instead of an answer (D41).
    `on_progress`: see the module docstring (rerank route only)."""
    started = time.perf_counter()
    previous = carried(criteria.normalise(state or {}))
    blocked = guard.screen(message)
    if blocked:
        lang = previous.get("language") or "en"
        out = _decorate(off_topic_turn(corpus, previous, lang, blocked, started), previous, lang)
        _log(model_client, out)
        return out
    new_state, record = criteria.extract(model_client, message, previous, history,
                                         selected=bool((context or {}).get("selected_mls")))
    lang = new_state.get("language") or "en"
    pre = routes.pre_search_route(new_state, previous)
    if pre == "home_answer" and not allow_answers:
        pre = "one_home"
    kept = carried(new_state)
    base = {"cached": False, "state": kept, "effective_state": new_state, "results": [], "question": None,
            "summary": "", "notes": [], "relaxed": [], "issues": {}, "as_of": corpus.as_of,
            "counts": {"searched": corpus.size, "matched": 0}, "usage": [], "cost_usd": 0.0}
    if pre == "off_topic":
        out = off_topic_turn(corpus, previous, lang)
    elif pre == "command":
        out = _finish({**base, "route": "command", "command": new_state["command"], "state": previous}, lang)
    elif pre == "one_home":
        home = one_home(corpus, new_state, new_state["focus"], context)
        home["notes"] = [n for n in routes.fixed_notes(new_state) if n["key"] == "off_topic_note"]
        out = _finish(home, lang)
    elif pre == "home_answer":
        out = home_answer(corpus, model_client, message, previous, new_state, history, context)
    elif pre == "market_stats":
        answer = stats.compute(corpus, new_state)
        route = "market_stats" if not answer["question"] else "clarify"
        # the question's own filters were used for the figures; the search the visitor built stays as it was
        out = {**base, "route": route, "state": previous, "stats": answer["stats"], "question": answer["question"],
               "summary": answer["summary"], "notes": answer["notes"] + routes.fixed_notes(new_state),
               "counts": {"searched": 0 if corpus.sold is None else len(corpus.sold), "matched": 0},
               "suggestions": suggestions(route, previous, [], corpus, lang) if route == "market_stats" else []}
        _finish(out, lang)
    elif pre:
        question = None
        if pre == "clarify":
            question = new_state.get("clarify") or text.render({"key": "clarify_default"}, lang)
        out = _finish({**base, "route": pre, "question": question, "notes": routes.fixed_notes(new_state),
                       "suggestions": suggestions(pre, kept, [], corpus, lang)}, lang)
    else:
        out = search(corpus, new_state, model_client, cache, rerank_model, allow_rerank,
                     on_progress=_progress(on_progress, previous, lang))
        if new_state.get("off_topic"):      # a mixed message: search() drops per-turn fields (and caches without them)
            out["notes"] = [*out["notes"], text.render({"key": "off_topic_note"}, lang)]
            out["note_keys"] = [*out.get("note_keys", []), "off_topic_note"]
    record["route"] = out["route"]
    out["usage"] = [record, *out["usage"]]
    out["cost_usd"] = round(sum(r["usd"] for r in out["usage"]), 6)
    out["seconds"] = round(time.perf_counter() - started, 3)
    _decorate(out, previous, lang)
    _log(model_client, out)
    return out


def run_action(corpus, state, action, reference_price=None, model_client=None, cache=None,
               rerank_model=llm_mod.HAIKU, allow_rerank=True, context=None, on_progress=None):
    """A button: the state changes in code (no criteria call). Searches again; reranks only if the route needs it and
    ranking is allowed. {"type": "focus", "mls"|"rank"} answers about one home."""
    previous = carried(criteria.normalise(state or {}))
    lang = previous.get("language") or "en"
    if (action or {}).get("type") == "focus":
        focus = {"mls": action["mls"]} if action.get("mls") else {"kind": "shown_rank", "rank": action.get("rank", 1)}
        out = _finish(one_home(corpus, previous, focus, context), lang)
    else:
        reference = reference_price or (action or {}).get("reference_price")
        new_state = criteria.apply_action(previous, action, reference)
        out = search(corpus, new_state, model_client, cache, rerank_model, allow_rerank,
                     on_progress=_progress(on_progress, previous, lang))
    out["action"] = action
    out["route_after_action"] = out["route"]
    out["route"] = "ui_action" if not out["usage"] else out["route"]
    out.setdefault("seconds", 0.0)
    _decorate(out, previous, lang)
    _log(model_client, out)
    return out


def _log(model_client, out):
    log = getattr(model_client, "log_turn", None)
    if callable(log):
        log(out)
