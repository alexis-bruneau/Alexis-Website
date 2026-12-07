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

`map` ("active", the default, or "sold", D48) says which map the turn serves and must match the corpus it is given.
Routes, relaxing, ranking, verification and progress are the same on both; the sold map has its own state fields,
filters (retrieve), cards, sentences, chips, buttons and one-home picks. Its results carry the sale (sold_price,
sold_date, list_price_at_sale, diff_vs_ask, diff_vs_original) in place of the asking price.

A drawn area (D59): the state key "drawn_area" (a shape on the map) replaces named areas in the filters and the market
figures. `drawn` on run_turn / run_action is a shape drawn with this turn: it wins over a place named with it, and the
answer says so. The shape is carried between turns in code (criteria.carry_drawn); no prompt holds it. A result that used it has
"drawn_vertices" (for the telemetry), and an answer that could place none of the names it was given has
"draw_offer": what the page sends back, with the shape, to search it instead ({"state"}, or {"question"} for market
figures). When at least one name was found the answer searches it, notes the others, and offers no drawing.

`on_progress` (D47, optional on run_turn, run_action and search): called once, after the criteria call and the filters
and just before the rerank call, with `progress_event`'s dict (state, chips, changes, counts, a "Checking N homes"
headline written in code). Never on another route or a cache hit, and nothing from the rerank goes into it: the page
can show the filters while the slow call runs, never an unverified pick or quote.
"""
import copy
import json
import time
from collections import OrderedDict
from datetime import date

import pandas as pd

from redfin.search import answer as answers, cards, criteria, guard, llm as llm_mod, route as routes, stats, text
from redfin.search.criteria import carried, has_anchor
from redfin.search.percent import has_diff
from redfin.search.relax import relax
from redfin.search.rerank import SHORTLIST_SIZE, rerank
from redfin.search.retrieve import fold, retrieve, sold_window
from redfin.search.verify import MAX_PICKS, verify

MAX_MAP = 3000


class ResultCache:
    def __init__(self, size=256):
        self.size, self._data = size, OrderedDict()

    @staticmethod
    def key(state, as_of, model, allow_rerank=True, map="active"):
        extra = {} if map == "active" else {"p": map}
        return json.dumps({"s": state, "a": as_of, "m": model, "r": allow_rerank, **extra}, sort_keys=True)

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


def _check_map(corpus, map):
    """The map the caller asked for must be the corpus's: a sold turn never runs over homes for sale, or the reverse."""
    if map not in criteria.MAPS or map != corpus.map:
        raise ValueError(f"map {map!r} does not match the {corpus.map!r} corpus")


def _key(name, map):
    """The text.render key of a sentence that differs on the sold map."""
    return f"{name}_sold" if map == "sold" else name


# ---------------- the "Searching" strip ------------------------------------------------------------------------------

VS_ASK_LABELS = {"over": ("Over asking", "Plus cher que demandé"), "under": ("Under asking", "Moins cher que demandé"),
                 "at": ("At asking", "Au prix demandé")}


def _period_label(state, lang):
    """The sold period as a chip: "Last 6 months", "Sold in 2025", "Since Jun 1, 2025"; None without a period."""
    fr = lang == "fr"
    months, after, before = state.get("sold_within_months"), state.get("sold_after"), state.get("sold_before")
    if months:
        if fr:
            return f"{months} derniers mois" if months > 1 else "Dernier mois"
        return f"Last {months} months" if months > 1 else "Last month"
    if after and before:
        if after[:4] == before[:4] and after[5:] == "01-01" and before[5:] == "12-31":
            return f"Vendues en {after[:4]}" if fr else f"Sold in {after[:4]}"
        return f"{text.day(after, lang)} – {text.day(before, lang)}"
    if after:
        return f"Depuis le {text.day(after, lang)}" if fr else f"Since {text.day(after, lang)}"
    if before:
        return f"Jusqu'au {text.day(before, lang)}" if fr else f"Up to {text.day(before, lang)}"
    return None


def chips(state, lang="en", map="active"):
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
    sold = map == "sold"
    if sold:
        period = _period_label(state, lang)
        if period:
            add("sold_dates", period)
        if state.get("sold_vs_ask"):
            add("sold_vs_ask", VS_ASK_LABELS[state["sold_vs_ask"]][fr])
    if has_diff(state):                        # the size AND the basis: "≥10% under final ask"
        add("diff_pct", text.diff_chip(state, map, lang))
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
    if state.get("drawn_area"):
        add("drawn_area", "Zone dessinée" if fr else "Drawn area")
    if state.get("max_dom") is not None:
        words = ("jours pour vendre", "days to sell") if sold else ("jours", "days listed")
        add("max_dom", f"≤ {state['max_dom']} {words[0] if fr else words[1]}")
    if state.get("price_cut") is True:
        if sold:
            add("price_cut", "▼ Sous le prix initial" if fr else "▼ Below original ask")
        else:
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


def changes(previous, new, lang="en", map="active"):
    before = {c["label"] for c in chips(previous or criteria.empty_state(), lang, map)}
    after = [c["label"] for c in chips(new, lang, map)]
    return {"added": [label for label in after if label not in before],
            "removed": sorted(before - set(after))}


# ---------------- suggestions (buttons) ------------------------------------------------------------------------------

def _labels(lang, map="active"):
    fr = lang == "fr"
    sold = {
        "over": "Seulement plus cher que demandé" if fr else "Only sold over asking",
        "recent": "6 derniers mois" if fr else "Last 6 months",
        "homes_like": "Propriétés vendues semblables" if fr else "Sold homes like this",
    } if map == "sold" else {}
    return {**{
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
    }, **sold}


def suggestions(route, state, results, corpus, lang="en"):
    sold = corpus.map == "sold"
    L = _labels(lang, corpus.map)
    recent = {"label": L.get("recent"), "action": {"type": "set", "values": {"sold_within_months": 6}}}
    if route in ("filters_only", "few_matches", "rerank") and results:
        out = [{"label": L["first"], "action": {"type": "focus", "mls": results[0]["mls"]}}]
        # "only over asking" / "only price cuts" would replace or contradict a percentage: not offered beside one
        if sold:
            if not state.get("sold_vs_ask") and not has_diff(state):
                out.append({"label": L["over"], "action": {"type": "set", "values": {"sold_vs_ask": "over"}}})
            if _period_label(state, lang) is None:
                out.append(recent)
        elif not state.get("price_cut") and not has_diff(state):
            out.append({"label": L["cuts"], "action": {"type": "set", "values": {"price_cut": True}}})
        top = max(r["sold_price" if sold else "list_price"] or 0 for r in results)
        out.append({"label": L["cheaper"], "action": {"type": "cheaper", "reference_price": top}})
        return out
    if route == "no_match":
        options = []
        for chip in chips(state, lang, corpus.map):
            if chip["key"] in ("soft",):
                continue
            trial = criteria.apply_action(state, {"type": "remove", "key": chip["key"]}, map=corpus.map)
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
                   recent if sold else {"label": L["rail"], "action": {"type": "set", "values": {"max_rail_km": 1.0}}}]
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
    sold = corpus.map == "sold"
    picks = (("cheapest", "most_expensive", "most_recent", "longest_listed", "biggest_drop_from_ask") if sold else
             ("cheapest", "most_expensive", "newest", "longest_listed"))
    if kind in picks:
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
        if kind == "most_recent":
            values = (sub["sold_date"] - pd.Timestamp("2000-01-01")).dt.days.astype("float64")
        elif kind == "biggest_drop_from_ask":
            # after a percentage search "the biggest drop" is measured the same way: that basis, in percent
            column = f"diff_pct_{base['diff_basis']}" if has_diff(base) else "diff_last"
            values = sub[column].astype("float64")
            values = values.where(values < 0)          # only a home that sold below its asking price has a drop
        else:
            price = "price" if sold else "list_price"
            column = price if kind in ("cheapest", "most_expensive") else "days_on_market"
            values = sub[column].astype("float64")
        if values.isna().all():
            return None, not_found, []
        lowest = ("cheapest", "newest", "biggest_drop_from_ask")
        pick = values.idxmin() if kind in lowest else values.idxmax()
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
            labels = list(top["address"])
            if sold:           # the same home can have sold twice: the date tells them apart
                labels = [f"{a} ({cards.sold_day(r)})" for a, r in zip(labels, top.to_dict("records"))]
            buttons = [{"label": a, "action": {"type": "focus", "mls": str(mls)}}
                       for a, mls in zip(labels, top["mls"])]
            return None, text.render({"key": "home_ambiguous", "names": ", ".join(top["address"])}, lang), buttons
    return None, not_found, []


def home_details(row, lang="en", state=None):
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
    # a search on the last change also says what that change was
    if state and has_diff(state) and state["diff_basis"] == "last" and (c := cards.price_change(row, "last")):
        size, up = f"{text.money(abs(c['amount']), lang)} ({text.percent(abs(c['pct']), lang, 1)})", c["amount"] > 0
        history += (f" ; au dernier changement, {'hausse' if up else 'baisse'} de {size}" if fr else
                    f"; the last change was {size} {'up' if up else 'down'}")
    beds, baths = f(row.get("beds")), f(row.get("baths"))
    ptype = cards.property_label(row)
    if fr:
        listed = f"En vente depuis {dom:.0f} jours." if dom is not None else ""
        body = f"{beds or 0:g} ch., {baths or 0:g} sdb, {ptype}."
    else:
        listed = f"Listed {dom:.0f} day{'s' if dom != 1 else ''} ago." if dom is not None else ""
        body = f"{beds or 0:g} bed, {baths or 0:g} bath {ptype.lower()}."
    sentence = " ".join(p for p in (f"{text.money(price, lang)}, {history}.", listed, body) if p)
    return {"sentence": sentence, "facts": _home_facts(row, lang), "as_of": row.get("page_day") or row.get("as_of")}


def home_details_sold(row, lang="en", state=None):
    """home_details for a sold home: the sale first (price, date, asking price, days to sell), then the same facts."""
    fr = lang == "fr"
    f = cards.finite
    price, diff = f(row.get("price")), f(row.get("diff_last"))
    asking, original = cards.asking_at_sale(row), f(row.get("diff_original"))
    first = None if original is None or price is None else price - original
    dom = f(row.get("days_on_market"))
    day = cards.iso_day(row.get("sold_date"))
    unknown = "non indiqué" if fr else "not stated"
    money = (lambda v: text.money(v, lang) if v is not None else unknown)
    when = (f" le {text.day(day, lang)}" if fr else f" on {text.day(day, lang)}") if day else ""
    if diff is None:
        against = ""
    elif diff == 0:
        against = ", au prix demandé" if fr else ", at the asking price"
    elif fr:
        against = f", soit {money(abs(diff))} {'de plus' if diff > 0 else 'de moins'} que le prix demandé de {money(asking)}"
    else:
        against = f", {money(abs(diff))} {'over' if diff > 0 else 'under'} the asking price of {money(asking)}"
    # after a percentage search: that percentage, against the basis asked about
    asked = state["diff_basis"] if state and has_diff(state) else None
    change = cards.price_change(row, asked, "sold") if asked else None
    if change:
        pct = text.percent(abs(change["pct"]), lang, 1)
        if asked == "last":
            against += f" ({pct})" if diff else ""
        else:
            size = f"{money(abs(change['amount']))} ({pct})"
            if change["amount"]:
                way = ("de plus" if change["amount"] > 0 else "de moins") if fr else (
                    "over" if change["amount"] > 0 else "under")
                against += (f" ; {size} {way} que le premier prix demandé de {money(first)}" if fr else
                            f"; {size} {way} the first asking price of {money(first)}")
            else:
                against += (f" ; au premier prix demandé de {money(first)}" if fr else
                            f"; at the first asking price of {money(first)}")
    head = f"{'Vendue' if fr else 'Sold for'} {money(price)}{when}{against}."
    beds, baths = f(row.get("beds")), f(row.get("baths"))
    ptype = cards.property_label(row)
    if fr:
        took = f"Vendue en {dom:.0f} jours." if dom is not None else ""
        body = f"{beds or 0:g} ch., {baths or 0:g} sdb, {ptype}."
    else:
        took = f"It took {dom:.0f} day{'s' if dom != 1 else ''} to sell." if dom is not None else ""
        body = f"{beds or 0:g} bed, {baths or 0:g} bath {ptype.lower()}."
    labels = (("Prix de vente", "Date de vente", "Prix demandé", "Premier prix demandé", "Jours pour vendre") if fr else
              ("Sold price", "Sold date", "Asking price at sale", "First asking price", "Days to sell"))
    values = (money(price), text.day(day, lang) if day else unknown, money(asking), money(first),
              f"{dom:.0f}" if dom is not None else unknown)
    return {"sentence": " ".join(p for p in (head, took, body) if p),
            "facts": [{"label": a, "value": b} for a, b in zip(labels, values)] + _home_facts(row, lang),
            "as_of": day}


def _home_facts(row, lang="en"):
    """The facts about the home itself (tax, fee, garage...), the same on both maps."""
    fr = lang == "fr"
    f = cards.finite
    tri = {True: "oui" if fr else "yes", False: "non" if fr else "no"}
    unknown = "non indiqué" if fr else "not stated"
    km = (lambda v: f"{f(v):.1f} km" if f(v) is not None else unknown)
    num = (lambda v: f"{f(v):.0f}" if f(v) is not None else unknown)
    labels = (("Impôt foncier", "Frais de copropriété", "Garage", "Sous-sol", "Stationnement", "Indice de marche",
               "Indice de transport", "Gare la plus proche", "Quartier", "Piscine") if fr else
              ("Property tax", "Condo fee", "Garage", "Basement", "Parking", "Walk score", "Transit score",
               "Nearest rail station", "Neighbourhood", "Pool"))
    kind = cards.pool_kind(row)
    pool = cards.POOL_LABELS[kind][fr] if kind else tri.get(row.get("pool"), unknown)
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
        (labels[9], pool),
        (labels[5], num(row.get("walk_score"))),
        (labels[6], num(row.get("transit_score"))),
        (labels[7], km(row.get("nearest_rail_km"))),
        (labels[8], row.get("neighbourhood_name") or unknown),
    ]
    return [{"label": a, "value": b} for a, b in facts]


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
    details = (home_details_sold if corpus.map == "sold" else home_details)(row, lang, kept)
    item = _result_item(1, row, details["sentence"], map=corpus.map, state=kept)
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
    item = _result_item(1, row, reply["text"], map=corpus.map, state=previous)
    day = row.get("page_day") or row.get("as_of")
    if corpus.map == "sold":
        day = cards.iso_day(row.get("sold_date")) or day
    return _finish({**base, "route": "home_answer", "answer": reply, "issues": issues, "results": [item],
                    "question": None, "select_mls": item["mls"], "headline": reply["text"], "summary": reply["text"],
                    "data_note": text.render({"key": _key("listing_as_of", corpus.map), "day": day}, lang),
                    "usage": records,
                    "suggestions": suggestions("home_answer", previous, [item], corpus, lang)}, lang)


# ---------------- search ---------------------------------------------------------------------------------------------

def _result_item(rank, row, reason, quote="", reason_source="columns", wishes=None, map="active", state=None):
    shared = {"quote": quote, "reason": reason, "reason_source": reason_source, "wishes_met": wishes or []}
    if state and has_diff(state):       # the card shows the dollars and percent of the basis asked about
        shared["change"] = cards.price_change(row, state["diff_basis"], map)
    if state and state.get("pool") is True:        # the card says whose pool it is (D60)
        shared["pool_kind"] = cards.pool_kind(row)
    if map == "sold":
        return {"rank": rank, **cards.facts_sold(row), **shared}
    return {"rank": rank, **cards.facts(row), **shared, "price_changes": cards.finite(row.get("price_changes")),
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


def _gap_note(corpus, state, lang):
    """A sold search over a period with months that were never (or barely) collected says so: a home sold then is not
    in the data, so "nothing" does not mean nothing sold. Only when the search names a period."""
    start, end = sold_window(state, corpus.as_of)
    if not (start or end) or corpus.sold is None or corpus.sold.empty:
        return None
    last = date.fromisoformat(corpus.as_of)
    end = min(date.fromisoformat(end), last) if end else last
    start = date.fromisoformat(start) if start else None
    if start and start > end:
        return None
    gaps = stats.coverage_gaps(corpus.sold, start, end)
    if not gaps:
        return None
    return {"key": "search_gaps", "ranges": stats.month_ranges(gaps, lang), "single": len(gaps) == 1}


def _finish(out, lang):
    out["note_keys"] = [n["key"] for n in out["notes"]]
    out["notes"] = [text.render(n, lang) for n in out["notes"]]
    return out


def search(corpus, state, model_client=None, cache=None, rerank_model=llm_mod.HAIKU, allow_rerank=True,
           on_progress=None, map="active"):
    """The search half of a turn (everything after the criteria call). Uses the API only on the rerank route.
    `on_progress(info)` is called just before the rerank call with what the filters found (no picks exist yet)."""
    started = time.perf_counter()
    _check_map(corpus, map)
    state = carried(state)
    lang = state.get("language") or "en"
    reason_of = cards.column_reason_sold if map == "sold" else cards.column_reason

    def item(rank, row, reason, *rest):
        return _result_item(rank, row, reason, *rest, map=map, state=state)

    key = ResultCache.key(state, corpus.as_of, rerank_model, allow_rerank, map) if cache is not None else None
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
                        "draw_offer": {"state": state},
                        "suggestions": [], "timings": {"filters": _since(step)},
                        "seconds": round(time.perf_counter() - started, 3)}, lang)
    if first.unresolved_areas:
        notes.append({"key": "area_partial", "names": ", ".join(first.unresolved_areas)})

    found, effective, relaxed = relax(corpus, state)
    timings["filters"] = _since(step)
    notes += [{"key": "unknown_dropped", "filter": k, "n": n} for k, n in found.unknown_dropped.items() if n]
    if map == "sold" and (gap := _gap_note(corpus, effective, lang)):
        notes.append(gap)
    route = routes.search_route(effective, found.matched)
    if effective.get("pool") is True and found.matched:       # a pool search matches both kinds: say which (D60)
        private = int(sum(v is not None and v == v and bool(v) for v in corpus.frame["pool"].iloc[found.positions]))
        notes.append({"key": "pool_kinds", "private": private, "shared": found.matched - private})
    # row dicts are built only for the homes read (the shortlist, the results): a sold search can match 10,000+
    positions = found.positions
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
            notes.append({"key": _key("soft_dropped", map), "n": found.matched, "wishes": wishes})
            relaxed.append({"key": "relax_soft"})
            route = "filters_only"
        else:
            order = sorted(range(len(positions)), key=lambda i: (-scores[positions[i]], i))[:SHORTLIST_SIZE]
            shortlist = _rows(corpus, [positions[i] for i in order])
            shortlist_size = len(shortlist)
            if model_client is None:
                raise RuntimeError("the rerank route needs a model client")
            if on_progress is not None:
                on_progress({"state": state, "matched": found.matched, "searched": corpus.size,
                             "shortlist": shortlist_size, "wishes": wishes})
            picks, record = rerank(model_client, effective, [corpus.cards[r["_position"]] for r in shortlist],
                                   model=rerank_model, map=map)
            records.append(record)
            step = time.perf_counter()
            verified, issues = verify(picks, shortlist, found.positions, effective, column_reason=reason_of)
            timings["verify"] = _since(step)
            results = [item(i, p["row"], p["reason"], p["quote"], p["reason_source"], p["wishes_met"])
                       for i, p in enumerate(verified, start=1)]
            ranked = bool(results)
            if not results:
                notes.append({"key": "no_clear_match"})
                results = [item(i, r, reason_of(r, effective))
                           for i, r in enumerate(shortlist[:MAX_PICKS], start=1)]

    if route == "filters_only":
        results = [item(i, r, reason_of(r, effective))
                   for i, r in enumerate(_rows(corpus, positions[:MAX_PICKS]), 1)]
    elif route == "few_matches":
        notes.append({"key": _key("few_unchecked", map), "n": found.matched, "wishes": wishes})
        results = [item(i, r, reason_of(r, effective)) for i, r in enumerate(_rows(corpus, positions), 1)]
    real_relax = [r for r in relaxed if r["key"] != "relax_soft"]
    if real_relax and route != "no_match":
        notes.insert(0, {"key": "widened", "steps": real_relax})

    # more sales than the map can hold (the sold corpus is far larger than the active one): say which ones it shows
    if map == "sold" and not ranked and found.matched > MAX_MAP:
        notes.append({"key": "map_capped", "n": MAX_MAP})
    searched = text.render({"key": _key("searched", map), "n": corpus.size, "as_of": corpus.as_of}, lang)
    if route == "no_match":
        tail = text.render({"key": _key("none_match", map), "widened": bool(real_relax)}, lang)
    elif ranked:
        tail = text.render({"key": _key("ranked", map), "matched": found.matched, "shown": len(results),
                            "wishes": wishes, "filtered": found.matched < corpus.size}, lang)
    else:
        tail = text.render({"key": _key("matches", map), "matched": found.matched, "shown": len(results),
                            "widened": bool(real_relax), "newest": route == "filters_only",
                            "unchecked": unchecked}, lang)
    out = {"route": route, "cached": False, "state": state, "effective_state": effective, "results": results,
           "question": None, "summary": f"{searched} {tail}", "headline": tail, "data_note": searched, "notes": notes,
           "relaxed": [text.render(r, lang) for r in relaxed], "issues": issues, "as_of": corpus.as_of,
           "counts": {"searched": corpus.size, "with_text": corpus.stats.get("with_text"), "matched": found.matched,
                      "shortlist": shortlist_size, "unknown_dropped": found.unknown_dropped},
           "matched_mls": corpus.frame["mls"].iloc[positions[:MAX_MAP]].tolist(), "select_mls": None,
           "ranked_mls": [r["mls"] for r in results] if ranked else None,
           "suggestions": suggestions(route, effective if route != "no_match" else state, results, corpus, lang),
           "usage": records, "cost_usd": round(sum(r["usd"] for r in records), 6), "timings": timings,
           "seconds": round(time.perf_counter() - started, 3)}
    _used_shape(out, state)
    _finish(out, lang)
    if key:
        cache.put(key, {**out, "usage": [], "cost_usd": 0.0})
    return out


# ---------------- turns ----------------------------------------------------------------------------------------------

def progress_event(info, previous, lang, map="active"):
    """What the page may show while the rerank runs (D47): the filters and counts, and a sentence written in code.
    Built only from the state and the filters' counts, never from the rerank."""
    return {"state": info["state"], "chips": chips(info["state"], lang, map),
            "changes": changes(previous, info["state"], lang, map),
            "counts": {"matched": info["matched"], "searched": info["searched"], "checking": info["shortlist"]},
            "headline": text.render({"key": _key("checking", map), "matched": info["matched"],
                                     "shortlist": info["shortlist"], "wishes": info["wishes"]}, lang),
            "language": lang}


def _progress(on_progress, previous, lang, map="active"):
    if on_progress is None:
        return None
    return lambda info: on_progress(progress_event(info, previous, lang, map))


def _decorate(out, previous, lang, map="active"):
    out["chips"] = chips(out["state"], lang, map)
    out["changes"] = changes(previous, out["state"], lang, map)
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
           "results": [], "question": text.render({"key": _key("off_topic", corpus.map)}, lang), "summary": "",
           "notes": [],
           "relaxed": [], "issues": {}, "as_of": corpus.as_of, "counts": {"searched": 0, "matched": 0}, "usage": [],
           "cost_usd": 0.0, "suggestions": suggestions("off_topic", previous, [], corpus, lang)}
    if started is not None:
        out["seconds"] = round(time.perf_counter() - started, 3)
    return _finish(out, lang)


def market(corpus, question, previous, lang):
    """The sold figures a question asks for, as a turn's result. `question` holds the question's own filters; the search
    the visitor built (`previous`) stays as it was."""
    answer = stats.compute(corpus, question)
    route = "market_stats" if not answer["question"] else "clarify"
    out = {"cached": False, "state": previous, "effective_state": question, "results": [], "relaxed": [], "issues": {},
           "as_of": corpus.as_of, "usage": [], "cost_usd": 0.0, "route": route, "stats": answer["stats"],
           "question": answer["question"], "summary": answer["summary"],
           "notes": answer["notes"] + routes.fixed_notes(question),
           "counts": {"searched": 0 if corpus.sold is None else len(corpus.sold), "matched": 0},
           "suggestions": suggestions(route, previous, [], corpus, lang) if route == "market_stats" else []}
    # no place it named could be found: the same question can be asked of a drawn shape instead. Only then: when one of
    # its places was found, the figures are already about an area the chat knows, so drawing is not offered
    if question.get("areas") and answer["stats"] is None and answer["question"]:
        out["draw_offer"] = {"question": question}
    _used_shape(out, question)
    return _finish(out, lang)


def _used_shape(out, state):
    """"drawn_vertices" on a result that used a drawn area (for the telemetry: the count, never the points)."""
    if state.get("drawn_area"):
        out["drawn_vertices"] = len(state["drawn_area"])


def _say_replaced(out, replaced, lang):
    """One line when the drawn area won over a place the visitor had named."""
    if replaced and out["route"] not in ("off_topic", "command"):
        note = text.render({"key": "drawn_wins", "names": ", ".join(dict.fromkeys(replaced))}, lang)
        out["notes"] = [note, *out["notes"]]
        out["note_keys"] = ["drawn_wins", *out.get("note_keys", [])]


def run_turn(corpus, model_client, message, state=None, history=None, context=None, cache=None,
             rerank_model=llm_mod.HAIKU, allow_rerank=True, allow_answers=True, on_progress=None, map="active",
             drawn=None):
    """A typed message: the code guard, then one criteria call, then the route the new state calls for. A message the
    guard catches (prompt injection, "write me a poem") gets the off-topic reply with no model call at all.
    `allow_answers` False: a question about one home gets its fact sheet instead of an answer (D41).
    `on_progress`: see the module docstring (rerank route only)."""
    started = time.perf_counter()
    _check_map(corpus, map)
    previous = carried(criteria.normalise(state or {}, map))
    replaced = []
    if drawn is not None:                      # a shape drawn since the last turn: it is the area from here on
        previous, replaced = criteria.with_drawn(previous, drawn)
    blocked = guard.screen(message)
    if blocked:
        lang = previous.get("language") or "en"
        out = _decorate(off_topic_turn(corpus, previous, lang, blocked, started), previous, lang, map)
        _log(model_client, out)
        return out
    new_state, record = criteria.extract(model_client, message, previous, history,
                                         selected=bool((context or {}).get("selected_mls")), map=map,
                                         as_of=corpus.as_of)
    lang = new_state.get("language") or "en"
    pre = routes.pre_search_route(new_state, previous)     # on what the model read, before the shape is carried
    new_state, named = criteria.carry_drawn(new_state, previous, message, history, fresh=drawn is not None)
    replaced += named
    if pre == "clarify" and has_anchor(new_state):
        pre = None                             # a drawn area alone is enough to search on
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
        # "can I visit it?" about a sold home gets its fact sheet and the note that it has sold (sold map only)
        home["notes"] = [n for n in routes.fixed_notes(new_state)
                         if n["key"] == "off_topic_note" or n.get("topic") == "sold_unavailable"]
        out = _finish(home, lang)
    elif pre == "home_answer":
        out = home_answer(corpus, model_client, message, previous, new_state, history, context)
    elif pre == "market_stats":
        out = market(corpus, new_state, previous, lang)
    elif pre:
        question = None
        if pre == "clarify":
            question = new_state.get("clarify") or text.render({"key": _key("clarify_default", map)}, lang)
        out = _finish({**base, "route": pre, "question": question, "notes": routes.fixed_notes(new_state),
                       "suggestions": suggestions(pre, kept, [], corpus, lang)}, lang)
    else:
        out = search(corpus, new_state, model_client, cache, rerank_model, allow_rerank,
                     on_progress=_progress(on_progress, previous, lang, map), map=map)
        if new_state.get("off_topic"):      # a mixed message: search() drops per-turn fields (and caches without them)
            out["notes"] = [*out["notes"], text.render({"key": "off_topic_note"}, lang)]
            out["note_keys"] = [*out.get("note_keys", []), "off_topic_note"]
    if pre in ("one_home", "home_answer"):
        _used_shape(out, out["state"])
    _say_replaced(out, replaced, lang)
    record["route"] = out["route"]
    out["usage"] = [record, *out["usage"]]
    out["cost_usd"] = round(sum(r["usd"] for r in out["usage"]), 6)
    out["seconds"] = round(time.perf_counter() - started, 3)
    _decorate(out, previous, lang, map)
    _log(model_client, out)
    return out


def run_action(corpus, state, action, reference_price=None, model_client=None, cache=None,
               rerank_model=llm_mod.HAIKU, allow_rerank=True, context=None, on_progress=None, map="active",
               drawn=None):
    """A button: the state changes in code (no criteria call). Searches again; reranks only if the route needs it and
    ranking is allowed. {"type": "focus", "mls"|"rank"} answers about one home."""
    _check_map(corpus, map)
    previous = carried(criteria.normalise(state or {}, map))
    replaced = []
    if drawn is not None:
        previous, replaced = criteria.with_drawn(previous, drawn)
    lang = previous.get("language") or "en"
    kind = (action or {}).get("type")
    if kind == "draw":
        replaced += previous["areas"]
    if kind == "focus":
        focus = {"mls": action["mls"]} if action.get("mls") else {"kind": "shown_rank", "rank": action.get("rank", 1)}
        out = _finish(one_home(corpus, previous, focus, context), lang)
        _used_shape(out, out["state"])
    elif kind == "draw" and isinstance(action.get("question"), dict):
        # the market question that named a place we could not find, asked again of the drawn shape: no model call
        question = criteria.normalise(action["question"], map)
        replaced = question["areas"]
        shape, _ = criteria.with_drawn(question, action.get("points"))
        shape["market"] = question["market"] or {"metrics": ["average_price", "median_price"], "period": "this_year"}
        out = market(corpus, shape, criteria.apply_action(previous, {"type": "draw", "points": action["points"]},
                                                          map=map), lang)
    else:
        reference = reference_price or (action or {}).get("reference_price")
        new_state = criteria.apply_action(previous, action, reference, map=map)
        out = search(corpus, new_state, model_client, cache, rerank_model, allow_rerank,
                     on_progress=_progress(on_progress, previous, lang, map), map=map)
    _say_replaced(out, replaced, lang)
    out["action"] = action
    out["route_after_action"] = out["route"]
    out["route"] = "ui_action" if not out["usage"] else out["route"]
    out.setdefault("seconds", 0.0)
    _decorate(out, previous, lang, map)
    _log(model_client, out)
    return out


def _log(model_client, out):
    log = getattr(model_client, "log_turn", None)
    if callable(log):
        log(out)
