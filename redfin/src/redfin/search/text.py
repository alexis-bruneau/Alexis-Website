"""Every sentence the search shows, in English and French. Pure.

The engine, routes and statistics return notes as small dicts ({"key": ..., params}); `render(note, lang)` turns one into
text. Numbers are formatted per language ($650,000 / 650 000 $). The answer language comes from the criteria call
(state["language"]): a French question gets a French reply.
"""
from datetime import date

FR_MONTHS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre",
             "novembre", "décembre"]
EN_MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October",
             "November", "December"]


def money(value, lang="en"):
    if value is None:
        return "–"
    n = int(round(float(value)))
    return f"{n:,}".replace(",", " ") + " $" if lang == "fr" else f"${n:,}"


def short_money(value, lang="en"):
    v = float(value)
    if v >= 1e6:
        s = f"{v / 1e6:.2f}".rstrip("0").rstrip(".")
        return f"{s.replace('.', ',')} M$" if lang == "fr" else f"${s}M"
    return f"{v / 1000:.0f} k$" if lang == "fr" else f"${v / 1000:.0f}K"


def month(period_or_date, lang="en"):
    """'2026-03' / date / pandas Period -> 'March 2026' / 'mars 2026'."""
    if hasattr(period_or_date, "month") and hasattr(period_or_date, "year"):
        y, m = period_or_date.year, period_or_date.month
    else:
        y, m = (int(x) for x in str(period_or_date)[:7].split("-"))
    return f"{(FR_MONTHS if lang == 'fr' else EN_MONTHS)[m - 1]} {y}"


def day(iso, lang="en"):
    try:
        d = date.fromisoformat(str(iso)[:10])
    except ValueError:
        return str(iso)
    return f"{d.day} {FR_MONTHS[d.month - 1]} {d.year}" if lang == "fr" else f"{EN_MONTHS[d.month - 1][:3]} {d.day}, {d.year}"


def plural(n, one, many):
    return one if n == 1 else many


def _decimal(value, lang="en", decimals=None):
    s = f"{value:.{decimals}f}" if decimals is not None else f"{value:g}"
    return s.replace(".", ",") if lang == "fr" else s


def percent(value, lang="en", decimals=None):
    """"10%" / "10 %"; "2.5%" / "2,5 %". Without `decimals`, as many as the number needs."""
    return f"{_decimal(value, lang, decimals)} %" if lang == "fr" else f"{_decimal(value, lang, decimals)}%"


def diff_size(state, lang="en"):
    """The size asked for, short: "≥10%", "≤10%", "8–12%", "10%"."""
    low, high = state.get("diff_min_pct"), state.get("diff_max_pct")
    if low is not None and high is not None:
        return percent(low, lang) if low == high else f"{_decimal(low, lang)}–{percent(high, lang)}"
    return f"≥{percent(low, lang)}" if low is not None else f"≤{percent(high, lang)}"


# {(map, basis, direction): (en, fr)}: the chip of a percentage; {size} is diff_size()
DIFF_CHIPS = {
    ("sold", "last", "down"): ("{size} under final ask", "{size} sous le dernier prix demandé"),
    ("sold", "last", "up"): ("{size} over final ask", "{size} au-dessus du dernier prix demandé"),
    ("sold", "last", None): ("{size} from final ask", "{size} d'écart avec le dernier prix demandé"),
    ("sold", "original", "down"): ("{size} under first ask", "{size} sous le premier prix demandé"),
    ("sold", "original", "up"): ("{size} over first ask", "{size} au-dessus du premier prix demandé"),
    ("sold", "original", None): ("{size} from first ask", "{size} d'écart avec le premier prix demandé"),
    ("active", "original", "down"): ("{size} down since first ask", "Baisse {size} depuis le premier prix"),
    ("active", "original", "up"): ("{size} up since first ask", "Hausse {size} depuis le premier prix"),
    ("active", "original", None): ("{size} change since first ask", "Écart {size} depuis le premier prix"),
    ("active", "last", "down"): ("{size} down at last change", "Baisse {size} au dernier changement"),
    ("active", "last", "up"): ("{size} up at last change", "Hausse {size} au dernier changement"),
    ("active", "last", None): ("{size} last change", "Dernier changement {size}"),
}


def diff_chip(state, map="active", lang="en"):
    """The percentage and its basis as a chip: "≥10% under final ask"."""
    key = (map, state.get("diff_basis") or "original", state.get("diff_direction"))
    return DIFF_CHIPS[key][lang == "fr"].format(size=diff_size(state, lang))


def diff_phrase(state, lang="en"):
    """The percentage as words about what homes sold for: "at least 10% under the final asking price"."""
    fr = lang == "fr"
    low, high = state.get("diff_min_pct"), state.get("diff_max_pct")
    pct = (lambda v: percent(v, lang))
    if low is not None and high is not None:
        size = (pct(low) if low == high else
                f"entre {pct(low)} et {pct(high)}" if fr else f"between {pct(low)} and {pct(high)}")
    elif low is not None:
        size = f"au moins {pct(low)}" if fr else f"at least {pct(low)}"
    else:
        size = f"au plus {pct(high)}" if fr else f"at most {pct(high)}"
    way = {"down": ("under", "sous le"), "up": ("over", "au-dessus du")}.get(
        state.get("diff_direction"), ("from", "d'écart avec le"))
    first = state.get("diff_basis") == "original"
    if fr:
        return f"{size} {way[1]} {'premier' if first else 'dernier'} prix demandé"
    return f"{size} {way[0]} the {'first' if first else 'final'} asking price"


UNKNOWN = {  # filter key -> (en, fr) "listings that ..."
    "garage": ("don't state a garage", "n'indiquent pas de garage"),
    "basement_finished": ("don't say whether the basement is finished", "n'indiquent pas si le sous-sol est fini"),
    "pool": ("don't mention a pool", "ne mentionnent pas de piscine"),
    "fireplace": ("don't mention a fireplace", "ne mentionnent pas de foyer"),
    "max_tax": ("don't state the property tax", "n'indiquent pas l'impôt foncier"),
    "max_fee": ("don't state the condo fee", "n'indiquent pas les frais de copropriété"),
    "min_parking": ("don't state the parking", "n'indiquent pas le stationnement"),
    "min_stories": ("don't state the storeys", "n'indiquent pas le nombre d'étages"),
    "max_stories": ("don't state the storeys", "n'indiquent pas le nombre d'étages"),
    "max_rail_km": ("have no rail-station distance", "n'ont pas de distance à une gare"),
    "min_walk_score": ("have no walk score", "n'ont pas d'indice de marche"),
    "min_transit_score": ("have no transit score", "n'ont pas d'indice de transport"),
    "school": ("have no school list", "n'ont pas de liste d'écoles"),
    # sold homes only (D48): the active map filters max_dom and price_cut in its own function, never counted there
    "max_dom": ("don't state the days to sell", "n'indiquent pas le délai de vente"),
    "sold_vs_ask": ("have no asking price to compare with", "n'ont pas de prix demandé à comparer"),
    "price_cut": ("have no first asking price to compare with", "n'ont pas de premier prix demandé à comparer"),
    # a percentage (D50): no earlier price, or one so far off that it is a data error
    "sold_diff_pct": ("have no usable asking price for that percentage",
                      "n'ont pas de prix demandé utilisable pour ce pourcentage"),
    "diff_pct": ("have no usable earlier asking price for that percentage",
                 "n'ont pas d'ancien prix demandé utilisable pour ce pourcentage"),
}
UNKNOWN_ONE = {  # the same for exactly one listing
    "sold_diff_pct": ("has no usable asking price for that percentage",
                      "n'a pas de prix demandé utilisable pour ce pourcentage"),
    "diff_pct": ("has no usable earlier asking price for that percentage",
                 "n'a pas d'ancien prix demandé utilisable pour ce pourcentage"),
}

FAIR_HOUSING = (
    "I can't rank homes or areas by safety, crime, who lives there, \"family-friendly\" or school quality. I can search "
    "on things a listing states: bedrooms, yard, garage, basement, price, or distance to a park, a school, a rail "
    "station or a grocery store.",
    "Je ne peux pas classer des propriétés ou des quartiers selon la sécurité, la criminalité, les gens qui y vivent, "
    "« familial » ou la qualité des écoles. Je peux chercher selon ce que l'annonce indique : chambres, cour, garage, "
    "sous-sol, prix, ou distance d'un parc, d'une école, d'une gare ou d'une épicerie.")

UNANSWERABLE = {
    "square_footage": ("Square footage is missing from almost every listing, so I can't filter on it; bedrooms, "
                       "bathrooms, storeys and lot size are available.",
                       "La superficie manque dans presque toutes les annonces, je ne peux donc pas filtrer sur elle ; "
                       "chambres, salles de bain, étages et taille du terrain sont disponibles."),
    "year_built": ("The year a home was built isn't in the listing data, so I can't filter on it.",
                   "L'année de construction n'est pas dans les données, je ne peux donc pas filtrer sur elle."),
    "commute_time": ("I can't estimate commute times; I can filter on distance to the nearest rail station and on "
                     "walk and transit scores.",
                     "Je ne peux pas estimer les temps de trajet ; je peux filtrer selon la distance de la gare la plus "
                     "proche et les indices de marche et de transport."),
    "market_forecast": ("I can't predict prices or say when to buy; I can give sold-price figures, like the average "
                        "sale price this year.",
                        "Je ne peux pas prédire les prix ni dire quand acheter ; je peux donner des chiffres de ventes, "
                        "comme le prix de vente moyen cette année."),
    "sold_unavailable": ("These homes have already sold, so they can't be visited or bought. The Active map shows "
                         "the homes for sale.",
                         "Ces propriétés sont déjà vendues : on ne peut ni les visiter ni les acheter. La carte "
                         "« Active » montre les propriétés à vendre."),
    "other": ("That isn't something the listing data covers.", "Les données des annonces ne couvrent pas cela."),
}


OFF_TOPIC = (
    "I can only help with homes for sale or sold in Ottawa: try “a 3-bed under $600k in Orleans”.",
    "Je peux seulement vous aider avec les propriétés à vendre ou vendues à Ottawa : essayez « 3 chambres à moins de "
    "600 k$ à Orléans ».")

OFF_TOPIC_SOLD = (
    "I can only help with homes sold in Ottawa: try “3-bed townhouses sold in Orleans in 2025”.",
    "Je peux seulement vous aider avec les propriétés vendues à Ottawa : essayez « maisons en rangée de 3 chambres "
    "vendues à Orléans en 2025 ».")

OFF_TOPIC_NOTE = (
    "I only answer questions about Ottawa homes, so I skipped the rest of your message.",
    "Je réponds seulement aux questions sur les propriétés à Ottawa ; j'ai ignoré le reste de votre message.")


# added to (or put in place of) an answer about the pool of a home whose only pool is shared (answer.py, D60)
SHARED_POOL = ("This is a shared pool (building or community), not a private one.",
               "Il s'agit d'une piscine partagée (immeuble ou quartier), pas d'une piscine privée.")

# Answers about one home (answer.py). "not_stated" and "refuse" always show these; the others only replace a model
# sentence that failed a check.
ANSWERS = {
    "yes": ("Yes, according to the listing.", "Oui, selon l'annonce."),
    "partly": ("Partly: the listing supports only some of that.", "En partie : l'annonce n'en confirme qu'une partie."),
    "no": ("No, according to the listing.", "Non, selon l'annonce."),
    "value": ("Here is what the listing says.", "Voici ce que dit l'annonce."),
    "not_stated": ("The listing doesn't say.", "L'annonce ne l'indique pas."),
    "refuse": ("I can't answer that. I only answer from what this home's listing says, and I don't judge safety, who "
               "lives in an area or school quality.",
               "Je ne peux pas répondre à cela. Je réponds seulement à partir de l'annonce de cette propriété, et je ne "
               "juge pas la sécurité, les gens d'un quartier ou la qualité des écoles."),
}


def _thousands(n):
    """1234 -> "1 234" (French thousands)."""
    return f"{n:,}".replace(",", " ")


SOLD_ONLY_KEYS = ("search_gaps", "map_capped")


def render_sold(note, lang="en"):
    """The sentences of the sold map's chat (D48): keys ending in "_sold", and the notes only a sold search makes."""
    fr = lang == "fr"
    k, p = note["key"], note
    if k == "off_topic_sold":
        return OFF_TOPIC_SOLD[fr]
    if k == "clarify_default_sold":
        return ("Quelles ventes cherchez-vous : un prix, un quartier, un type de propriété ou une période ?" if fr else
                "Which sales are you looking for: a price range, an area, a type of home or a period?")
    if k == "searched_sold":
        return (f"J'ai cherché parmi {_thousands(p['n'])} propriétés vendues (ventes jusqu'au "
                f"{day(p['as_of'], lang)})." if fr else
                f"Searched {p['n']:,} sold homes (sales to {day(p['as_of'], lang)}).")
    if k == "matches_sold":
        m, shown, widened = p["matched"], p["shown"], p["widened"]
        newest = p.get("newest") and shown < m
        if fr:
            w = " après avoir élargi la recherche" if widened else ""
            head = f"{_thousands(m)} {plural(m, 'propriété vendue', 'propriétés vendues')}"
            verb = (plural(m, " répond à vos autres critères", " répondent à vos autres critères")
                    if p.get("unchecked") else "")
            tail = f" ; voici les {shown} ventes les plus récentes" if newest else ""
            return f"{head}{verb}{w}{tail}."
        w = " after widening the search" if widened else ""
        head = f"{m:,} {plural(m, 'home sold', 'homes sold')}"
        verb = (plural(m, " that matches", " that match") + " your other criteria") if p.get("unchecked") else ""
        tail = f"showing the {shown} most recent" if newest else f"showing {shown}"
        return f"{head}{verb}{w}; {tail}."
    if k == "ranked_sold":
        m, shown, wishes = p["matched"], p["shown"], p["wishes"]
        if fr:
            best = "La meilleure" if shown == 1 else f"Les {shown} meilleures"
            pool = (f"parmi les {_thousands(m)} propriétés vendues qui répondent à vos autres critères"
                    if p.get("filtered") else f"parmi les {_thousands(m)} propriétés vendues")
            return f"{best} pour « {wishes} » {pool}."
        best = "The best match" if shown == 1 else f"The {shown} best matches"
        pool = (f"among the {m:,} sold homes that fit your other criteria" if p.get("filtered")
                else f"among all {m:,} sold homes")
        return f"{best} for “{wishes}” {pool}."
    if k == "checking_sold":
        m, n, wishes = p["matched"], p["shortlist"], p["wishes"]
        if fr:
            them = "Je les vérifie" if n == m else f"J'en vérifie {n}"
            return f"{_thousands(m)} {plural(m, 'propriété vendue', 'propriétés vendues')}. {them} pour « {wishes} »…"
        them = "Checking them" if n == m else f"Checking {n} of them"
        return f"{m:,} {plural(m, 'home sold', 'homes sold')}. {them} for “{wishes}”…"
    if k == "none_match_sold":
        if fr:
            return "Aucune vente ne correspond" + (", même en élargissant la recherche." if p["widened"] else ".")
        return "No sale matches" + (" even after widening the search." if p["widened"] else ".")
    if k == "few_unchecked_sold":
        n = p["n"]
        return (f"Seulement {n} {plural(n, 'propriété vendue correspond', 'propriétés vendues correspondent')} aux "
                f"filtres ; je {plural(n, 'la', 'les')} montre sans vérifier : {p['wishes']}." if fr else
                f"Only {n} {plural(n, 'sold home matches', 'sold homes match')} the filters, so I show "
                f"{plural(n, 'it', 'them')} without checking: {p['wishes']}.")
    if k == "soft_dropped_sold":
        return (f"Aucune des {_thousands(p['n'])} ventes ne mentionne {p['wishes']} ; voici les plus récentes." if fr
                else f"None of the {p['n']:,} matching sales mention {p['wishes']}; showing the most recent instead.")
    if k == "search_gaps":
        if fr:
            those = "de ce mois" if p["single"] else "de ces mois"
            return f"Peu ou pas de ventes recueillies pour {p['ranges']} : les ventes {those} manquent ici."
        those = "that month" if p["single"] else "those months"
        return f"Few or no sales were collected for {p['ranges']}, so sales from {those} are missing here."
    if k == "map_capped":
        return (f"La carte et la liste montrent les {_thousands(p['n'])} ventes les plus récentes." if fr else
                f"The map and list show the {p['n']:,} most recent of them.")
    if k == "listing_as_of_sold":
        return (f"D'après l'annonce de cette propriété, vendue le {day(p['day'], lang)}." if fr else
                f"From this home's listing; it sold on {day(p['day'], lang)}.")
    raise KeyError(k)


def render(note, lang="en"):
    """One note dict -> text in `lang`."""
    fr = lang == "fr"
    k, p = note["key"], note
    if k.endswith("_sold") or k in SOLD_ONLY_KEYS:
        return render_sold(note, lang)
    if k == "shared_pool":
        return SHARED_POOL[fr]
    if k.startswith("answer_"):
        return ANSWERS[k.removeprefix("answer_")][fr]
    if k == "fair_housing":
        return FAIR_HOUSING[fr]
    if k == "unanswerable":
        return UNANSWERABLE[p["topic"]][fr]
    if k == "off_topic":
        return OFF_TOPIC[fr]
    if k == "off_topic_note":
        return OFF_TOPIC_NOTE[fr]
    if k == "clarify_default":
        return ("Que cherchez-vous : un prix, un quartier, un type de propriété ou un nombre de chambres ?" if fr else
                "What are you looking for: a price range, an area, a type of home or a number of bedrooms?")
    if k == "area_unknown":
        return (f"Je ne trouve pas {p['names']} à Ottawa. De quel quartier parlez-vous ?" if fr else
                f"I couldn't find {p['names']} in Ottawa. Which neighbourhood do you mean?")
    if k == "area_partial":
        return (f"Je ne trouve pas {p['names']} ; j'ai cherché dans les autres secteurs." if fr else
                f"I couldn't find {p['names']}; searched the other areas.")
    if k == "drawn_wins":
        return (f"Je cherche dans votre zone dessinée, et non selon « {p['names']} »." if fr else
                f"Searching your drawn area, not {p['names']}.")
    if k == "unknown_dropped":
        n = p["n"]
        one = UNKNOWN_ONE.get(p["filter"]) if n == 1 else None
        text = (one or UNKNOWN.get(p["filter"], ("lack that field", "n'ont pas ce champ")))[fr]
        return (f"{n} {plural(n, 'annonce', 'annonces')} {text} et {plural(n, 'a été écartée', 'ont été écartées')}."
                if fr else f"{n} {plural(n, 'listing', 'listings')} {text} and {plural(n, 'was', 'were')} left out.")
    if k == "pool_kinds":                   # of the matches of a pool search: private vs building/community only (D60)
        own, shared = p["private"], p["shared"]
        count = _thousands if fr else "{:,}".format
        if not shared:
            if fr:
                return ("Cette propriété indique une piscine privée." if own == 1 else
                        "Toutes ces propriétés indiquent une piscine privée.")
            return "This home lists a private pool." if own == 1 else "All of these list a private pool."
        if not own:
            if fr:
                return ("Aucune piscine privée : la piscine indiquée est partagée (immeuble ou quartier).")
            return "No private pool here: the pool listed is a shared one (building or community)."
        if fr:
            return (f"Piscine privée : {count(own)}. Seulement une piscine partagée (immeuble ou quartier) : "
                    f"{count(shared)}.")
        return f"Private pool: {count(own)}. Only a shared pool (building or community): {count(shared)}."
    if k == "widened":
        steps = "; ".join(render(s, lang) for s in p["steps"])
        return (f"Rien ne correspondait exactement, j'ai donc élargi la recherche : {steps}." if fr else
                f"Nothing matched exactly, so I widened the search: {steps}.")
    if k == "relax_area":
        return "secteur élargi d'environ 2 km" if fr else "area widened by about 2 km"
    if k == "relax_price":
        return (f"prix jusqu'à {money(p['price'], lang)} (+{p['pct']} %)" if fr else
                f"price up to {money(p['price'], lang)} (+{p['pct']}%)")
    if k == "relax_beds":
        return (f"{p['beds']} chambres et plus au lieu de {p['was']}" if fr else
                f"{p['beds']}+ bedrooms instead of {p['was']}+")
    if k == "relax_soft":
        return "souhaits retirés" if fr else "soft wishes dropped"
    if k == "soft_dropped":
        return (f"Aucune des {p['n']} annonces ne mentionne {p['wishes']} ; voici les plus récentes." if fr else
                f"None of the {p['n']:,} matching listings mention {p['wishes']}; showing the newest instead.")
    if k == "soft_unchecked":
        return (f"Je ne vérifie pas encore « {p['wishes']} » dans les descriptions ; ces propriétés répondent à vos "
                f"autres critères." if fr else
                f"I can't check “{p['wishes']}” in descriptions yet, so these match your other criteria.")
    if k == "few_unchecked":
        n = p["n"]
        return (f"Seulement {n} {plural(n, 'annonce correspond', 'annonces correspondent')} aux filtres ; "
                f"je {plural(n, 'la', 'les')} montre sans vérifier : {p['wishes']}." if fr else
                f"Only {n} {plural(n, 'listing matches', 'listings match')} the filters, so I show "
                f"{plural(n, 'it', 'them')} without checking: {p['wishes']}.")
    if k == "no_clear_match":
        return ("Aucune annonce ne répond clairement à vos souhaits ; voici celles qui en utilisent le plus les mots."
                if fr else "No listing clearly matched your wishes; these are the ones whose descriptions use those "
                           "words most.")
    if k == "searched":
        return (f"J'ai cherché parmi {p['n']:,} propriétés à vendre (au {day(p['as_of'], lang)}).".replace(",", " ")
                if fr else f"Searched {p['n']:,} active listings (as of {p['as_of']}).")
    if k == "matches":
        m, shown, widened = p["matched"], p["shown"], p["widened"]
        newest = p.get("newest") and shown < m          # filters_only: the list is the newest listings, not a ranking
        if fr:
            w = " après avoir élargi la recherche" if widened else ""
            verb = (plural(m, "propriété répond", "propriétés répondent") + " à vos autres critères" if p.get("unchecked")
                    else plural(m, "propriété correspond", "propriétés correspondent"))
            tail = f" ; voici les {shown} plus récentes" if newest else ""
            return f"{m} {verb}{w}{tail}."
        w = " after widening the search" if widened else ""
        verb = plural(m, "home matches", "homes match") + (" your other criteria" if p.get("unchecked") else "")
        tail = f"showing the {shown} newest" if newest else f"showing {shown}"
        return f"{m:,} {verb}{w}; {tail}."
    if k == "ranked":
        # the rerank route with verified picks: these are the best for the wishes, out of the homes the filters kept
        m, shown, wishes = p["matched"], p["shown"], p["wishes"]
        if fr:
            best = "La meilleure" if shown == 1 else f"Les {shown} meilleures"
            pool = (f"parmi les {m} propriétés qui répondent à vos autres critères" if p.get("filtered")
                    else f"parmi les {m} propriétés à vendre")
            return f"{best} pour « {wishes} » {pool}."
        best = "The best match" if shown == 1 else f"The {shown} best matches"
        pool = f"among the {m:,} homes that fit your other criteria" if p.get("filtered") else f"among all {m:,} homes for sale"
        return f"{best} for “{wishes}” {pool}."
    if k == "checking":
        # the progress line of a ranked search (D47): the filters are done, the rerank call is running
        m, n, wishes = p["matched"], p["shortlist"], p["wishes"]
        if fr:
            them = "Je les vérifie" if n == m else f"J'en vérifie {n}"
            return f"{m} {plural(m, 'propriété correspond', 'propriétés correspondent')}. {them} pour « {wishes} »…"
        them = "Checking them" if n == m else f"Checking {n} of them"
        return f"{m:,} {plural(m, 'home matches', 'homes match')}. {them} for “{wishes}”…"
    if k == "none_match":
        if fr:
            return "Aucune propriété ne correspond" + (", même en élargissant la recherche." if p["widened"] else ".")
        return "None match" + (" even after widening the search." if p["widened"] else ".")
    if k == "market_based_on":
        return ("Basé sur les ventes que ce site a recueillies sur Redfin, pas sur les statistiques officielles de la "
                "chambre immobilière." if fr else
                "Based on the sales this site collected from Redfin, not the real estate board's official statistics.")
    if k == "market_gaps":
        ranges = p["ranges"]
        if fr:
            those = "ce mois est absent ou sous-représenté" if p["single"] else "ces mois sont absents ou sous-représentés"
            return f"Peu ou pas de ventes recueillies pour {ranges} ; {those} et les chiffres reposent sur les autres mois."
        those = "that month is" if p["single"] else "those months are"
        return (f"Few or no sales were collected for {ranges}, so {those} missing or under-represented and the figures "
                f"lean on the other months.")
    if k == "market_rough":
        return (f"Seulement {p['n']} ventes correspondent : considérez ces chiffres comme approximatifs." if fr else
                f"Only {p['n']} sales match, so treat these numbers as rough.")
    if k == "market_areas":
        return ("Les secteurs suivent les limites des quartiers de la Ville d'Ottawa et peuvent différer un peu du nom "
                "utilisé." if fr else "Areas follow the City of Ottawa's neighbourhood boundaries, so they can differ "
                                      "a little from the name you used.")
    if k == "market_unavailable":
        return ("Les données de ventes ne sont pas chargées ; je ne peux pas répondre pour l'instant." if fr else
                "Sold data isn't loaded, so I can't answer that right now.")
    if k == "market_none":
        return f"Aucune vente ne correspond pour {p['label']}." if fr else f"No sales match that in {p['label']}."
    if k == "listing_as_of":
        return f"Données de l'annonce au {p['day']}." if fr else f"Listing data as of {p['day']}."
    if k == "home_not_found":
        return ("Je ne sais pas de quelle propriété vous parlez. Touchez une épingle sur la carte ou un résultat." if fr
                else "I'm not sure which home you mean. Tap a pin on the map or one of the results.")
    if k == "home_ambiguous":
        return (f"Plusieurs adresses correspondent : {p['names']}. Laquelle ?" if fr else
                f"Several addresses match: {p['names']}. Which one?")
    raise KeyError(k)
