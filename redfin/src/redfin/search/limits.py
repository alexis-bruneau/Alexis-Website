"""Which way a bedroom count or a price limit points, read from the visitor's own words (D55). Pure, no model.

The criteria call once read "minimum 4 rooms that is less than 700k" as "4 bedrooms or fewer": the "less than" of the
price bled onto the bedrooms. So after the call, code reads the message itself and corrects beds_min / beds_max and
min_price / max_price (apply_limits, called by criteria.extract). English and French.

How a word is tied to a number: only when it touches it. "at least 4 bedrooms" and "4 bedrooms or more" are tied;
anything in between ("4 bedrooms, ideally under 700k") is not, so a comparison word of one clause never reaches the
other number. One word between two numbers ("4 beds max 700k") goes to one of them only (_share).

    bedrooms   a count with no word is a MINIMUM ("4 bedrooms" -> beds_min 4); "rooms" / "chambres" are bedrooms.
               "more than 3" -> min 4, "fewer than 3" -> max 2 (whole bedrooms)
    price      only an amount with a comparison word, or a range. "under 700k" -> max_price 700000 (inclusive)

When the words are not clear (a removal, "3+1 bedrooms", "2 bedrooms in the basement", a down payment, two different
minimums...) nothing is read and the model's value stays. A miss costs nothing new; a wrong reading would.
"""
import re
import unicodedata
from dataclasses import dataclass

MIN_PRICE, MAX_PRICE = 50_000, 100_000_000      # outside this an amount is a fee, a tax, a distance, not a home price
MAX_BEDS = 20

BEDS, PRICE = ("beds_min", "beds_max"), ("min_price", "max_price")

_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
          "un": 1, "une": 1, "deux": 2, "trois": 3, "quatre": 4, "cinq": 5, "sept": 7, "huit": 8, "neuf": 9, "dix": 10}
_VAGUE_ONE = ("one", "un", "une")       # "one room for an office" is not a requirement; it counts only beside a word

_NUM = r"(?:\d{1,2}(?!\d)|(?:" + "|".join(_WORDS) + r")(?![a-z]))"
_NOUN = r"(?:bed[\s-]?rooms?|bedrms?|bdrms?|beds?|brs?|bds?|rooms?|chambres?(?:\s+a\s+coucher)?|ch|cac)(?![a-z0-9])"
_BED_RE = re.compile(
    rf"(?<![a-z0-9$.,+/-])(?P<n>{_NUM})\s*(?P<plus>\+)?\s*"
    r"(?P<mid>or more|and more|and up|or fewer|or less|ou plus|et plus|ou moins)?[\s-]*"
    rf"{_NOUN}(?P<plus2>\+)?")
_BED_RANGE_RE = re.compile(
    rf"(?<![a-z0-9$.,+/])(?:(?P<between>between|entre)\s+)?(?P<a>{_NUM})\s*"
    rf"(?P<join>-|to(?![a-z])|a(?![a-z])|or(?![a-z])|ou(?![a-z])|and(?![a-z])|et(?![a-z]))\s*"
    rf"(?P<b>{_NUM})[\s-]*{_NOUN}")

_AMOUNT_RE = re.compile(
    r"(?<![a-z0-9.,])(?P<cur>\$\s?)?(?P<num>\d{1,3}(?:[ ,]\d{3})+(?![0-9])|\d+(?:[.,]\d+)?)"
    r"(?P<scale>\s?k(?![a-z])|\s?millions?(?![a-z])|\s?(?:thousand|mille|grand)(?![a-z])|m(?![a-z0-9])|\sm(?=\s?\$))?"
    r"(?P<cur2>\s?\$)?")
_PRICE_JOIN = re.compile(r"\s*(?:-|–|—|to|a)\s*$")
_PRICE_AND = re.compile(r"\s*(?:and|et)\s*$")

# comparison words: {kind: alternatives}. "more" / "less" are strict ("more than 3 bedrooms" starts at 4)
_BEFORE = {
    "min": r"at least|at a minimum of|minimum|min\.?|no less than|no fewer than|not less than|not fewer than|not under|"
           r"starting at|starting from|nothing under|nothing below|nothing less than|au moins|au minimum|pas moins de|"
           r"rien en dessous de|rien sous|rien a moins de|a partir de|>=|≥",
    "more": r"more than|over|above|plus de|au[- ]dessus de|>",
    "max": r"at most|at a maximum of|maximum|max\.?|no more than|not more than|no higher than|not over|up to|upto|"
           r"nothing over|nothing above|nothing more than|not a (?:dollar|penny) (?:over|more than)|"
           r"(?:can't|cant|cannot|can not|won't) (?:go|spend|pay|afford) (?:over|above|more than|anything over)|"
           r"au plus|au maximum|pas plus de|rien au[- ]dessus de|rien de plus de|jusqu'a|jusqu a|<=|≤",
    "less": r"less than|fewer than|under|below|moins de|en[- ]dessous de|sous|<",
    "exact": r"exactly|exact|precisely|exactement|precisement",
}
_NOT_BEFORE_NUMBER = r"(?!\s*\$?\d)"          # "4 bedrooms and under 700k": that "under" is the price's
_AFTER = {
    "min": r"or more|and more|or above|or higher|or over|or up|(?:and above|and up|and over)" + _NOT_BEFORE_NUMBER
           + r"|minimum|min\.?|at least|ou plus|et plus|ou davantage|et davantage|au moins|au minimum|\+",
    "max": r"or less|and less|or fewer|or under|or below|or lower|(?:and under|and below)" + _NOT_BEFORE_NUMBER
           + r"|maximum|max\.?|tops|at most|ou moins|et moins|au plus|au maximum",
    "exact": r"exactly|exactement|pile",
}
_FILLER = r"(?:\s*(?:price|budget|prix|of|de|des|d'|is|est|at|a|the|les|le|:)(?![a-z]))*"
_BEFORE_RE = re.compile(
    r"(?<![a-z])(?:" + "|".join(f"(?P<{kind}>{words})" for kind, words in _BEFORE.items()) + r")"
    + _FILLER + r"\s*:?\s*$")
_AFTER_RE = re.compile(
    r"\s*(?:budget\s+)?(?:" + "|".join(f"(?P<{kind}>{words})" for kind, words in _AFTER.items()) + r")(?![a-z])(?!\s+(?:to|than)(?![a-z]))")
_DIRECTION = {"min": "min", "more": "min", "max": "max", "less": "max", "exact": "exact"}

# words that make a number something else than a requirement
_NEGATION_RE = re.compile(
    r"(?<![a-z])(?:no longer|not|no|never|without|remove|drop|forget|ignore|scrap|instead of|rather than|don't|dont|"
    r"doesn't|isn't|pas|sans|enleve[rz]?|retire[rz]?|oublie[rz]?|au lieu|plutot que)"
    r"(?:\s+(?:need(?:ing|ed)?|want(?:ing)?|require|looking for|have|be|to|the|a|an|my|that|price|budget|limit|cap|"
    r"besoin|vouloir|veux|de|d'|un|une|le|la|les))*\s*$")
_NOT_NEEDED_RE = re.compile(r"\s*(?:is |are )?(?:not|no longer) (?:needed|required|necessary|important)|"
                            r"\s*(?:n'est|ne sont) (?:pas|plus)")
# "don't show me anything over 700k": a negation anywhere before "over" / "under" may turn it around
_TURNED_RE = re.compile(r"(?<![a-z])(?:not|no(?!\s+(?:basement|garage|pool|stairs|carpet|condo))|never|nothing|can't|"
                        r"cant|cannot|don't|dont|won't|wont|rien|aucun\w*|jamais|pas|ne)(?![a-z])")
# the home they have now, not the one they want
_OWNED_RE = re.compile(r"(?<![a-z])(?:my current|our current|currently|i have|we have|i own|we own|j'ai|nous avons|"
                       r"actuel\w*)(?![a-z])")
# "2 bed max 2 bath": the word may belong to the number after it
_OTHER_COUNT_RE = re.compile(r"\s*\d+(?:[.,]\d)?\+?\s*(?:full )?(?:bath|washroom|salles? de bain|sdb|car|garage|parking|"
                             r"stor|floor|level|stationnement|etage)")
_ONLY_RE = re.compile(r"(?<![a-z])(?:only|just|juste|seulement)\s*$")
_PART_AFTER_RE = re.compile(
    r"\s*(?:are |is )?(?:downstairs|upstairs|(?:in|on|au|a l'|dans le) (?:the )?(?:basement|main|ground|first|second|"
    r"upper|lower|sous-sol|rez|premier|deuxieme|etage))")
_PART_BEFORE_RE = re.compile(r"(?:suite|basement|apartment|rental unit|logement|sous-sol)\s+(?:with|avec|de)\s+(?:an? )?$")
_OTHER_MONEY_BEFORE_RE = re.compile(
    r"(?<![a-z])(?:down payment|deposit|income|salary|mortgage|earn\w*|i make|reduced|reduction|dropp?(?:ed)?|cut|fees?|"
    r"tax(?:es)?|asking by|mise de fonds|revenu|salaire|hypotheque|baisse\w*|reduit\w*|frais|impots?|taxes?)"
    r"(?:\s+(?:of|by|is|de|d'|est|a|the|:))*\s*$")
_OTHER_MONEY_AFTER_RE = re.compile(
    r"\s*(?:%|percent|down(?![a-z])|deposit|off(?![a-z])|(?:over|under|above|below) (?:the )?(?:asking|list)|"
    r"de (?:moins|plus) que|de mise|de baisse|price (?:drop|cut|reduction)|sq|square|pi2|pieds|km|"
    r"/ ?(?:mo|yr)|a month|per month|monthly|par mois|a year|per year|par an|income|mortgage)")
_CLAUSE_RE = re.compile(r"[.;!?](?!\d)|,(?=\s)|(?<![a-z])(?:but|mais)(?![a-z])")


@dataclass
class _Mention:
    field: tuple                 # BEDS or PRICE
    start: int
    end: int
    low: float = None            # the number (or the low end of a range)
    high: float = None           # the high end of a range, else None
    before: str = None           # comparison word kinds touching it
    after: str = None
    mark: str = None             # "+" or "or more" inside the phrase itself
    before_at: int = None
    after_span: tuple = None
    vague: bool = False          # "one" / "un" / "une"
    unsure: bool = False


def _fold(message):
    """Lower case, accents and odd spaces removed; punctuation and symbols kept."""
    out = unicodedata.normalize("NFKD", str(message or "")).replace("’", "'")
    return "".join(c for c in out if not unicodedata.combining(c)).lower()


def _count(word):
    return _WORDS[word] if word in _WORDS else int(word)


def _bed_mentions(text):
    out = []
    for m in _BED_RANGE_RE.finditer(text):
        if m["join"] in ("and", "et") and not m["between"]:
            continue
        low, high = sorted((_count(m["a"]), _count(m["b"])))
        out.append(_Mention(BEDS, m.start(), m.end(), low=low, high=high))
    for m in _BED_RE.finditer(text):
        if any(m.start() < r.end and r.start < m.end() for r in out):
            continue
        mid = m["mid"]
        mark = ("max" if mid in ("or fewer", "or less", "ou moins") else "min") if mid else (
            "min" if m["plus"] or m["plus2"] else None)
        out.append(_Mention(BEDS, m.start(), m.end(), low=_count(m["n"]), mark=mark, vague=m["n"] in _VAGUE_ONE))
    return out


def _amount(m, scale=None):
    """The dollars of one _AMOUNT_RE match (`scale`: borrowed from the other end of a range), or None."""
    num, scale = m["num"], (m["scale"] or scale or "").strip()
    grouped = re.fullmatch(r"\d{1,3}(?:[ ,]\d{3})+", num)
    value = float(re.sub(r"[ ,]", "", num) if grouped else num.replace(",", "."))
    value *= 1_000_000 if scale.startswith("m") and scale != "mille" else 1000 if scale else 1
    return int(round(value)) if MIN_PRICE <= value <= MAX_PRICE else None


def _price_mentions(text):
    found, out, i = list(_AMOUNT_RE.finditer(text)), [], 0
    while i < len(found):
        m, nxt = found[i], found[i + 1] if i + 1 < len(found) else None
        if nxt is not None and (high := _amount(nxt)) is not None:
            between, head = text[m.end():nxt.start()], text[:m.start()].rstrip()
            joined = _PRICE_JOIN.match(between) or (
                _PRICE_AND.match(between) and re.search(r"(?:between|entre)$", head))
            low = _amount(m) or (_amount(m, nxt["scale"]) if not (m["scale"] or m["cur"] or m["cur2"]) else None)
            if joined and low is not None:
                low, high = sorted((low, high))
                out.append(_Mention(PRICE, m.start(), nxt.end(), low=low, high=high))
                i += 2
                continue
        if (value := _amount(m)) is not None:
            out.append(_Mention(PRICE, m.start(), m.end(), low=value))
        i += 1
    return out


def _words_around(text, mention):
    found = _BEFORE_RE.search(text, 0, mention.start)
    if found:
        mention.before, mention.before_at = next(k for k in _BEFORE if found[k]), found.start()
    found = _AFTER_RE.match(text, mention.end)
    if found:
        kind = next(k for k in _AFTER if found[k])
        mention.after, mention.after_span = kind, found.span(kind)
        # followed by another count, the word may be that count's (a bedroom "minimum" reads the same either way)
        doubtful = kind != "min" if mention.field == BEDS else kind == "min"
        if doubtful and _OTHER_COUNT_RE.match(text, found.end()):
            mention.after, mention.unsure = None, True


def _share(mentions):
    """One word between two numbers belongs to one of them. "from 4 beds max 700k": the word goes forward when the first
    number already has its own, backward when the second one has its own after it ("4 beds minimum 700k max"), and in
    "4+ beds max 700k" / "4 beds max 700k" a "max" goes to the price. Anything else is ambiguous: neither takes it."""
    for first, second in zip(mentions, mentions[1:]):
        if first.after is None or second.before_at is None or second.before_at >= first.after_span[1]:
            continue
        if first.before or first.mark or first.high is not None:
            first.after = None
        elif second.after:
            second.before = None
        elif first.field == BEDS and second.field == PRICE and first.after == "max":
            first.after = None
        else:
            if not (first.field == BEDS and first.after == "min"):       # a bedroom count is a minimum either way
                first.unsure = True
            first.after, second.before, second.unsure = None, None, True


def _is_unsure(text, mention, since=0):
    """True when the number is not a requirement: removed, negated, about part of the home, or another sum of money.
    `since`: where the number before it ends, so its words ("no more than 3 beds over 500k") are not read again."""
    start = mention.before_at if mention.before else mention.start
    clause = _CLAUSE_RE.split(text[since:start])[-1]
    if _NEGATION_RE.search(clause) or _NOT_NEEDED_RE.match(text, mention.end):
        return True
    if mention.before in ("more", "less") and _TURNED_RE.search(clause):
        return True
    if mention.field == PRICE:
        return bool(_OTHER_MONEY_BEFORE_RE.search(clause) or _OTHER_MONEY_AFTER_RE.match(text, mention.end))
    if _PART_AFTER_RE.match(text, mention.end) or _PART_BEFORE_RE.search(clause):
        return True
    worded = mention.before or mention.after or mention.mark or mention.high is not None
    return not worded and (mention.vague or bool(_ONLY_RE.search(clause) or _OWNED_RE.search(clause)))


def _bounds(mention):
    """(minimum or None, maximum or None) that one mention asks for."""
    if mention.high is not None:
        return mention.low, mention.high
    kind = mention.before or mention.after or mention.mark
    if mention.before and mention.after and _DIRECTION[mention.before] != _DIRECTION[mention.after]:
        return None, None                    # "at least 4 bedrooms max": two words that disagree
    if kind is None:
        return (mention.low, None) if mention.field == BEDS else (None, None)
    step = 1 if mention.field == BEDS else 0             # prices are inclusive, bedrooms are whole
    value = mention.low
    return {"min": (value, None), "more": (value + step, None), "max": (None, value), "less": (None, value - step),
            "exact": (value, value)}[kind]


def read_limits(message):
    """{state key: number} the message itself asks for, among beds_min, beds_max, min_price, max_price. A key is absent
    when the words do not say."""
    text = _fold(message)
    mentions = sorted(_bed_mentions(text) + _price_mentions(text), key=lambda m: m.start)
    for mention in mentions:
        _words_around(text, mention)
    _share(mentions)
    since = {id(m): before.end for before, m in zip(mentions, mentions[1:])}
    out = {}
    for field in (BEDS, PRICE):
        lows, highs = set(), set()
        for mention in mentions:
            if mention.field != field or mention.unsure or _is_unsure(text, mention, since.get(id(mention), 0)):
                continue
            low, high = _bounds(mention)
            lows |= {low} - {None}
            highs |= {high} - {None}
        if len(lows) > 1 or len(highs) > 1 or (lows and highs and min(lows) > min(highs)):
            continue                          # two different minimums or maximums: leave it to the model
        for key, values in zip(field, (lows, highs)):
            if values and (field == PRICE or 0 < min(values) <= MAX_BEDS):
                out[key] = int(min(values))
    return out


def apply_limits(state, message, previous=None):
    """The model's state with its bedroom and price limits put the way the message says. Pure.

    The side the message names is set. The other side is cleared (the model read a limit nobody asked for) unless it is
    an earlier turn's own limit that the model kept and that still leaves room: "at least 500k" after "under 700k"
    stays 500k-700k, while "at least 5 bedrooms" after "up to 4" or "exactly 4" drops the 4. Turns that are not a
    search (a command, one home, a market figure) are left alone."""
    previous = previous or {}
    if state.get("command") or state.get("focus") or state.get("market"):
        return state
    said = read_limits(message)
    if not said:
        return state
    if state.get("off_topic") and all(state.get(k) == previous.get(k) for k in (*BEDS, *PRICE)):
        return state
    out = dict(state)
    for low_key, high_key in (BEDS, PRICE):
        low, high = said.get(low_key), said.get(high_key)
        if low is None and high is None:
            continue
        out[low_key], out[high_key] = low, high
        if low is not None and high is not None:
            continue
        other = high_key if high is None else low_key
        kept = previous.get(other)
        exact_before = kept is not None and previous.get(low_key) == previous.get(high_key)
        if kept is None or state.get(other) != kept or exact_before:
            continue
        if (high is None and kept > low) or (low is None and kept < high):
            out[other] = kept
    return out
