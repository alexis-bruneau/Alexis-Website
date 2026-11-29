"""Read-time cleaning of listing descriptions (D10: cleaning belongs to the step that uses the text, nothing is stored).

The cleaned description is what the model sees in a card AND what quotes are checked against, so the two can never
disagree. Cleaning: HTML entities decoded (`&amp;` is in most descriptions), whitespace collapsed, and boilerplate
sentences cut (showing / offer / brokerage / open-house lines, `* *` banners) because they skew keyword retrieval and are
never evidence about the home.
"""
import html
import re

# A sentence matching one of these is dropped (lower-cased match). Kept short: a false hit loses real text.
BOILERPLATE = (
    r"book (a|your) (private )?showing",
    r"\birrevocable\b",
    r"\boffers? (will be )?(presented|reviewed|accepted)\b",
    r"\bbrokerage\b",
    r"\bopen house\b",
    r"\bschedule (a|your) (private )?(showing|viewing|tour)\b",
    r"\b24 ?h(ou)?rs? irrevocable\b",
    r"\bsee (the )?attached\b",
    r"\bvirtual tour\b",
    r"\b3d tour\b",
)
_BOILER_RE = re.compile("|".join(BOILERPLATE), re.IGNORECASE)
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+")
_WS_RE = re.compile(r"\s+")
_BANNER_RE = re.compile(r"(\*\s*){2,}")
_QUOTES = str.maketrans({"‘": "'", "’": "'", "“": '"', "”": '"', "–": "-", "—": "-",
                         " ": " "})


def normalise(text):
    """Whitespace collapsed, typographic quotes and dashes made plain: the form quotes are compared in."""
    if text is None:
        return ""
    return _WS_RE.sub(" ", str(text).translate(_QUOTES)).strip()


def clean_description(text):
    """The description a card shows: entities decoded, banners and boilerplate sentences removed, whitespace collapsed."""
    if text is None or text != text:  # None or NaN
        return ""
    text = html.unescape(html.unescape(str(text)))   # some feeds double-encode (&amp;amp;)
    text = _BANNER_RE.sub(" ", text)
    text = normalise(text)
    kept = [s for s in _SENTENCE_RE.split(text) if s and not _BOILER_RE.search(s)]
    return " ".join(kept).strip()
