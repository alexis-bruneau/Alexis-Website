"""BM25 over the cleaned listing texts, pure Python (under 15k documents: no vector store, LISTING_AGENT.md §0).

Built once per data load (data.Corpus). `scores(query_terms, subset)` scores only the rows that passed the hard filters,
so the shortlist never contains a listing the filters excluded.
"""
import math
import re
from array import array
from collections import Counter

_TOKEN_RE = re.compile(r"[a-z0-9]+")
STOPWORDS = frozenset(
    "a an and are as at be by for from has have in is it its of on or our the this to with w your you will all".split())


def stem(token):
    """A light plural/suffix strip so 'garages' meets 'garage' and 'renovated' meets 'renovation' half-way."""
    for suffix in ("ations", "ation", "ing", "ed", "es", "s"):
        if len(token) > len(suffix) + 3 and token.endswith(suffix):
            return token[: -len(suffix)]
    return token


def tokenize(text):
    return [stem(t) for t in _TOKEN_RE.findall((text or "").lower()) if t not in STOPWORDS]


class BM25:
    """Okapi BM25 (k1=1.2, b=0.75) over a list of documents; positions in that list are the document ids."""

    def __init__(self, documents, k1=1.2, b=0.75):
        self.k1, self.b = k1, b
        self.tf = [Counter(tokenize(d)) for d in documents]
        self.length = [sum(c.values()) for c in self.tf]
        self.avg_length = (sum(self.length) / len(self.length)) if self.length else 0.0
        df = Counter()
        for counts in self.tf:
            df.update(counts.keys())
        n = len(documents)
        self.idf = {term: math.log(1 + (n - f + 0.5) / (f + 0.5)) for term, f in df.items()}

    def score(self, doc, query_tokens):
        counts, length, total = self.tf[doc], self.length[doc], 0.0
        for term in query_tokens:
            f = counts.get(term)
            if not f:
                continue
            norm = f + self.k1 * (1 - self.b + self.b * length / (self.avg_length or 1))
            total += self.idf[term] * f * (self.k1 + 1) / norm
        return total

    def scores(self, query_terms, subset):
        """{doc id: score} for the docs in `subset`. Multi-word terms count each word; duplicates count once."""
        tokens = list(dict.fromkeys(t for term in query_terms for t in tokenize(term)))
        return {doc: self.score(doc, tokens) for doc in subset}


class CompactBM25:
    """BM25 with exactly the same scores, stored as postings per term (two integer arrays) instead of a Counter per
    document: about a tenth of the memory. For the sold corpus (D48), five times the active one, in a 1 GiB container."""

    def __init__(self, documents, k1=1.2, b=0.75):
        self.k1, self.b = k1, b
        self.length = array("i")
        self._postings = {}                  # term -> (document ids, term frequencies)
        for doc, text in enumerate(documents):
            counts = Counter(tokenize(text))
            self.length.append(sum(counts.values()))
            for term, f in counts.items():
                entry = self._postings.get(term)
                if entry is None:
                    entry = self._postings[term] = (array("i"), array("i"))
                entry[0].append(doc)
                entry[1].append(f)
        n = len(self.length)
        self.avg_length = (sum(self.length) / n) if n else 0.0
        self.idf = {term: math.log(1 + (n - len(docs) + 0.5) / (len(docs) + 0.5))
                    for term, (docs, _) in self._postings.items()}

    def scores(self, query_terms, subset):
        """{doc id: score} for the docs in `subset`, as BM25.scores."""
        tokens = list(dict.fromkeys(t for term in query_terms for t in tokenize(term)))
        total = [0.0] * len(self.length)
        k1, b, avg, length = self.k1, self.b, self.avg_length or 1, self.length
        for term in tokens:                  # same order of additions as BM25.score, so the floats are identical
            entry = self._postings.get(term)
            if entry is None:
                continue
            idf = self.idf[term]
            for doc, f in zip(*entry):
                total[doc] += idf * f * (k1 + 1) / (f + k1 * (1 - b + b * length[doc] / avg))
        return {doc: total[doc] for doc in subset}
