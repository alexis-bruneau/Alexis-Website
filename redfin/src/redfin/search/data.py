"""The search corpus: active listings joined with their D32 details, cleaned texts, cards and the BM25 index.

Built once per data load and only on demand (`CorpusLoader.get()`): nothing here runs at app start, and a reload
(`/refresh-data` in phase c) only calls `clear()`. Concurrent first requests wait on one lock and share one build.

Tables (silver, read-only):
    silver/active/listings.parquet           the map's snapshot (key mls)
    silver/active/listing_features.parquet   typed D32 fields (key mls)
    silver/active/listing_text.parquet       full description, highlight tags (key mls)
    silver/active/listing_attributes.parquet every amenity value of the page (key mls): evidence for answers (D41)
    silver/property_location.parquet         walk/transit scores, nearest rail/grocery/park, schools (key property_id)
    silver/<YYYY-MM>/listed_properties.parquet   the sold map's sales, for market statistics (stats.py); every month file

`azure_tables()` reads them from redfin-data; `local_tables(dir)` reads the gitignored copy that `python -m
redfin.search.cli pull` writes (file names: the blob path after `silver/`, with `/` -> `__`; the sold month files are
concatenated into `sold__listed_properties.parquet`).
"""
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from redfin import config
from redfin.analytics import neighbourhoods as nbh
from redfin.analytics.active_filters import prepare_active_frame
from redfin.search import cards, stats
from redfin.search.clean import clean_description
from redfin.search.text_index import BM25

BLOBS = {
    "listings": "silver/active/listings.parquet",
    "features": "silver/active/listing_features.parquet",
    "text": "silver/active/listing_text.parquet",
    "location": "silver/property_location.parquet",
    "attributes": "silver/active/listing_attributes.parquet",
}
OPTIONAL_LOCAL = ("attributes",)                      # a local copy made before D41 may not have it
SKIP_ATTRIBUTES = {"List AOR", "Raw Mls Property Sub Type"}     # administrative: nothing a buyer asks about
LOCAL_DIR = config.PROJECT_DIR / "data" / "search_cache"

FEATURE_COLUMNS = ["sub_type", "tax_annual", "assoc_fee", "parking_total", "stories", "basement_finished",
                   "has_basement", "has_garage", "has_fireplace", "pool", "lot_area_sqft", "heating", "cooling",
                   "direction_faces"]
LOCATION_COLUMNS = ["walk_score", "transit_score", "bike_score", "nearest_rail_km", "nearest_grocery_km",
                    "nearest_park_km", "schools"]


def local_name(blob):
    return blob.removeprefix("silver/").replace("/", "__")


SOLD_LOCAL = "sold__listed_properties.parquet"


def local_tables(directory=LOCAL_DIR):
    directory = Path(directory)
    out = {key: pd.read_parquet(directory / local_name(blob)) for key, blob in BLOBS.items()
           if key not in OPTIONAL_LOCAL or (directory / local_name(blob)).exists()}
    if (directory / SOLD_LOCAL).exists():
        out["sold"] = pd.read_parquet(directory / SOLD_LOCAL)
    return out


def azure_tables():
    from redfin.storage import azure_store
    out = {key: azure_store.read_parquet(blob) for key, blob in BLOBS.items()}
    sold = [azure_store.read_parquet(name) for name in sorted(azure_store.list_silver())]
    if sold:
        out["sold"] = pd.concat(sold, ignore_index=True)
    return out


def _list_or_empty(value):
    if value is None or (isinstance(value, float) and value != value):
        return []
    return [str(v) for v in list(value)]


def _schools(value):
    if value is None or (isinstance(value, float) and value != value):
        return []
    return [dict(s) for s in list(value)]


def _bool_or_none(value):
    """D32 tri-state: True / False / None ("not stated or unclear"). pandas may hand back NaN or numpy bools."""
    if value is None or (isinstance(value, float) and value != value):
        return None
    return bool(value)


@dataclass
class Corpus:
    frame: pd.DataFrame                  # one row per searchable listing, positional index 0..n-1
    bm25: BM25
    cards: list                          # card text per row (cards.render)
    neighbourhoods: object               # analytics.neighbourhoods.Neighbourhoods
    as_of: str                           # census day of the snapshot
    unplaced: int = 0                    # active listings without coordinates (on no map, not searchable)
    sold: pd.DataFrame = None            # sales for market statistics (stats.build_sold_frame); None when not loaded
    stats: dict = field(default_factory=dict)
    attributes: dict = field(default_factory=dict)       # mls -> [(label, "value, value")] (attribute_map)

    @property
    def size(self):
        return len(self.frame)


def attribute_map(attributes):
    """listing_attributes rows -> {mls: [(label, "value, value")]}, labels and values in page order, no repeats."""
    if attributes is None or not len(attributes):
        return {}
    grouped = {}
    for mls, label, value in zip(attributes["mls"].astype(str), attributes["label"], attributes["value_raw"]):
        value = " ".join(str(value).split())
        if not isinstance(label, str) or label in SKIP_ATTRIBUTES or value in ("", "nan"):
            continue
        values = grouped.setdefault(mls, {}).setdefault(label, [])
        if value not in values:
            values.append(value)
    return {mls: [(label, ", ".join(values)) for label, values in labels.items()] for mls, labels in grouped.items()}


def build_corpus(tables, neighbourhoods=None):
    """Pure: the tables -> Corpus. Same tables, same corpus."""
    neighbourhoods = neighbourhoods or nbh.load_neighbourhoods()
    frame, unplaced = prepare_active_frame(tables["listings"])
    frame = nbh.with_neighbourhood(frame, neighbourhoods)
    frame["mls"] = frame["mls"].astype(str)
    frame["property_id"] = frame["property_id"].astype(str)

    features = tables["features"].copy()
    features["mls"] = features["mls"].astype(str)
    features = features.drop_duplicates("mls", keep="last")[["mls", *[c for c in FEATURE_COLUMNS if c in features]]]
    frame = frame.merge(features, on="mls", how="left")

    location = tables["location"].copy()
    location["property_id"] = location["property_id"].astype(str)
    location = location.drop_duplicates("property_id", keep="last")[["property_id", *LOCATION_COLUMNS]]
    frame = frame.merge(location, on="property_id", how="left")

    text = tables["text"].copy()
    text["mls"] = text["mls"].astype(str)
    text = text.drop_duplicates("mls", keep="last")[["mls", "description", "highlight_tags", "key_facts"]]
    frame = frame.merge(text, on="mls", how="left")

    frame = frame.sort_values(["days_on_market", "mls"], na_position="last", kind="stable").reset_index(drop=True)
    for col in ("basement_finished", "has_basement", "has_garage", "has_fireplace", "pool"):
        frame[col] = [_bool_or_none(v) for v in frame[col]] if col in frame else None
    frame["clean_description"] = [clean_description(d) for d in frame["description"]]
    frame["highlights"] = [_list_or_empty(v) for v in frame["highlight_tags"]]
    frame["key_facts_list"] = [_list_or_empty(v) for v in frame["key_facts"]]
    frame["school_list"] = [_schools(v) for v in frame["schools"]]
    frame["neighbourhood_name"] = [neighbourhoods.name_of(int(n)) for n in frame["neighbourhood_id"]]
    frame["has_text"] = frame["clean_description"].str.len() > 0

    documents = [" ".join([row.clean_description, " ".join(row.highlights), " ".join(row.key_facts_list)])
                 for row in frame.itertuples()]
    as_of = str(frame["as_of"].dropna().max()) if "as_of" in frame and frame["as_of"].notna().any() else "unknown"
    corpus = Corpus(frame=frame, bm25=BM25(documents), cards=[], neighbourhoods=neighbourhoods, as_of=as_of,
                    unplaced=unplaced)
    corpus.cards = [cards.render(row) for row in frame.to_dict("records")]
    corpus.attributes = attribute_map(tables.get("attributes"))
    if tables.get("sold") is not None:
        corpus.sold = stats.build_sold_frame(tables["sold"], neighbourhoods)
    corpus.stats = {"listings": len(frame), "with_text": int(frame["has_text"].sum()),
                    "with_location": int(frame["walk_score"].notna().sum()), "unplaced": unplaced,
                    "sold": 0 if corpus.sold is None else len(corpus.sold)}
    return corpus


class CorpusLoader:
    """Loads the corpus on first `get()`, once, under a lock. `clear()` drops it; the next `get()` rebuilds it."""

    def __init__(self, fetch_tables, neighbourhoods=None, log=print):
        self._fetch = fetch_tables
        self._neighbourhoods = neighbourhoods
        self._log = log
        self._lock = threading.Lock()
        self._corpus = None
        self.loads = 0

    @property
    def ready(self):
        return self._corpus is not None

    def get(self):
        corpus = self._corpus
        if corpus is not None:
            return corpus
        with self._lock:
            if self._corpus is None:
                started = time.perf_counter()
                self._corpus = build_corpus(self._fetch(), self._neighbourhoods)
                self.loads += 1
                memory_mb = self._corpus.frame.memory_usage(deep=True).sum() / 1e6
                self._log(f"search corpus: {self._corpus.size} listings as of {self._corpus.as_of}, "
                          f"{memory_mb:.0f} MB frame, built in {time.perf_counter() - started:.1f}s")
            return self._corpus

    def clear(self):
        with self._lock:
            self._corpus = None

