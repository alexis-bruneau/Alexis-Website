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

The sold map's chat (D48) has its own corpus, `build_sold_corpus`, with the same shape: one row per sale (the sold month
files, deduplicated as stats.build_sold_frame does), joined with silver/listing_features.parquet and
silver/listing_text.parquet (key (property_id, MLS); there is no sold listing_attributes table) and the same
property_location. Sale rows carry no Redfin neighbourhood or city, so the area names a visitor types ("Kanata",
"Nepean") come from the active snapshot, per City of Ottawa neighbourhood (`area_names`). `azure_sold_tables()` /
`local_sold_tables(dir)` read what it needs.
"""
import ctypes
import gc
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from redfin import config
from redfin.analytics import neighbourhoods as nbh
from redfin.analytics.active_filters import prepare_active_frame
from redfin.analytics.property_types import property_group
from redfin.analytics.sale_filters import add_asking_diffs
from redfin.search import cards, stats
from redfin.search.clean import clean_description
from redfin.search.text_index import BM25, CompactBM25

BLOBS = {
    "listings": "silver/active/listings.parquet",
    "features": "silver/active/listing_features.parquet",
    "text": "silver/active/listing_text.parquet",
    "location": "silver/property_location.parquet",
    "attributes": "silver/active/listing_attributes.parquet",
}
OPTIONAL_LOCAL = ("attributes",)                      # a local copy made before D41 may not have it
# The sold chat's detail tables (D34, D48). The sales themselves are the month files (SOLD_LOCAL once pulled) and the
# location table is the active one (BLOBS["location"] holds sold and active properties).
SOLD_BLOBS = {
    "sold_text": "silver/listing_text.parquet",
    "sold_features": "silver/listing_features.parquet",
}
SKIP_ATTRIBUTES = {"List AOR", "Raw Mls Property Sub Type"}     # administrative: nothing a buyer asks about
LOCAL_DIR = config.PROJECT_DIR / "data" / "search_cache"

FEATURE_COLUMNS = ["sub_type", "tax_annual", "assoc_fee", "parking_total", "stories", "basement_finished",
                   "has_basement", "has_garage", "has_fireplace", "pool", "shared_pool", "lot_area_sqft",
                   "heating", "cooling", "direction_faces"]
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


def local_sold_tables(directory=LOCAL_DIR):
    """The tables of the sold corpus from a local copy: the sales, their text and features, the property locations and,
    when there, the active snapshot (only to name the areas, see build_sold_corpus)."""
    directory = Path(directory)
    out = {key: pd.read_parquet(directory / local_name(blob)) for key, blob in SOLD_BLOBS.items()}
    out["sold"] = pd.read_parquet(directory / SOLD_LOCAL)
    out["location"] = pd.read_parquet(directory / local_name(BLOBS["location"]))
    if (directory / local_name(BLOBS["listings"])).exists():
        out["listings"] = pd.read_parquet(directory / local_name(BLOBS["listings"]))
    return out


def azure_sold_tables():
    from redfin.storage import azure_store
    out = {key: azure_store.read_parquet(blob) for key, blob in SOLD_BLOBS.items()}
    out["sold"] = pd.concat([azure_store.read_parquet(name) for name in sorted(azure_store.list_silver())],
                            ignore_index=True)
    out["location"] = azure_store.read_parquet(BLOBS["location"])
    out["listings"] = azure_store.read_parquet(BLOBS["listings"])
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
    cards: list                          # card text per row (cards.render; LazyCards on the sold corpus)
    neighbourhoods: object               # analytics.neighbourhoods.Neighbourhoods
    as_of: str                           # census day of the snapshot
    unplaced: int = 0                    # active listings without coordinates (on no map, not searchable)
    sold: pd.DataFrame = None            # sales for market statistics (stats.build_sold_frame); None when not loaded
    stats: dict = field(default_factory=dict)
    attributes: dict = field(default_factory=dict)       # mls -> [(label, "value, value")] (attribute_map)
    map: str = "active"                  # "active" (homes for sale) or "sold" (D48); engine and retrieve branch on it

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


def _any_pool(private, shared):
    """What a "pool" / "no pool" search reads (D60): True with a private or a shared pool, False only when the page says
    no pool and names no shared one, else None."""
    if private or shared:
        return True
    return False if private is False else None


def _add_derived(frame, neighbourhoods):
    """The columns both corpora derive from the joined tables, in place."""
    # a silver file written before a column existed (shared_pool, D60) still loads: the column is all unknown
    for col in ("basement_finished", "has_basement", "has_garage", "has_fireplace", "pool", "shared_pool"):
        frame[col] = [_bool_or_none(v) for v in frame[col]] if col in frame else None
    frame["any_pool"] = pd.Series([_any_pool(_bool_or_none(p), _bool_or_none(s))
                                   for p, s in zip(frame["pool"], frame["shared_pool"])], index=frame.index, dtype=object)
    frame["clean_description"] = [clean_description(d) for d in frame["description"]]
    frame["highlights"] = [_list_or_empty(v) for v in frame["highlight_tags"]]
    frame["key_facts_list"] = [_list_or_empty(v) for v in frame["key_facts"]]
    frame["school_list"] = [_schools(v) for v in frame["schools"]]
    frame["neighbourhood_name"] = [neighbourhoods.name_of(int(n)) for n in frame["neighbourhood_id"]]
    frame["has_text"] = frame["clean_description"].str.len() > 0


def _documents(frame):
    return [" ".join([row.clean_description, " ".join(row.highlights), " ".join(row.key_facts_list)])
            for row in frame.itertuples()]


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
    _add_derived(frame, neighbourhoods)

    as_of = str(frame["as_of"].dropna().max()) if "as_of" in frame and frame["as_of"].notna().any() else "unknown"
    corpus = Corpus(frame=frame, bm25=BM25(_documents(frame)), cards=[], neighbourhoods=neighbourhoods, as_of=as_of,
                    unplaced=unplaced)
    corpus.cards = [cards.render(row) for row in frame.to_dict("records")]
    corpus.attributes = attribute_map(tables.get("attributes"))
    if tables.get("sold") is not None:
        corpus.sold = stats.build_sold_frame(tables["sold"], neighbourhoods)
    corpus.stats = {"listings": len(frame), "with_text": int(frame["has_text"].sum()),
                    "with_location": int(frame["walk_score"].notna().sum()), "unplaced": unplaced,
                    "sold": 0 if corpus.sold is None else len(corpus.sold)}
    return corpus


# ---------------- sold homes (D48) ----------------------------------------------------------------------------------

AREA_NAME_SHARE = 0.2   # a Redfin area name belongs to a neighbourhood when this share of its active listings use it
# The sold sheet has no attribute table: these typed features stand in for it as evidence about one home
SOLD_ATTRIBUTES = (("heating", "Heating"), ("cooling", "Cooling"), ("direction_faces", "Direction faces"),
                   ("lot_area_sqft", "Lot area (sq ft)"))


def area_names(listings, neighbourhoods):
    """{neighbourhood id: (Redfin neighbourhood names, city names)}, each joined with " | ", learned from the active
    snapshot (sale rows carry only coordinates). A name counts for a City neighbourhood when at least AREA_NAME_SHARE
    of the active listings inside it are filed under it, or it is the most common one there, so a few stray listings
    do not drag a whole neighbourhood into another area."""
    if listings is None or not len(listings):
        return {}
    frame, _ = prepare_active_frame(listings)
    frame = nbh.with_neighbourhood(frame, neighbourhoods)
    out = {}
    for nid, group in frame.groupby("neighbourhood_id"):
        if int(nid) == nbh.UNASSIGNED_ID:
            continue
        names = []
        for column in ("neighbourhood", "city"):
            counts = group[column].dropna().astype(str).value_counts()
            kept = [name for i, (name, n) in enumerate(counts.items()) if i == 0 or n >= AREA_NAME_SHARE * len(group)]
            names.append(" | ".join(sorted(kept)))
        out[int(nid)] = tuple(names)
    return out


class LazyCards(Sequence):
    """The cards of a frame, rendered when read: a search only reads its 40 candidates, and 10k+ rendered sold cards
    would hold tens of MB for nothing (D48)."""

    def __init__(self, frame, render):
        self._frame, self._render = frame, render

    def __len__(self):
        return len(self._frame)

    def __getitem__(self, position):
        if isinstance(position, slice):
            return [self[i] for i in range(*position.indices(len(self)))]
        return self._render(self._frame.iloc[position].to_dict())


def sold_attribute_map(frame):
    """{mls: [(label, value)]} from the typed features, for questions about one sold home."""
    out = {}
    for row in frame[["mls", *[c for c, _ in SOLD_ATTRIBUTES if c in frame]]].to_dict("records"):
        values = []
        for column, label in SOLD_ATTRIBUTES:
            value = row.get(column)
            if value is None or (isinstance(value, float) and value != value) or str(value) in ("", "nan", "None"):
                continue
            values.append((label, f"{value:.0f}" if isinstance(value, float) else str(value)))
        if values:
            out[row["mls"]] = values
    return out


def _mls(values):
    return values.where(values.notna(), "").astype(str).str.strip()


def sold_rows(raw):
    """The sold month files concatenated -> one row per sale in the engine's column names. The newest page of a home
    wins, with the same rule as stats.build_sold_frame and the sold map: the last row per (property id from the URL,
    MLS) in file order."""
    pid = raw["url"].astype(str).str.extract(r"/home/(\d+)", expand=False)
    keep = ~pd.concat([pid, raw["MLS"]], axis=1).duplicated(keep="last")
    df, pid = raw[keep], pid[keep]
    column = (lambda name: df[name] if name in df else pd.Series(None, index=df.index, dtype=object))
    number = (lambda name: pd.to_numeric(column(name), errors="coerce").astype(float))
    dom = number("Days On Market" if "Days On Market" in df else "days_on_market")
    out = pd.DataFrame({
        "mls": _mls(df["MLS"]), "property_id": pid.fillna("").astype(str), "url": df["url"],
        "address": column("Address"), "photo_blob": column("photo_blob"),
        "price": number("Sold Price"), "sold_date": pd.to_datetime(column("Sold Date"), format="mixed", errors="coerce"),
        "beds": number("Number Beds"), "baths": number("Number Baths"), "days_on_market": dom,
        "property_type_name": column("Property Type"), "ptype": column("Property Type"),
        "latitude": number("latitude"), "longitude": number("longitude"),
        "diff_last": number("sold_vs_last_list"), "diff_original": number("sold_vs_original_list"),
    })
    add_asking_diffs(out)            # drops implausible differences, like the sold map
    out["ptype_group"] = out["property_type_name"].map(property_group)
    return out


def build_sold_corpus(tables, neighbourhoods=None):
    """Pure: the sold tables -> a Corpus of the same shape as the active one, most recent sale first. Same tables, same
    corpus. `tables`: "sold" (the month files concatenated), "sold_features", "sold_text", "location" and, to name
    areas, "listings" (the active snapshot; optional)."""
    neighbourhoods = neighbourhoods or nbh.load_neighbourhoods()
    frame = sold_rows(tables["sold"])
    # no coordinates: on no map. No MLS: the chat could not point the map at it. Both are counted, never silently lost
    usable = frame["latitude"].notna() & frame["longitude"].notna() & (frame["mls"] != "")
    unplaced = int((~usable).sum())
    frame = nbh.with_neighbourhood(frame[usable].copy(), neighbourhoods)

    def keyed(table):
        table = table.copy()
        table["property_id"] = table["property_id"].astype(str)
        table["mls"] = _mls(table["MLS"])
        return table.drop_duplicates(["property_id", "mls"], keep="last")

    features = keyed(tables["sold_features"])
    features = features[["property_id", "mls", *[c for c in FEATURE_COLUMNS if c in features]]]
    frame = frame.merge(features, on=["property_id", "mls"], how="left")

    text = keyed(tables["sold_text"]).rename(columns={"text": "description"})
    frame = frame.merge(text[["property_id", "mls", "description"]], on=["property_id", "mls"], how="left")

    location = tables["location"].copy()
    location["property_id"] = location["property_id"].astype(str)
    location = location.drop_duplicates("property_id", keep="last")[["property_id", *LOCATION_COLUMNS]]
    frame = frame.merge(location, on="property_id", how="left")

    names = area_names(tables.get("listings"), neighbourhoods)
    ids = [int(n) for n in frame["neighbourhood_id"]]
    frame["neighbourhood"] = [names.get(n, ("", ""))[0] for n in ids]
    frame["city"] = [names.get(n, ("", ""))[1] for n in ids]
    frame["highlight_tags"] = None
    frame["key_facts"] = None

    frame = frame.sort_values(["sold_date", "mls"], ascending=[False, True], na_position="last",
                              kind="stable").reset_index(drop=True)
    _add_derived(frame, neighbourhoods)
    last = frame["sold_date"].max()
    as_of = "unknown" if pd.isna(last) else last.date().isoformat()
    frame["as_of"] = as_of
    # nothing reads these once the derived columns exist; on 10k+ rows they are tens of MB
    frame = frame.drop(columns=["description", "schools", "highlight_tags", "key_facts"])
    corpus = Corpus(frame=frame, bm25=CompactBM25(_documents(frame)), cards=LazyCards(frame, cards.render_sold),
                    neighbourhoods=neighbourhoods, as_of=as_of, unplaced=unplaced, map="sold")
    corpus.attributes = sold_attribute_map(frame)
    corpus.sold = stats.build_sold_frame(tables["sold"], neighbourhoods)
    corpus.stats = {"listings": len(frame), "with_text": int(frame["has_text"].sum()),
                    "with_location": int(frame["walk_score"].notna().sum()), "unplaced": unplaced,
                    "sold": len(corpus.sold)}
    return corpus


def release_memory():
    """Hands memory freed by a build or a dropped corpus back to the operating system. Without it glibc and Arrow keep
    the pages, and each reload (/refresh-data) leaves the process bigger: with two corpora that matters in the 1 GiB
    container (D48). Changes no data; a platform without malloc_trim just skips it."""
    gc.collect()
    try:
        import pyarrow
        pyarrow.default_memory_pool().release_unused()
    except Exception:
        pass
    if sys.platform.startswith("linux"):
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except (OSError, AttributeError):
            pass


class CorpusLoader:
    """Loads the corpus on first `get()`, once, under a lock. `clear()` drops it; the next `get()` rebuilds it.
    One loader per map: `build` is build_corpus (homes for sale) or build_sold_corpus (sales), so neither map's tables
    are read until its own chat is used."""

    def __init__(self, fetch_tables, neighbourhoods=None, log=print, build=None):
        self._fetch = fetch_tables
        self._build = build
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
                self._corpus = (self._build or build_corpus)(self._fetch(), self._neighbourhoods)
                self.loads += 1
                memory_mb = self._corpus.frame.memory_usage(deep=True).sum() / 1e6
                what = "sales" if self._corpus.map == "sold" else "listings"
                self._log(f"search corpus: {self._corpus.size} {what} as of {self._corpus.as_of}, "
                          f"{memory_mb:.0f} MB frame, built in {time.perf_counter() - started:.1f}s")
                release_memory()          # the raw tables the build read are garbage now
            return self._corpus

    def clear(self):
        with self._lock:
            dropped, self._corpus = self._corpus is not None, None
        if dropped:
            release_memory()

