"""Azure Blob helpers shared by the pipeline stages (extract, transform, backfill).

Container redfin-data (private):
    bronze/<YYYY-MM-DD>/<MLS>.html.gz   raw page, zlib-compressed. IMMUTABLE: written once, never overwritten
                                        or edited. Blob metadata carries the url and fetch time.
    bronze/search/<YYYY-MM-DD>/<lo>_<hi>.json.gz  census: the raw homes array of one price-band search, zlib-compressed JSON,
                                        plus manifest.json (written last; says whether the day's census is complete).
                                        4 path parts, so list_bronze() and the transform never see them.
    bronze/active/<YYYY-MM-DD>/<MLS>.html.gz   detail page of a listing that was still for sale that day (same format as
                                        bronze/<day>/, but kept apart: the sold transform must never see them).
    silver/active/listings.parquet      one row per active listing we hold a detail page for, rebuilt from the above
    silver/<YYYY-MM>/listed_properties.parquet   parsed rows, rebuilt from bronze by redfin.transform.sold

Container redfin-images (each blob readable by anyone who knows its name; the file list is not):
    images/<MLS>_1.jpg | <MLS>_sv.jpg   listing photo / Street View fallback. Only photos belong in this container.
"""
import io
import json
import threading
import time
import zlib
from datetime import datetime, timezone

import pandas as pd
import requests
from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient

from redfin import config

_clients = {}   # container name -> its client
_clients_lock = threading.Lock()


def _client(name, public_access=None):
    """The client of the container `name`, connected on first use (so importing this module never needs Azure). A missing
    container is created with `public_access` (None = private)."""
    with _clients_lock:
        if name not in _clients:
            if not config.AZURE_CONN_STR:
                raise ValueError("Missing AZURE_STORAGE_CONNECTION_STRING (set it in .env at the repo root or in the environment)")
            client = BlobServiceClient.from_connection_string(config.AZURE_CONN_STR).get_container_client(name)
            if not client.exists():
                client.create_container(public_access=public_access)
            _clients[name] = client
        return _clients[name]


def container():
    """The private redfin-data container: bronze and silver."""
    return _client(config.CONTAINER_NAME)


def images_container():
    """The public redfin-images container: listing photos, and nothing else."""
    return _client(config.IMAGES_CONTAINER_NAME, public_access="blob")


# ---------------- bronze (raw, immutable) ---------------------------------

def bronze_blob_name(day, mls, prefix="bronze"):
    return f"{prefix}/{day}/{mls}.html.gz"


def put_bronze(html, mls, url, day=None, prefix="bronze"):
    """Writes one raw page. Never overwrites: returns False if this MLS is already saved for that day.
    prefix="bronze/active" keeps the detail pages of active listings apart from the sold ones."""
    day = day or datetime.now().strftime("%Y-%m-%d")
    blob = container().get_blob_client(bronze_blob_name(day, mls, prefix))
    metadata = {"url": url, "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    try:
        blob.upload_blob(zlib.compress(html.encode("utf-8")), overwrite=False, metadata=metadata)
    except ResourceExistsError:
        return False
    return True


def list_bronze():
    """Every bronze page as [(day, mls, blob_name)]."""
    out = []
    for b in container().list_blobs(name_starts_with="bronze/"):
        parts = b.name.split("/")
        if len(parts) == 3 and parts[2].endswith(".html.gz"):
            out.append((parts[1], parts[2][:-len(".html.gz")], b.name))
    return out


def read_bronze(blob_name):
    """The decompressed HTML of one bronze page."""
    data = container().get_blob_client(blob_name).download_blob().readall()
    return zlib.decompress(data).decode("utf-8")


# ---------------- bronze/search (census of active listings) -----------------

def search_blob_name(day, name):
    return f"bronze/search/{day}/{name}"


def put_search_blob(day, name, payload, overwrite=False):
    """Writes one census blob (a slice's raw homes array, or manifest.json). Returns False if it already exists."""
    data = zlib.compress(json.dumps(payload, separators=(",", ":")).encode("utf-8")) if name != "manifest.json"         else json.dumps(payload, indent=1).encode("utf-8")
    try:
        container().get_blob_client(search_blob_name(day, name)).upload_blob(data, overwrite=overwrite)
    except ResourceExistsError:
        return False
    return True


def read_search_blob(day, name):
    """The decoded payload of a census blob, or None when it does not exist."""
    blob = container().get_blob_client(search_blob_name(day, name))
    if not blob.exists():
        return None
    data = blob.download_blob().readall()
    return json.loads(data if name == "manifest.json" else zlib.decompress(data))


def list_search_days():
    """Days that have a census manifest, oldest first."""
    return sorted(b.name.split("/")[2] for b in container().list_blobs(name_starts_with="bronze/search/")
                  if b.name.endswith("/manifest.json"))


def list_active_pages(day):
    """{MLS: blob name} of the active-listing detail pages saved on `day`."""
    prefix = f"bronze/active/{day}/"
    return {b.name[len(prefix):-len(".html.gz")]: b.name
            for b in container().list_blobs(name_starts_with=prefix) if b.name.endswith(".html.gz")}


def list_active_pages_all():
    """Every active-listing detail page of every day, as [(day, MLS, blob name)]."""
    out = []
    for b in container().list_blobs(name_starts_with="bronze/active/"):
        parts = b.name.split("/")
        if len(parts) == 4 and parts[3].endswith(".html.gz"):
            out.append((parts[2], parts[3][:-len(".html.gz")], b.name))
    return out


def newest_page_per_mls(entries, upto_day=None):
    """[(day, MLS, blob)] -> {MLS: (day, blob)}, the newest page of each MLS. Pure.
    Pages after `upto_day` (YYYY-MM-DD) are ignored, so rebuilding for an older census day gives the same rows as then."""
    newest = {}
    for day, mls, blob in entries:
        if upto_day is not None and day > upto_day:
            continue
        if mls not in newest or day > newest[mls][0]:
            newest[mls] = (day, blob)
    return newest


def bronze_url_metadata(blob_name):
    return container().get_blob_client(blob_name).get_blob_properties().metadata.get("url")


# ---------------- images --------------------------------------------------

IMAGE_WORKERS = 8
_existing_images = set()


def load_existing_images():
    _existing_images.update(b.name for b in images_container().list_blobs(name_starts_with="images/"))
    return _existing_images


def image_blob_name(mls, kind="listing"):
    return f"images/{mls}_{'sv' if kind == 'streetview' else '1'}.jpg"


def upload_image(mls, image_url, kind="listing", retries=3):
    """Uploads one image. Returns the blob name only if the image is really in Azure, else None."""
    blob_name = image_blob_name(mls, kind)
    if blob_name in _existing_images:
        return blob_name

    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(image_url, timeout=20)
            # Only accept real JPEGs (not an HTML error page that happens to be HTTP 200)
            if resp.status_code == 200 and resp.content[:3] == b"\xff\xd8\xff":
                images_container().get_blob_client(blob_name).upload_blob(resp.content, overwrite=True)
                _existing_images.add(blob_name)
                return blob_name
            print(f"   -> Image {mls} ({kind}): HTTP {resp.status_code} (attempt {attempt}/{retries})")
        except Exception as e:
            print(f"   -> Image {mls} ({kind}) failed (attempt {attempt}/{retries}): {e}")
        time.sleep(attempt)  # simple backoff
    return None


# ---------------- parquet -------------------------------------------------

def read_parquet(blob_name):
    return pd.read_parquet(io.BytesIO(container().get_blob_client(blob_name).download_blob().readall()))


def write_parquet(df, blob_name):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    container().upload_blob(name=blob_name, data=buf, overwrite=True)


def list_silver(prefix="silver/"):
    return [b.name for b in container().list_blobs(name_starts_with=prefix)
            if b.name.endswith("listed_properties.parquet")]
