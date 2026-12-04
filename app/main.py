from flask import Flask, Response, render_template, request, jsonify, send_file, send_from_directory, redirect
import hmac
import os
import duckdb
import pandas as pd
import numpy as np
import sys
import traceback
from dotenv import load_dotenv
from flask_compress import Compress
from werkzeug.middleware.proxy_fix import ProxyFix

# Page-view counting for the sold map (docs/ANALYTICS.md). Imported as a package module under gunicorn (app.main:app)
# and as a plain module under `python app/main.py`, where only the app/ folder is on the path.
try:
    from . import accounts, allowance, analytics, chat, favourites, free_chat, ratelimit, searches
except ImportError:
    import accounts
    import allowance
    import analytics
    import chat
    import favourites
    import free_chat
    import ratelimit
    import searches

# The Redfin pipeline package (pip install -e redfin). These routes only read what it writes to Azure.
from redfin import config as redfin_config
from redfin.analytics import neighbourhoods as nbh
from redfin.analytics.drawn_area import clean_polygon, inside
from redfin.analytics.active_filters import (apply_active_filters, beds_mask, haversine_km, plausible_price_ratio,
                                             prepare_active_frame)
from redfin.analytics.property_types import property_group
from redfin.analytics.sale_curve import sale_curve
from redfin.analytics.sale_filters import add_asking_diffs, apply_sale_filters

# Windows consoles default to cp1252 and crash on the emoji in our log lines
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# ---------------- Config --------------------------------------------------
load_dotenv()

# Azure Storage Helper Config
AZURE_CONN_STR = redfin_config.AZURE_CONN_STR
CONTAINER_NAME = redfin_config.CONTAINER_NAME
BASE_IMG_URL = redfin_config.PUBLIC_BLOB_URL
SILVER_PREFIX = os.getenv("SILVER_PREFIX", "silver")  # e.g. SILVER_PREFIX=silver_v2 to preview a rebuilt silver

# DuckDB Setup
con = duckdb.connect(database=":memory:")

def photo_url(blob):
    """Public image URL for a photo_blob path, or None when the scraper stored no real path
    (null, empty, or the literal strings 'None' / 'nan')."""
    if blob is None or pd.isna(blob):
        return None
    blob = str(blob).strip()
    if blob in ("", "None", "nan"):
        return None
    return f"{BASE_IMG_URL}{blob}"

def create_empty_view():
    """Empty 'properties' view so the API endpoints still work without data."""
    con.execute("CREATE OR REPLACE VIEW properties AS SELECT CAST(NULL AS DOUBLE) as latitude, CAST(NULL AS DOUBLE) as longitude, CAST(NULL AS DOUBLE) as \"Sold Price\", CAST(NULL AS VARCHAR) as \"Sold Date\", CAST(NULL AS VARCHAR) as \"Address\", CAST(NULL AS VARCHAR) as MLS, CAST(NULL AS DOUBLE) as \"Number Beds\", CAST(NULL AS DOUBLE) as \"Number Baths\", CAST(NULL AS VARCHAR) as url, CAST(NULL AS VARCHAR) as photo_blob, CAST(NULL AS DOUBLE) as \"Days On Market\", CAST(NULL AS DOUBLE) as sold_vs_last_list, CAST(NULL AS DOUBLE) as sold_vs_original_list, CAST(NULL AS VARCHAR) as \"Property Type\", CAST(NULL AS VARCHAR) as photo_type WHERE 1=0")

def load_data():
    global con
    try:
        from azure.storage.blob import BlobServiceClient
        import io
        
        # 1. Connect to Azure using Python SDK (Reliable on Heroku)
        if not AZURE_CONN_STR:
             print("⚠️ AZURE_STORAGE_CONNECTION_STRING not found. Running in offline/empty mode.")
             create_empty_view()
             return False, "Missing Connection String"

        blob_service_client = BlobServiceClient.from_connection_string(AZURE_CONN_STR)
        container_client = blob_service_client.get_container_client(CONTAINER_NAME)
        
        # 2. Iterate to find ALL 'listed_properties.parquet' files in silver/
        print(f"🔍 Searching for parquet files in '{SILVER_PREFIX}/'...")
        blobs = container_client.list_blobs(name_starts_with=f"{SILVER_PREFIX}/")
        
        dfs = []
        for blob in blobs:
            if blob.name.endswith("listed_properties.parquet"):
                print(f"   -> Found: {blob.name}")
                blob_client = container_client.get_blob_client(blob.name)
                data = blob_client.download_blob().readall()
                
                # Load into Pandas (BytesIO)
                df_chunk = pd.read_parquet(io.BytesIO(data))
                dfs.append(df_chunk)
                    
        if dfs:
            # 3. Combine all dataframes
            full_df = pd.concat(dfs, ignore_index=True)
            
            # Deduplicate on the listing key (property id from the URL + MLS). MLS alone is not enough: it can be
            # empty, and older silver files have no property_id column.
            property_ids = full_df["url"].str.extract(r"/home/(\d+)", expand=False)
            full_df = full_df[~pd.concat([property_ids, full_df["MLS"]], axis=1).duplicated(keep="last")]
            # Older silver files lack columns added later
            for col in ("photo_type", "sold_vs_last_list", "sold_vs_original_list"):
                if col not in full_df.columns:
                    full_df[col] = None
            
            # 4. Register as DuckDB View
            con.register('df_parquet_view', full_df)
            con.execute("CREATE OR REPLACE VIEW properties AS SELECT * FROM df_parquet_view")
            print(f"✅ Registered 'properties' view with {len(full_df)} rows (merged from {len(dfs)} files).")
            return True, f"Loaded {len(full_df)} rows from {len(dfs)} files"
        else:
            print("⚠️ No parquet files found in Azure 'silver/' folder.")
            create_empty_view()
            return False, "No parquet files found"

    except Exception as e:
        sys.stderr.write(f"CRITICAL ERROR loading data from Azure: {e}\n{traceback.format_exc()}\n")
        # Create empty table as fallback
        try:
             create_empty_view()
        except:
            pass
        return False, str(e)

# Initial Load
load_data()

# ---------------- Active listings ------------------------------------------
# One row per active listing we hold a detail page for (redfin.transform.active). Kept apart from the sold
# 'properties' view: those rows are sales, these are asking prices.
ACTIVE_BLOB = os.getenv("ACTIVE_BLOB", "silver/active/listings.parquet")
ACTIVE_COLUMNS = ["mls", "status", "address", "list_price", "beds", "baths", "latitude", "longitude", "url", "photo_blob",
                  "property_type_name", "days_on_market", "cumulative_dom", "original_price", "price_changes",
                  "last_change_amount", "last_change_pct", "last_change_date", "last_change_direction",
                  "price_vs_original", "as_of"]
active_df = pd.DataFrame(columns=ACTIVE_COLUMNS)
_active_frame = None   # the snapshot made ready to filter, with neighbourhood ids; rebuilt after every reload
_active_unplaced = 0   # active listings with no coordinates (on no map, so not in the frame)


def load_active_data():
    """Reloads the active-listing snapshot from Azure into memory. An empty frame when it is missing."""
    global active_df, _active_frame
    _active_frame = None
    try:
        from azure.storage.blob import BlobServiceClient
        import io
        if not AZURE_CONN_STR:
            active_df = pd.DataFrame(columns=ACTIVE_COLUMNS)
            return False, "Missing Connection String"
        container_client = BlobServiceClient.from_connection_string(AZURE_CONN_STR).get_container_client(CONTAINER_NAME)
        blob = container_client.get_blob_client(ACTIVE_BLOB)
        if not blob.exists():
            active_df = pd.DataFrame(columns=ACTIVE_COLUMNS)
            return False, f"{ACTIVE_BLOB} not found"
        df = pd.read_parquet(io.BytesIO(blob.download_blob().readall()))
        for col in ACTIVE_COLUMNS:
            if col not in df.columns:
                df[col] = None
        active_df = df
        print(f"✅ Loaded {len(df)} active listings from {ACTIVE_BLOB}")
        return True, f"Loaded {len(df)} active listings"
    except Exception as e:
        sys.stderr.write(f"ERROR loading active listings: {e}\n{traceback.format_exc()}\n")
        active_df = pd.DataFrame(columns=ACTIVE_COLUMNS)
        return False, str(e)


load_active_data()


def sanitize_json(obj):
    """numpy / NaN / dates -> plain JSON values."""
    if isinstance(obj, dict):
        return {k: sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_json(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        return None if np.isnan(obj) or np.isinf(obj) else float(obj)
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    if obj is pd.NA or obj is pd.NaT:
        return None
    return obj


# ---------------- App -----------------------------------------------------

app = Flask(__name__, template_folder="../templates", static_folder="../static")

# The Container Apps ingress is one proxy (Envoy) between the visitor and this app. It appends the address it saw to
# X-Forwarded-For, so with PROXY_HOPS = 1 the LAST entry is the real visitor, and anything a visitor put in the header
# themselves sits before it and is ignored. Trusting more hops than there are proxies would let a visitor choose their own
# address; fewer would give the proxy's address (every visitor the same). Change it if a CDN is ever put in front.
# Only the client address is taken from the proxy: the host and scheme are left alone (MAP_HOSTS below, redirect()).
# It also means request.remote_addr is the visitor, which _refresh_allowed() is fine with: it only needs "not loopback".
PROXY_HOPS = 1
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=PROXY_HOPS, x_proto=0, x_host=0, x_port=0, x_prefix=0)

# Compresses text responses (HTML, CSS, JS, JSON) for browsers that accept it: the map's data shrinks to a fraction.
# The GeoJSON type is not in the library's default list. Files sent from disk need to be named in the "conditional"
# list, or a browser re-checking its cached copy would download it again instead of getting "304 Not Modified".
app.config["COMPRESS_MIMETYPES"] = ["text/html", "text/css", "text/plain", "text/xml", "text/javascript",
                                    "application/javascript", "application/json", "application/geo+json",
                                    "image/svg+xml"]
app.config["COMPRESS_STREAMING_ENDPOINT_CONDITIONAL"] = ["static", "neighbourhood_boundaries", "serve_static_html"]
Compress(app)

# User accounts (app/accounts.py, D51): the session cookie is signed with SECRET_KEY, so a restart keeps people signed in.
accounts.configure_session(app, accounts.secret_key_from_env())
account_service = accounts.AccountService.from_env(app.secret_key)
app.register_blueprint(accounts.make_blueprint(account_service))

# The listing chat (app/chat.py, D35): /ask routes for signed-in users and, within limits, a few free questions for
# signed-out visitors (app/free_chat.py, D58); nothing loads until a turn passed those checks. Each user's
# spend is kept in the accounts' storage (`userspend`, D52), so a restart keeps it.
chat_service = chat.ChatService.from_env(current_user=account_service.current_user,
                                         allowance=allowance.Allowance(account_service.store),
                                         free=free_chat.FreeChat.from_env(account_service.sign, account_service.turnstile))
app.register_blueprint(chat.make_blueprint(chat_service))

# How often one visitor may call the four data routes, counted together (D30). Far above what using a map sends (one
# request per click or released slider, two in Neighbourhood mode): it stops floods, not a patient scraper. 0 = no limit.
DATA_REQUESTS_PER_MINUTE = int(os.getenv("DATA_REQUESTS_PER_MINUTE", "120"))
data_limiter = ratelimit.RateLimiter(DATA_REQUESTS_PER_MINUTE)
limit_data = ratelimit.limited(data_limiter)

# On the real-estate domain the front door is the sold map. The portfolio home page is still served on any other host
# (local development, the long azurecontainerapps.io address) and at /index.html.
MAP_HOSTS = ("quartierinsights.ca", "www.quartierinsights.ca")


def is_map_host():
    return request.host.split(":")[0].lower() in MAP_HOSTS


@app.after_request
def count_map_pageview(response):
    """Counts a view of the sold map (analytics.TRACKED_PATHS). On the map hosts "/" answers 301 and the visit is counted
    at /ottawa_map; on any other host "/" is the portfolio home page, which is not counted."""
    if request.path != "/" or is_map_host():
        analytics.track_request(request, response)
    return response


@app.route("/")
def home():
    if is_map_host():
        # A relative Location, so the browser keeps https (behind Azure's proxy this app only sees http).
        # Permanent (301), so search engines list /ottawa_map; browsers may reuse the answer for a day only, which
        # leaves "/" free to become its own page later.
        response = redirect("/ottawa_map", code=301)
        response.autocorrect_location_header = False
        response.headers["Cache-Control"] = "public, max-age=86400"
        return response
    return render_template("index.html")

def _refresh_allowed():
    """Who may call /refresh-data. REFRESH_TOKEN set (the deployed app): the caller must send it in the X-Refresh-Token
    header. REFRESH_TOKEN not set (local development): only this machine. Behind Azure's proxy the caller is never
    loopback, so a deployed app that lost its secret refuses everyone instead of accepting anyone."""
    token = os.environ.get("REFRESH_TOKEN", "")
    if token:
        return hmac.compare_digest(request.headers.get("X-Refresh-Token", ""), token)
    return request.remote_addr in ("127.0.0.1", "::1")

@app.route("/refresh-data", methods=["POST"])
def refresh_data():
    """Trigger a data reload from Azure without restarting (called by redfin.run.daily after the daily pipeline)"""
    global _sold_frame, _sold_by_mls
    if not _refresh_allowed():
        return jsonify({"success": False, "message": "forbidden"}), 403
    success, msg = load_data()
    _sold_frame = None  # the sold frame (map, curve, neighbourhoods) is rebuilt from the reloaded data
    _sold_by_mls = None  # and the favourites' sold lookup
    active_ok, active_msg = load_active_data()
    chat_service.clear()  # the listing chat reloads its tables on its next authorised turn (it never loads at start)
    return jsonify({"success": success, "message": msg, "active": {"success": active_ok, "message": active_msg}})

@app.route("/points.json")
def points():
    """What the sold map needs before its first /filtered-points answer: every location that has a sale (one entry each,
    to create the markers) and the first and last sale dates (for the date slider). No listing details: those come from
    /filtered-points, for the area and period being looked at."""
    try:
        locations = sold_frame()[["latitude", "longitude"]].dropna().drop_duplicates()

        # Get the actual date range from the data
        date_range = {"min_date": None, "max_date": None}
        try:
            dates_df = con.execute("""
                SELECT "Sold Date" FROM properties
                WHERE "Sold Date" IS NOT NULL AND "Sold Date" != ''
            """).fetchdf()
            if not dates_df.empty:
                parsed = pd.to_datetime(dates_df["Sold Date"], format="mixed", dayfirst=False, errors="coerce")
                parsed = parsed.dropna()
                if not parsed.empty:
                    date_range["min_date"] = parsed.min().strftime("%Y-%m-%d")
                    date_range["max_date"] = parsed.max().strftime("%Y-%m-%d")
        except Exception as e:
            sys.stderr.write(f"Date range error: {e}\n")

        return jsonify({"points": locations.to_dict(orient="records"), "date_range": date_range})

    except Exception as e:
        sys.stderr.write(f"ERROR in points: {str(e)}\n{traceback.format_exc()}\n")
        return jsonify({"error": str(e)}), 500


@app.route("/ottawa_map")
def ottawa_map():
    return render_template("ottawa_map.html", chat_max_message=chat.MAX_MESSAGE)

@app.route("/ottawa_active")
def ottawa_active():
    return render_template("ottawa_active.html", chat_max_message=chat.MAX_MESSAGE)

# ---------------- Search engines -------------------------------------------
# The one address search engines should list; each map template repeats it in its canonical and social preview tags.
SITE_URL = "https://quartierinsights.ca"
SITEMAP_PATHS = ("/ottawa_map", "/ottawa_active")


@app.route("/robots.txt")
def robots_txt():
    """Everything may be crawled: search engines run the pages' scripts, which call the data routes."""
    return Response(f"User-agent: *\nAllow: /\n\nSitemap: {SITE_URL}/sitemap.xml\n", mimetype="text/plain")


@app.route("/sitemap.xml")
def sitemap_xml():
    urls = "".join(f"  <url><loc>{SITE_URL}{path}</loc></url>\n" for path in SITEMAP_PATHS)
    return Response('<?xml version="1.0" encoding="UTF-8"?>\n'
                    f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n{urls}</urlset>\n',
                    mimetype="application/xml")


# Restoring: Serve other HTML files (menu_bar, Contact, etc.)
@app.route("/<path:filename>", methods=["GET"])
def serve_static_html(filename):
    response = send_from_directory("../templates", filename)
    if is_map_host():
        # The portfolio pages are also published on GitHub Pages: keep this domain's search results about the maps
        response.headers["X-Robots-Tag"] = "noindex"
    return response

@app.route("/update-coordinates", methods=["POST"])
def update_coordinates():
    # Placeholder for coordinate updates
    data = request.get_json()
    print("Received coordinates:", data)
    return jsonify(success=True, received=data)

def sanitize_numbers(obj):
    """numpy numbers -> plain ints / floats and NaN / inf -> None, in nested dicts and lists. Leaves everything else
    (e.g. timestamps, which Flask serializes as HTTP dates that the page parses) as it is."""
    if isinstance(obj, (np.integer, int)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        if np.isnan(obj) or np.isinf(obj):
            return None
        return float(obj)
    if isinstance(obj, dict):
        return {k: sanitize_numbers(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_numbers(v) for v in obj]
    return obj


# ---------------- Sold sales: one frame, one filter path, two ways to pick an area ---------------------------
# The sold map picks the sales to show in one of two ways: a circle the user drags (center + radius) or a fixed Ottawa
# neighbourhood (an id from redfin.analytics.neighbourhoods). Both go through the same steps in /filtered-points:
# area -> filters (redfin.analytics.sale_filters) -> points + summary, and the per-neighbourhood summary applies the same
# filters, so the numbers always agree.
DEFAULT_CENTER = [45.4215, -75.6972]  # Ottawa
DEFAULT_RADIUS_KM = 5
# The most sales one /filtered-points answer lists, so a single request cannot copy the whole data set (the page says
# when it hits this). A radius limit would not do that: 30 km around downtown already holds nearly every sale.
MAX_SOLD_POINTS = 5000

SOLD_SELECT = """
    SELECT latitude, longitude, "Sold Price" AS price, "Sold Date" AS sold_date, "Address" AS address, MLS AS mls,
           "Number Beds" AS beds, "Number Baths" AS baths, url, photo_blob, "Days On Market" AS dom,
           sold_vs_last_list AS diff_last, sold_vs_original_list AS diff_original, "Property Type" AS ptype, photo_type
    FROM properties
    WHERE latitude IS NOT NULL AND longitude IS NOT NULL
"""

_sold_frame = None   # built once per data load; refresh_data() clears it
_sold_unplaced = 0   # sales with no coordinates: on no map, so not in the frame (shown as a note, never silently lost)


def get_neighbourhoods():
    """The neighbourhood boundaries (parsed once). Raises when the file is missing or broken."""
    return nbh.load_neighbourhoods()


def sold_frame():
    """Every sale that has coordinates, ready to filter: numeric columns, parsed dates, the asking-price differences
    and the neighbourhood id of each sale. Built once per data load and cached (refresh_data() clears it), so the
    point-in-polygon test never runs per request. Callers must not change it: filtering returns copies."""
    global _sold_frame, _sold_unplaced
    if _sold_frame is None:
        df = con.execute(SOLD_SELECT).fetchdf()
        for col in ("latitude", "longitude", "price", "beds", "baths", "dom"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["sold_date"] = pd.to_datetime(df["sold_date"], format="mixed", errors="coerce")
        add_asking_diffs(df)
        try:
            df = nbh.with_neighbourhood(df, get_neighbourhoods())
        except Exception as e:  # circle mode must keep working without the boundary file
            sys.stderr.write(f"ERROR assigning neighbourhoods: {e}\n{traceback.format_exc()}\n")
            df["neighbourhood_id"] = nbh.UNASSIGNED_ID
        _sold_unplaced = int(con.execute(
            "SELECT count(*) FROM properties WHERE latitude IS NULL OR longitude IS NULL").fetchone()[0])
        _sold_frame = df
    return _sold_frame


def active_frame():
    """Every active listing that has coordinates, ready to filter: numeric columns and the neighbourhood id of each
    listing. Built once per snapshot load and cached (load_active_data() clears it). Callers must not change it:
    selecting and filtering return copies."""
    global _active_frame, _active_unplaced
    if _active_frame is None:
        df, _active_unplaced = prepare_active_frame(active_df)
        try:
            df = nbh.with_neighbourhood(df, get_neighbourhoods())
        except Exception as e:  # circle mode must keep working without the boundary file
            sys.stderr.write(f"ERROR assigning neighbourhoods to active listings: {e}\n{traceback.format_exc()}\n")
            df["neighbourhood_id"] = nbh.UNASSIGNED_ID
        _active_frame = df
    return _active_frame


# ---------------- Favourites (app/favourites.py, D53) ----------------------------------------------------------------
_sold_by_mls = None   # MLS -> {"price", "date"} of the sold data, built once per data load (refresh_data() clears it)


def active_cards(mls_list):
    """{mls: card} for the listings of today's active snapshot among mls_list: what a favourite copies at save time,
    and today's price for its status. Rows without coordinates count too (they are active, just not on the map)."""
    wanted = {str(m) for m in mls_list}
    df = active_df[active_df["mls"].astype(str).isin(wanted)]
    if df.empty:
        return {}
    names = {}
    try:
        frame = active_frame()
        hoods = get_neighbourhoods()
        for mls, nid in zip(frame["mls"].astype(str), frame["neighbourhood_id"]):
            if mls in wanted and nid != nbh.UNASSIGNED_ID:
                names[mls] = hoods.name_of(nid)
    except Exception as e:  # the cards still work without the boundary file
        sys.stderr.write(f"ERROR naming favourites' neighbourhoods: {e}\n")
    cards = {}
    for row in df.to_dict(orient="records"):
        mls = str(row["mls"])
        clean = {k: (None if v is None or (isinstance(v, float) and v != v) else v) for k, v in row.items()}
        cards[mls] = {"address": clean.get("address"), "price": clean.get("list_price"), "beds": clean.get("beds"),
                      "baths": clean.get("baths"), "ptype": clean.get("property_type_name"),
                      "photo": photo_url(clean.get("photo_blob")), "url": clean.get("url"),
                      "neighbourhood": names.get(mls), "dom": clean.get("days_on_market")}
    return cards


def sold_by_mls(mls_list):
    """{mls: {"price", "date" (YYYY-MM-DD)}} for the sales among mls_list (the latest sale when an MLS has several)."""
    global _sold_by_mls
    if _sold_by_mls is None:
        df = con.execute('SELECT MLS AS mls, "Sold Price" AS price, "Sold Date" AS sold_date FROM properties '
                         "WHERE MLS IS NOT NULL AND MLS <> ''").fetchdf()
        df["price"] = pd.to_numeric(df["price"], errors="coerce")
        df["sold_date"] = pd.to_datetime(df["sold_date"], format="mixed", errors="coerce")
        df = df.sort_values("sold_date", na_position="first").drop_duplicates("mls", keep="last")
        _sold_by_mls = {str(r.mls): {"price": None if pd.isna(r.price) else float(r.price),
                                     "date": None if pd.isna(r.sold_date) else r.sold_date.date().isoformat()}
                        for r in df.itertuples()}
    return {str(m): _sold_by_mls[str(m)] for m in mls_list if str(m) in _sold_by_mls}


favourite_service = favourites.Favourites(account_service.store, active_cards, sold_by_mls)
app.register_blueprint(favourites.make_blueprint(favourite_service, account_service.current_user))

# ---------------- Saved searches (app/searches.py, D54) ---------------------------------------------------------------
saved_search_service = searches.Searches(account_service.store, chat_service, active_cards, app.secret_key,
                                         neighbourhoods=get_neighbourhoods)
app.register_blueprint(searches.make_blueprint(saved_search_service, account_service.current_user))


def parse_area(data):
    """The area a request asks for, as a dict: {"type": "circle", "center": (lat, lng), "radius_km": r},
    {"type": "neighbourhood", "id": n} or {"type": "polygon", "points": [[lat, lng], ...]} (drawn on the map, D59;
    checked by analytics.drawn_area). Accepts the new `area` object and the old top-level `center` / `radius_km`
    (which the page sent before neighbourhoods existed). Raises ValueError for anything else."""
    area = data.get("area")
    if area is None:
        area = {"type": "circle", "center": data.get("center", DEFAULT_CENTER),
                "radius_km": data.get("radius_km", DEFAULT_RADIUS_KM)}
    if not isinstance(area, dict):
        raise ValueError("area must be an object")
    kind = area.get("type")
    if kind == "circle":
        try:
            lat, lng = area.get("center", DEFAULT_CENTER)
            return {"type": "circle", "center": (float(lat), float(lng)),
                    "radius_km": float(area.get("radius_km", DEFAULT_RADIUS_KM))}
        except (TypeError, ValueError):
            raise ValueError("a circle needs center [lat, lng] and radius_km")
    if kind == "neighbourhood":
        try:
            nid = int(area["id"])
        except (KeyError, TypeError, ValueError):
            raise ValueError("a neighbourhood area needs an integer id")
        if nid not in get_neighbourhoods():
            raise ValueError(f"unknown neighbourhood id {nid}")
        return {"type": "neighbourhood", "id": nid}
    if kind == "polygon":
        return {"type": "polygon", "points": clean_polygon(area.get("points"))}   # DrawnAreaError is a ValueError
    if kind == "all":   # the whole snapshot: the listing chat restricts the listings itself (mls_in)
        return {"type": "all"}
    raise ValueError(f"unknown area type {kind!r} (use 'circle', 'neighbourhood', 'polygon' or 'all')")


def select_area(df, area):
    """The sales of `df` inside the parsed area."""
    if area["type"] == "all":
        return df
    if area["type"] == "neighbourhood":
        return df[df["neighbourhood_id"] == area["id"]]
    if df.empty:
        return df
    if area["type"] == "polygon":
        return df[inside(area["points"], df["latitude"], df["longitude"])]
    lat, lng = area["center"]
    return df[haversine_km(lng, lat, df["longitude"], df["latitude"]) <= area["radius_km"]]


def listing_extent(df):
    """[[south, west], [north, east]] around every listing of `df`, or None without any: how far the map can be moved."""
    spots = df[["latitude", "longitude"]].dropna()
    if spots.empty:
        return None
    low, high = spots.min(), spots.max()
    return [[float(low["latitude"]), float(low["longitude"])], [float(high["latitude"]), float(high["longitude"])]]


@app.route("/neighbourhood-boundaries.geojson")
def neighbourhood_boundaries():
    """The neighbourhood polygons (id + name), the same file the server uses to place the sales."""
    return send_file(redfin_config.NEIGHBOURHOODS_FILE, mimetype="application/geo+json", max_age=86400)


@app.route("/neighbourhood-summary", methods=["POST"])
@limit_data
def neighbourhood_summary():
    """One row per neighbourhood (plus the unassigned bucket) for the sales that pass `filters`: the table and the
    choropleth. Body: {"filters": {...}} (the same filters as /filtered-points). Every row has `n`; rows below
    `min_sample` carry low_sample = true so the page can grey them out."""
    try:
        data = request.get_json(silent=True) or {}
        df = apply_sale_filters(sold_frame(), data.get("filters") or {})
        rows = nbh.aggregate(df, get_neighbourhoods())
        return jsonify(sanitize_json({"rows": rows, "min_sample": nbh.MIN_SAMPLE, "total": int(len(df)),
                                      "no_coordinates": _sold_unplaced}))
    except Exception as e:
        sys.stderr.write(f"ERROR in neighbourhood_summary: {e}\n{traceback.format_exc()}\n")
        return jsonify({"error": str(e)}), 500


@app.route("/active-neighbourhood-summary", methods=["POST"])
@limit_data
def active_neighbourhood_summary():
    """The active map's twin of /neighbourhood-summary: one row per neighbourhood (plus the unassigned bucket) for the
    active listings that pass `filters` (the /active-points filters, plus `changes`). Rows below `min_sample` carry
    low_sample = true; the listing count `n` is always exact, so the page can colour by it whatever the sample."""
    try:
        data = request.get_json(silent=True) or {}
        frame = active_frame()
        df = apply_active_filters(frame, data.get("filters") or {})
        rows = nbh.aggregate_active(df, get_neighbourhoods())
        return jsonify(sanitize_json({"rows": rows, "min_sample": nbh.ACTIVE_MIN_SAMPLE, "total": int(len(df)),
                                      "no_coordinates": _active_unplaced}))
    except Exception as e:
        sys.stderr.write(f"ERROR in active_neighbourhood_summary: {e}\n{traceback.format_exc()}\n")
        return jsonify({"error": str(e)}), 500


@app.route("/filtered-points", methods=["POST"])
@limit_data
def filtered_points():
    """The sales in an area that pass the filters, and their summary. The area is a circle or a neighbourhood:
    {"area": {"type": "circle", "center": [lat, lng], "radius_km": r}} or {"area": {"type": "neighbourhood", "id": n}}.
    The old body (top-level `center` and `radius_km`) still means a circle.

    At most MAX_SOLD_POINTS sales come back, the newest ones, and `truncated` says when some were left out. The summary
    (counts, averages, months) is always computed over every sale that matches.

    "mls_in" (a list of at most MAX_MLS_IN MLS numbers) keeps only those sales: how the sold map's chat shows its results
    (D48), like /active-points. It only narrows what the area and filters already give."""
    try:
        data = request.get_json(silent=True) or {}
        try:
            area = parse_area(data)
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        df = apply_sale_filters(select_area(sold_frame(), area), data.get("filters", {}))
        # The sold chat's results (D48): only these sales. The MLS numbers come from the chat's own search, so this shows
        # nothing a visitor could not already see on the map; it only narrows. Capped like the chat's own list.
        mls_in = data.get("mls_in")
        if mls_in is not None:
            if not isinstance(mls_in, list) or len(mls_in) > MAX_MLS_IN:
                return jsonify({"error": f"mls_in must be a list of at most {MAX_MLS_IN} MLS numbers"}), 400
            df = df[df["mls"].astype(str).isin({str(m) for m in mls_in})]

        # ---------------- Response Preparation ----------------------------

        truncated = len(df) > MAX_SOLD_POINTS
        listed = df
        if truncated:
            listed = df.sort_values("sold_date", ascending=False, na_position="last", kind="stable").head(MAX_SOLD_POINTS)
        # Construct Image URL
        listed = listed.assign(photo=listed["photo_blob"].apply(photo_url))

        # Select Output Columns
        out_cols = [
            "latitude", "longitude", "price", "sold_date", "address", "mls",
            "beds", "baths", "url", "photo", "photo_type", "dom", "ptype",
            "diff_last", "diff_original", "diff_pct_last", "diff_pct_original"
        ]
        # Valid columns only
        out_cols = [c for c in out_cols if c in listed.columns]

        points_df = listed[out_cols].dropna(subset=["latitude", "longitude"])

        # Clean NaNs for JSON (Must cast to object to hold None)
        points_df = points_df.astype(object).where(pd.notnull(points_df), None)
        points = points_df.to_dict(orient="records")

        # Summary Stats (By Month)
        if not df["sold_date"].isna().all():
            df["month"] = df["sold_date"].dt.to_period("M").astype(str).where(df["sold_date"].notna())
            grouped = df.groupby("month")
            by_month = (
                grouped.size().to_frame("count")
                .join(grouped["price"].mean().to_frame("avg_price"))
                .join(grouped["dom"].mean().to_frame("avg_dom"))
                .join(grouped["diff_pct_last"].mean().to_frame("avg_diff_pct_last"))
                .join(grouped["diff_pct_original"].mean().to_frame("avg_diff_pct_original"))
                .reset_index()
                .fillna(0)
                .to_dict(orient="records")
            )
        else:
            by_month = []

        summary = {
            "count": int(len(df)), # ensure int
            "average_price": round(df["price"].mean(), 2) if not df.empty else None,
            "avg_dom": round(df["dom"].mean(), 1) if not df.empty else None,
            "avg_diff_pct_last": round(df["diff_pct_last"].mean(), 2) if not df.empty else None,
            "avg_diff_pct_original": round(df["diff_pct_original"].mean(), 2) if not df.empty else None,
            "min_price": df["price"].min() if not df.empty else None,
            "max_price": df["price"].max() if not df.empty else None,
            "by_month": by_month,
        }

        response = {"points": sanitize_numbers(points), "summary": sanitize_numbers(summary), "truncated": truncated}
        if area["type"] == "neighbourhood":
            response["area"] = {"type": "neighbourhood", "id": area["id"], "name": get_neighbourhoods().name_of(area["id"])}
        return jsonify(response)

    except Exception as e:
        sys.stderr.write(f"ERROR in filtered_points: {str(e)}\n{traceback.format_exc()}\n")
        return jsonify({"error": str(e)}), 500

# The "how long do homes like these take to sell" curve is built from the sold data the sold map reads (the
# same sold_frame() as above), over the last SOLD_WINDOW_DAYS days of sales.
SOLD_WINDOW_DAYS = 180


def comparable_sales(area, filters):
    """Days on market of the recent sales inside the area (a circle or a neighbourhood, see parse_area) that pass the
    price, beds and property-type filters.

    The window is the SOLD_WINDOW_DAYS days ending on the latest sale in the data (not today's date, so it is the
    same for everyone and it still has sales when the sold scrape is a few days behind). Returns
    (days_on_market list, window_start, window_end); the dates are None when there is no sold data.

    Only price, beds and property type are applied: they describe what a comparable home is. The active-only
    filters (days on market, price changes) are not, because filtering sales by how long they took would bias the
    curve. Rows with no days on market are left out."""
    df = sold_frame()
    window_end = df["sold_date"].max()
    if pd.isna(window_end):
        return [], None, None
    window_start = window_end - pd.Timedelta(days=SOLD_WINDOW_DAYS - 1)
    df = select_area(df[(df["sold_date"] >= window_start) & (df["sold_date"] <= window_end)], area)
    if "min_price" in filters:
        df = df[df["price"] >= int(filters["min_price"])]
    if "max_price" in filters:
        df = df[df["price"] <= int(filters["max_price"])]
    if filters.get("beds"):
        df = df[beds_mask(df["beds"], filters["beds"])]
    if filters.get("ptypes"):
        df = df[df["ptype"].map(property_group).isin(filters["ptypes"])]
    return df["dom"].dropna().tolist(), window_start.date().isoformat(), window_end.date().isoformat()


MAX_MLS_IN = 3000   # the most listings the chat can hand to the map (redfin.search.engine.MAX_MAP)


@app.route("/active-points", methods=["POST"])
@limit_data
def active_points():
    """Active listings inside the area (+ filters) and their insights: the counterpart of /filtered-points. The area is
    a circle or a neighbourhood: {"area": {"type": "circle", "center": [lat, lng], "radius_km": r}} or
    {"area": {"type": "neighbourhood", "id": n}}; the old top-level `center` and `radius_km` still mean a circle."""
    try:
        data = request.get_json() or {}
        try:
            area = parse_area(data)
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        filters = data.get("filters", {})

        df = apply_active_filters(select_area(active_frame(), area), filters)
        # The listing chat's results (D35): only these listings. The MLS numbers come from the chat's own search, so this
        # shows nothing a visitor could not already see on the map; it only narrows. Capped like the chat's own list.
        mls_in = data.get("mls_in")
        if mls_in is not None:
            if not isinstance(mls_in, list) or len(mls_in) > MAX_MLS_IN:
                return jsonify({"error": f"mls_in must be a list of at most {MAX_MLS_IN} MLS numbers"}), 400
            df = df[df["mls"].astype(str).isin({str(m) for m in mls_in})]

        df["price"] = df["list_price"]
        df["photo"] = df["photo_blob"].apply(photo_url)
        df["ptype"] = df["property_type_name"]
        df["dom"] = df["days_on_market"]
        out_cols = ["latitude", "longitude", "price", "address", "mls", "beds", "baths", "url", "photo", "ptype", "dom",
                    "cumulative_dom", "original_price", "price_changes", "last_change_amount", "last_change_pct",
                    "last_change_date", "last_change_direction", "price_vs_original"]
        points = df[out_cols].astype(object).where(pd.notnull(df[out_cols]), None).to_dict(orient="records")

        changed = df[df["price_changes"].fillna(0) > 0]
        # A first asking price far off the current one (a $1 placeholder) is a data error; keep it out of the average
        changed = changed[plausible_price_ratio(changed["price"], changed["original_price"])]
        has_dom = df["dom"].notna().any()
        summary = {
            "count": int(len(df)),
            "average_price": round(df["price"].mean(), 2) if len(df) else None,
            "median_price": round(df["price"].median(), 2) if len(df) else None,
            "min_price": df["price"].min() if len(df) else None,
            "max_price": df["price"].max() if len(df) else None,
            "avg_dom": round(df["dom"].mean(), 1) if has_dom else None,
            "median_dom": round(df["dom"].median(), 1) if has_dom else None,
            "with_price_cut": int((df["last_change_direction"] == "down").sum()),
            "with_price_increase": int((df["last_change_direction"] == "up").sum()),
            "avg_cut_pct": round(float(changed["price_vs_original"].div(changed["original_price"]).mean() * 100), 2)
                           if len(changed) and changed["original_price"].notna().any() else None,
            "as_of": str(df["as_of"].max()) if len(df) and df["as_of"].notna().any() else None,
        }

        # How long comparable homes took to sell. A failure here must not take the listings down with it.
        sold = {"sold_curve": None, "sold_sample": 0, "sold_window": None}
        try:
            days, window_start, window_end = comparable_sales(area, filters)
            sold = {
                "sold_curve": sale_curve(days),  # None below 20 sales
                "sold_sample": len(days),        # sales in the window, also when too few for a curve
                "sold_window": {"days": SOLD_WINDOW_DAYS, "start": window_start, "end": window_end},
            }
        except Exception as e:
            sys.stderr.write(f"ERROR in active_points sold curve: {e}\n{traceback.format_exc()}\n")
        response = {"points": sanitize_json(points), "summary": sanitize_json(summary), **sanitize_json(sold),
                    "extent": listing_extent(active_frame())}
        if area["type"] == "neighbourhood":
            response["area"] = {"type": "neighbourhood", "id": area["id"], "name": get_neighbourhoods().name_of(area["id"])}
        return jsonify(response)
    except Exception as e:
        sys.stderr.write(f"ERROR in active_points: {e}\n{traceback.format_exc()}\n")
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    app.run(debug=True)
