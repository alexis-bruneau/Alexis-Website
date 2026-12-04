"""Favourites: the heart on an opened listing of the active map, and the Favourites tab of /account (D53;
docs/ACCOUNTS_PLAN.md phase 3).

Table `favourites`: PartitionKey = user id, RowKey = MLS number, plus a copy of the card at save time (address, price,
beds, baths, type, photo URL, listing URL, neighbourhood) so the card can still be shown after the listing leaves the
map. At most MAX_FAVOURITES per user. The copy is taken from the server's own active snapshot, never from the browser,
so a saved card can only hold what the map already showed (no made-up links or photos).

Each card has a status when the account page asks for it:
- **active**: in today's active snapshot, with today's price and the change since it was saved;
- **sold**: found in the sold data (the sold map's sales), with the sold price and date;
- **off_market**: in neither. The card stays until the user removes it.

Routes (signed in; the POSTs need the X-Requested-With header and JSON, like every account route):
    GET  /account/favourites          {"favourites": [card...], "count", "max"}, newest first; 401 signed out
    GET  /account/favourites/ids      {"signed_in", "mls": [...]}: which hearts are filled (200 also when signed out)
    POST /account/favourites/add      {"mls"} -> {"saved": true, "count"}; 404 not on today's map; 409 at the cap
    POST /account/favourites/remove   {"mls"} -> {"saved": false, "count"}
"""
import re
import threading
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

try:
    from . import accounts, ratelimit
except ImportError:
    import accounts
    import ratelimit

FAV_TABLE = "favourites"
MAX_FAVOURITES = 200
WRITES_PER_MINUTE = 60                   # adds and removes per account
MLS_RE = re.compile(r"^[A-Za-z0-9-]{1,20}$")
CARD_FIELDS = ("address", "price", "beds", "baths", "ptype", "photo", "url", "neighbourhood")

SIGN_IN = "Sign in to save homes."
FULL = f"You can save up to {MAX_FAVOURITES} homes. Remove one to save another."
NOT_LISTED = "That home isn't on today's map, so it can't be saved."


def utcnow():
    return datetime.now(timezone.utc)


def _https(value):
    """A link or photo only if it is an https URL (the page sets it as href / src)."""
    return value if isinstance(value, str) and value.startswith("https://") else None


def _number(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if number != number else (int(number) if number.is_integer() else number)   # NaN -> None


class Favourites:
    """active_lookup(mls_list) -> {mls: {card fields, with "price" = today's asking price}} for the listings in today's
    active snapshot; sold_lookup(mls_list) -> {mls: {"price", "date"}} for the sold data. Both are injected by
    app/main.py, which owns the data."""

    def __init__(self, store, active_lookup, sold_lookup, clock=utcnow, max_per_user=MAX_FAVOURITES):
        self.store = store
        self.active_lookup = active_lookup
        self.sold_lookup = sold_lookup
        self.clock = clock
        self.max = max_per_user
        self.write_limiter = ratelimit.RateLimiter(WRITES_PER_MINUTE, window=60)
        self._lock = threading.Lock()     # one add at a time, so two at once cannot pass the cap together (one process)

    def rows(self, user_id):
        return self.store.partition(FAV_TABLE, user_id)

    def ids(self, user_id):
        return [r["RowKey"] for r in self.rows(user_id)]

    def add(self, user_id, mls):
        """("saved" | "exists" | "full" | "not_listed", count)."""
        with self._lock:
            rows = self.rows(user_id)
            if any(r["RowKey"] == mls for r in rows):
                return "exists", len(rows)
            if len(rows) >= self.max:
                return "full", len(rows)
            card = self.active_lookup([mls]).get(mls)
            if card is None:
                return "not_listed", len(rows)
            entity = {"PartitionKey": user_id, "RowKey": mls, "saved_at": self.clock().isoformat()}
            for field in CARD_FIELDS:
                value = card.get(field)
                if value is not None:
                    entity[field] = value
            self.store.put(FAV_TABLE, entity)
            return "saved", len(rows) + 1

    def remove(self, user_id, mls):
        self.store.delete(FAV_TABLE, user_id, mls)
        return len(self.rows(user_id))

    def cards(self, user_id):
        """Every saved card with its status today, newest first."""
        rows = sorted(self.rows(user_id), key=lambda r: str(r.get("saved_at") or ""), reverse=True)
        mls_list = [r["RowKey"] for r in rows]
        active = self.active_lookup(mls_list) if mls_list else {}
        missing = [m for m in mls_list if m not in active]
        sold = self.sold_lookup(missing) if missing else {}
        out = []
        for r in rows:
            mls = r["RowKey"]
            saved_price = _number(r.get("price"))
            card = {"mls": mls, "saved_at": r.get("saved_at"), "saved_price": saved_price,
                    "address": r.get("address"), "beds": _number(r.get("beds")), "baths": _number(r.get("baths")),
                    "ptype": r.get("ptype"), "neighbourhood": r.get("neighbourhood"),
                    "photo": _https(r.get("photo")), "url": _https(r.get("url"))}
            if mls in active:
                price = _number(active[mls].get("price"))
                change = price - saved_price if price is not None and saved_price is not None else None
                card.update(status="active", price=price, change=change or None)
            elif mls in sold:
                card.update(status="sold", sold_price=_number(sold[mls].get("price")), sold_date=sold[mls].get("date"))
            else:
                card.update(status="off_market")
            out.append(card)
        return out


def make_blueprint(favourites, current_user):
    bp = Blueprint("favourites", __name__)

    @bp.before_request
    def check_json_posts():
        if request.method == "POST":
            return accounts.json_post_error()

    def no_store(response):
        response.headers["Cache-Control"] = "no-store"
        return response

    def signed_in_mls():
        """(user, mls, error response): the user and a valid MLS number from the JSON body, or the refusal."""
        user = current_user()
        if user is None:
            return None, None, (jsonify({"error": SIGN_IN}), 401)
        mls = (request.get_json(silent=True) or {}).get("mls")
        if not isinstance(mls, str) or not MLS_RE.match(mls):
            return user, None, (jsonify({"error": "Bad MLS number."}), 400)
        wait = favourites.write_limiter.hit(user["id"])
        if wait:
            response = jsonify({"error": "Too many changes. Wait a minute, then try again."})
            response.headers["Retry-After"] = str(int(wait))
            return user, None, (response, 429)
        return user, mls, None

    @bp.route("/account/favourites", methods=["GET"])
    def list_cards():
        user = current_user()
        if user is None:
            return no_store(jsonify({"error": SIGN_IN})), 401
        cards = favourites.cards(user["id"])
        return no_store(jsonify({"favourites": cards, "count": len(cards), "max": favourites.max}))

    @bp.route("/account/favourites/ids", methods=["GET"])
    def ids():
        user = current_user()
        return no_store(jsonify({"signed_in": user is not None, "mls": favourites.ids(user["id"]) if user else []}))

    @bp.route("/account/favourites/add", methods=["POST"])
    def add():
        user, mls, refused = signed_in_mls()
        if refused:
            return refused
        result, count = favourites.add(user["id"], mls)
        if result == "full":
            return jsonify({"error": FULL, "count": count}), 409
        if result == "not_listed":
            return jsonify({"error": NOT_LISTED}), 404
        return jsonify({"saved": True, "count": count})

    @bp.route("/account/favourites/remove", methods=["POST"])
    def remove():
        user, mls, refused = signed_in_mls()
        if refused:
            return refused
        return jsonify({"saved": False, "count": favourites.remove(user["id"], mls)})

    return bp
