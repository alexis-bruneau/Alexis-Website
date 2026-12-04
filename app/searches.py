"""Saved searches in the web app (docs/ACCOUNTS_PLAN.md phase 4, D54): saving, changing and showing them. The matching
and the judging are redfin.saved, the same code the daily job runs.

At most MAX_SEARCHES (2) per account, the admin included. Two kinds:
- **filters**: "Save this search" on the active map (its area and filters). Free: no model call.
- **prompt**: a sentence. /preview runs the chat's criteria call on it once and shows what was understood; /create takes
  that preview's signed token, so what is saved is exactly what was shown.
Saving or changing a search runs it right away: a prompt search with wishes judges the FIRST_RUN (80) best text matches
now and leaves the rest to the daily job. Both model calls count against the user's chat allowance (app/allowance.py)
and the app's daily cap; a refusal part way saves the search and leaves the rest pending.

Routes (signed in; the POSTs need the X-Requested-With header and JSON, like every account route):
    GET  /account/searches             {"searches": [summary...], "max", "can_add"}
    GET  /account/searches/<id>        the summary plus its current matches (cards), New first
    POST /account/searches/preview     {"prompt", "id"?} -> {"token", "chips", "wishes", "notes", "matched", "first_run"}
    POST /account/searches/create      {"name", "filters": {...}, "area": {...}} or {"name", "token"}; 409 at the cap
    POST /account/searches/<id>/update {"name"?, "filters"?, "area"?, "token"?}
    POST /account/searches/<id>/delete

Logged: the exception type only. Never a prompt, a name or a user id.
"""
import secrets
import sys
import threading
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request
from itsdangerous import BadData, URLSafeTimedSerializer

try:
    from . import accounts, allowance as allowances, chat as chats, chat_telemetry as telemetry, ratelimit
except ImportError:
    import accounts
    import allowance as allowances
    import chat as chats
    import chat_telemetry as telemetry
    import ratelimit

from redfin.analytics import neighbourhoods as nbh
from redfin.saved import match
from redfin.saved import run as runs
from redfin.saved.store import SavedStore
from redfin.search import criteria, guard, llm, route, text
from redfin.search.retrieve import retrieve

WRITES_PER_MINUTE = 20
PREVIEWS_PER_HOUR = 10             # each is a model call
TOKEN_SECONDS = 30 * 60
TOKEN_SALT = "saved-search-preview"
ID_LENGTH = 24

SIGN_IN = "Sign in to save searches."
FULL = f"You can keep {match.MAX_SEARCHES} saved searches. Delete one to save another."
NOT_FOUND = "That search doesn't exist any more."
STALE_PREVIEW = "That preview has expired. Check the search again."
NO_KEY = "Text searches aren't set up on this server (no API key)."
BUSY = "The assistant is busy, try again in a minute."
NOT_A_SEARCH = "I couldn't read that as a home search. Describe the home: price, bedrooms, area, features."
LOAD_FAILED = "The listings couldn't be loaded. Try again in a minute."


class Refused(Exception):
    def __init__(self, message, status=400, retry_after=None):
        super().__init__(message)
        self.message, self.status, self.retry_after = message, status, retry_after


def utcnow():
    return datetime.now(timezone.utc)


def _log_failure(what, exc):
    sys.stderr.write(f"ERROR saved searches: {what}: {type(exc).__name__}\n")


class Searches:
    """`chat_service` supplies the corpus, the model (with the user's allowance and the app's cap) and the slots;
    `cards(mls_list)` is app/main.py's active_cards: today's card of each listing still on the map."""

    def __init__(self, accounts_store, chat_service, cards, secret_key, neighbourhoods=nbh.load_neighbourhoods,
                 clock=utcnow):
        self.store = SavedStore(accounts_store.table)
        self.chat = chat_service
        self.cards = cards
        self.neighbourhoods = neighbourhoods
        self.clock = clock
        self.signer = URLSafeTimedSerializer(secret_key, salt=TOKEN_SALT)
        self.write_limiter = ratelimit.RateLimiter(WRITES_PER_MINUTE, window=60)
        self.preview_limiter = ratelimit.RateLimiter(PREVIEWS_PER_HOUR, window=3600)
        self._lock = threading.Lock()   # one create at a time, so two at once cannot pass the cap together (one process)

    # ---- helpers ---------------------------------------------------------------------------------------------------
    def corpus(self):
        try:
            return self.chat.loader.get()
        except Exception as exc:
            _log_failure("loading the listings", exc)
            raise Refused(LOAD_FAILED, 503) from exc

    def find(self, user_id, search_id):
        search = self.store.search(user_id, search_id) if len(search_id) == ID_LENGTH and search_id.isalnum() else None
        if search is None:
            raise Refused(NOT_FOUND, 404)
        return search

    def summary(self, search):
        kind, criteria_ = search["kind"], search["criteria"]
        out = {"id": search["id"], "name": search.get("name") or "", "kind": kind,
               "chips": match.describe(kind, criteria_, self.neighbourhoods()),
               "prompt": search.get("prompt") if kind == "prompt" else None,
               "wishes": [w["text"] for w in match.wishes(kind, criteria_)],
               "listed_within": match.has_listed_within(kind, criteria_),
               "as_of": search.get("run_as_of"), "matched": search.get("matched", 0), "new": search.get("new_count", 0),
               "candidates": search.get("candidates", 0), "pending": search.get("pending", 0)}
        if kind == "filters":
            out["filters"], out["area"] = criteria_.get("filters") or {}, criteria_.get("area") or {"type": "all"}
        return out

    def detail(self, search):
        """The summary and the matches still on today's map, New first, then by rank."""
        rows = self.store.matches(search["id"])
        cards = self.cards(list(rows)) if rows else {}
        homes = []
        for mls, row in rows.items():
            card = cards.get(mls)
            if card is None or row.get("v") != search["version"]:
                continue                                   # gone since the last run (sold or taken off the market)
            homes.append({**card, "mls": mls, "rank": row.get("rank") or 0, "new": runs.is_new(row, search),
                          "quote": row.get("quote") or "", "reason": row.get("reason") or "",
                          "first_seen": row.get("first_seen")})
        homes.sort(key=lambda h: (not h["new"], h["rank"]))
        return {**self.summary(search), "homes": homes, "tip": None if match.has_listed_within(
            search["kind"], search["criteria"]) else match.TIP}

    # ---- the model -------------------------------------------------------------------------------------------------
    def _with_model(self, user, work):
        """work(model) with a chat slot and a per-turn model; what it was billed goes to the user's allowance, also when
        it raised."""
        self.chat.seed_spend()
        if not self.chat.slots.acquire(blocking=False):
            raise Refused(BUSY, 503)
        records = []
        try:
            return work(self.chat.turn_model(records, user)), records
        finally:
            self.chat.slots.release()
            self.chat.allowance.add(user["id"], round(sum(r.get("usd", 0.0) for r in records), 6))

    def preview(self, user, prompt, search_id=None):
        """The chat's criteria call on `prompt`, and the signed token that /create or /update takes."""
        prompt = " ".join(prompt.split()) if isinstance(prompt, str) else ""
        if not prompt:
            raise Refused("Describe the home you're looking for.")
        if len(prompt) > chats.MAX_MESSAGE:
            raise Refused(f"Searches are limited to {chats.MAX_MESSAGE} characters.")
        if search_id is None and len(self.store.searches(user["id"])) >= match.MAX_SEARCHES:
            raise Refused(FULL, 409)                       # before a call is paid for
        if guard.screen(prompt):
            raise Refused(NOT_A_SEARCH)
        if self.chat.model() is None:
            raise Refused(NO_KEY, 503)
        refusal = self.chat.allowance.refusal(user)
        if refusal:
            raise Refused(refusal, 429)
        wait = self.preview_limiter.hit(user["id"])
        if wait:
            raise Refused("Too many searches checked. Try again later.", 429, wait)
        corpus = self.corpus()
        try:
            (state, record), _ = self._with_model(user, lambda model: criteria.extract(model, prompt, as_of=corpus.as_of))
        except Refused:
            raise
        except llm.BudgetExceeded as exc:
            raise Refused(allowances.GLOBAL_USED, 429) from exc
        except chats.AllowanceUsed as exc:
            raise Refused(str(exc), 429) from exc
        except Exception as exc:
            _log_failure("reading a search", exc)
            raise Refused("I couldn't read that search. Try again.", 502) from exc

        if state.get("off_topic") or state.get("clarify") or state.get("command") or state.get("focus") \
                or state.get("market") or not criteria.has_anchor(state):
            raise Refused(NOT_A_SEARCH)
        state = criteria.carried(state)
        found = retrieve(corpus, state)
        if state.get("areas") and len(found.unresolved_areas) == len(state["areas"]):
            raise Refused(text.render({"key": "area_unknown", "names": ", ".join(found.unresolved_areas)}, "en"))
        notes = [text.render(note, "en") for note in route.fixed_notes(state)]
        if found.unresolved_areas:
            notes.append(text.render({"key": "area_partial", "names": ", ".join(found.unresolved_areas)}, "en"))
        kind_criteria = {"state": state}
        token = self.signer.dumps({"u": user["id"], "p": prompt, "s": state})
        return {"token": token, "prompt": prompt, "chips": match.describe("prompt", kind_criteria, corpus.neighbourhoods),
                "wishes": [w["text"] for w in state["soft"]], "notes": notes, "matched": len(found.positions),
                "first_run": min(len(found.positions), runs.FIRST_RUN) if state["soft"] else 0}

    def _from_token(self, user, token):
        try:
            data = self.signer.loads(token if isinstance(token, str) else "", max_age=TOKEN_SECONDS)
            if data["u"] != user["id"]:
                raise Refused(STALE_PREVIEW)
            return data["p"], {"state": data["s"]}
        except (BadData, KeyError, TypeError) as exc:
            raise Refused(STALE_PREVIEW) from exc

    def run(self, user, search):
        """The run after a save. Returns (search or None, note or None)."""
        corpus = self.corpus()
        needs_model = match.wishes(search["kind"], search["criteria"]) and self.chat.model() is not None
        error = None
        if needs_model:
            try:
                (current, error), _ = self._with_model(
                    user, lambda model: runs.run_one(self.store, corpus, search, model=model))
            except Refused:                               # busy: save the matches there are, judge tonight
                current, error = runs.run_one(self.store, corpus, search)
        else:
            current, error = runs.run_one(self.store, corpus, search)
        note = None
        if isinstance(error, chats.AllowanceUsed):
            note = "Your chat allowance is used, so the rest will be checked by the daily run."
        elif isinstance(error, llm.BudgetExceeded):
            note = "The chat is at its limit for today, so the rest will be checked by the daily run."
        elif error is not None:
            _log_failure("judging a new search", error)
            note = "Some homes couldn't be checked just now. The daily run will check them."
        return current, note

    # ---- changes ---------------------------------------------------------------------------------------------------
    def _criteria_from(self, user, kind, body):
        """(prompt, criteria) from a request body for this kind."""
        if kind == "prompt":
            return self._from_token(user, body.get("token"))
        try:
            return "", {"filters": match.clean_filters(body.get("filters")),
                        "area": match.clean_area(body.get("area"), self.neighbourhoods())}
        except ValueError as exc:
            raise Refused(str(exc)) from exc

    def create(self, user, body):
        try:
            name = match.clean_name(body.get("name"))
        except ValueError as exc:
            raise Refused(str(exc)) from exc
        kind = "prompt" if "token" in body else "filters"
        prompt, criteria_ = self._criteria_from(user, kind, body)
        search = {"id": secrets.token_hex(ID_LENGTH // 2), "user_id": user["id"], "name": name, "kind": kind,
                  "prompt": prompt, "criteria": criteria_, "version": 1,
                  "created_at": self.clock().isoformat(timespec="microseconds")}
        with self._lock:
            if len(self.store.searches(user["id"])) >= match.MAX_SEARCHES:
                raise Refused(FULL, 409)
            self.store.put_search(search)
        return self._run_saved(user, search)

    def update(self, user, search_id, body):
        search = self.find(user["id"], search_id)
        changed = False
        if "name" in body:
            try:
                search["name"] = match.clean_name(body.get("name"))
            except ValueError as exc:
                raise Refused(str(exc)) from exc
        if ("token" in body and search["kind"] == "prompt") or \
                (("filters" in body or "area" in body) and search["kind"] == "filters"):
            if search["kind"] == "filters":
                body = {"filters": search["criteria"].get("filters"), "area": search["criteria"].get("area"), **body}
            prompt, criteria_ = self._criteria_from(user, search["kind"], body)
            changed = criteria_ != search["criteria"]
            search["prompt"], search["criteria"] = prompt, criteria_
        if not changed:
            self.store.put_search(search)                  # a new name, the matches stay as they are
            return {"search": self.detail(search), "note": None}
        search["version"] += 1                             # a changed search starts over (nothing is "New")
        for key in ("first_as_of", "run_as_of", "matched", "new_count", "candidates", "pending"):
            search.pop(key, None)
        self.store.put_search(search)
        self.store.purge_results(search["id"])
        return self._run_saved(user, search)

    def _run_saved(self, user, search):
        """Runs a search that is already stored: if the run fails, it stays and the daily job runs it."""
        try:
            current, note = self.run(user, search)
        except Refused as exc:
            current, note = search, f"Saved. {exc.message} The daily run will fill it in."
        except Exception as exc:
            _log_failure("running a new search", exc)
            current, note = search, "Saved. It couldn't run just now; the daily run will fill it in."
        if current is None:
            raise Refused(NOT_FOUND, 404)
        return {"search": self.detail(current), "note": note}

    def delete(self, user, search_id):
        self.find(user["id"], search_id)
        self.store.delete_search(user["id"], search_id)


def make_blueprint(service, current_user):
    bp = Blueprint("searches", __name__)

    @bp.before_request
    def check_json_posts():
        if request.method == "POST":
            return accounts.json_post_error()

    @bp.after_request
    def no_store(response):
        response.headers["Cache-Control"] = "no-store"
        return response

    def handle(work, write=False):
        """The signed-in user's answer from work(user), or the refusal as JSON."""
        user = current_user()
        if user is None:
            return jsonify({"error": SIGN_IN}), 401
        try:
            if write:
                wait = service.write_limiter.hit(user["id"])
                if wait:
                    raise Refused("Too many changes. Wait a minute, then try again.", 429, wait)
            return jsonify(work(user))
        except Refused as exc:
            response = jsonify({"error": exc.message})
            response.status_code = exc.status
            if exc.retry_after:
                response.headers["Retry-After"] = str(int(exc.retry_after))
            return response
        except Exception as exc:
            _log_failure("a request", exc)
            return jsonify({"error": "Something went wrong. Try again in a minute."}), 500

    def body():
        return request.get_json(silent=True) or {}

    @bp.route("/account/searches", methods=["GET"])
    def listing():
        def work(user):
            searches = [service.summary(s) for s in service.store.searches(user["id"])]
            return {"searches": searches, "max": match.MAX_SEARCHES, "can_add": len(searches) < match.MAX_SEARCHES}
        return handle(work)

    @bp.route("/account/searches/<search_id>", methods=["GET"])
    def one(search_id):
        return handle(lambda user: service.detail(service.find(user["id"], search_id)))

    @bp.route("/account/searches/preview", methods=["POST"])
    def preview():
        def work(user):
            search_id = body().get("id")
            if search_id is not None:
                search_id = service.find(user["id"], str(search_id))["id"]
            return service.preview(user, body().get("prompt"), search_id)
        return handle(work, write=True)

    @bp.route("/account/searches/create", methods=["POST"])
    def create():
        return handle(lambda user: service.create(user, body()), write=True)

    @bp.route("/account/searches/<search_id>/update", methods=["POST"])
    def update(search_id):
        return handle(lambda user: service.update(user, search_id, body()), write=True)

    @bp.route("/account/searches/<search_id>/delete", methods=["POST"])
    def delete(search_id):
        def work(user):
            service.delete(user, search_id)
            return {"deleted": True}
        return handle(work, write=True)

    return bp
