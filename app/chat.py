"""The listing chat on /ottawa_active and, since D48, on /ottawa_map (sold homes): for signed-in users, plus a few free
questions for signed-out visitors (D58); work in progress (P12, D35; accounts D51).

One set of routes serves both maps. `"map": "sold"` in the /ask body searches the sales; without it (or with "active")
nothing changed. Sign-in, limits, slots, budget, ledger, streaming and telemetry are shared; each map has its
own data loader and result cache, and neither map's tables are read until its own chat is used.

Routes:
    GET  /ask/status   {enabled, authed, ready, username, meter}: this browser is signed in (app/accounts.py), the data
                       loaded, and the usage meter (app/allowance.py) of the signed-in user. Signed out, with free
                       questions switched on, also "free": {remaining, total, reason: null|"used"|"paused", site_key}
    POST /ask          one turn: {"message": "..."} (at most MAX_MESSAGE characters; one Haiku call) or {"action": {...}} (a button, no API call), with
                       {"state", "history", "context", "session_id", "map"?, "drawn"?}. "drawn" (D59) is a shape drawn on
                       the map since the last turn; it, state.drawn_area and a "draw" action's points are checked first
                       (analytics/drawn_area.py), and a bad one is a 400 with the reason, before any limit is used. Checks the session FIRST: signed out without
                       "free": true, nothing loads, nothing is called and no budget is used (401). The answer, and the error of a turn that did
                       work, carries a server-made `turn_id` and the user's `meter` after the turn's spend.
                       With "stream": true (D47) a turn that passed every check answers application/x-ndjson, one
                       JSON object per line: {"type": "progress", ...} once, only on a ranked search, as soon as the
                       filters are done (before the rerank call); then {"type": "final", ...the usual answer...} or
                       {"type": "error", "error", "turn_id"}. Refusals, and a turn that fails before its first line,
                       answer the usual JSON and status code. Without "stream", nothing changed.
    POST /ask/feedback {"turn_id", "rating": "up"|"down", "reasons"?, "comment"?} -> 204. Only turn ids this process
                       issued in the last 24 h; FEEDBACK_PER_MINUTE per visitor.
Both POSTs need the X-Requested-With header (accounts.CSRF_HEADER), so a cross-site form cannot send them.

Safety rules (from the build prompt):
- Who may chat, on both maps: a signed-in user (D51, app/accounts.py), passed in as `current_user`. CHAT_PASSWORD and
  /ask/login are gone. The session cookie is the accounts' one (Flask, signed with SECRET_KEY, 30 days).
- Free questions (D58, app/free_chat.py): a signed-out request that says "free": true. A typed message needs a Turnstile
  token ("turnstile_token"), a try left in the browser's cookie and on the connection, and money left in the signed-out
  visitors' own budget (CHAT_ANON_DAILY_USD, which also counts toward CHAT_DAILY_USD); all checked before the model is
  called. A turn that does not end in an answer from a billed call gives the try back. A button costs no try and never
  calls the model. Signed-out turns may hold all but one of the CHAT_CONCURRENCY slots, and use no allowance or meter.
- Limits, in memory (one gunicorn worker and one replica, D24/D28; with more, each would count on its own):
  CHAT_PER_HOUR / CHAT_PER_DAY typed messages per user id (D52), CHAT_ACTIONS_PER_MINUTE button presses per visitor, at
  most CHAT_CONCURRENCY turns at once ("busy, try again"), and CHAT_DAILY_USD (default 2.00) of API spend for the whole
  app per Ottawa day.
- Allowance (D52, app/allowance.py, kept in the `userspend` table): each user may spend $0.15 per Ottawa day and $0.35
  per Ottawa week. A typed message is refused before anything runs when the user's day or week is used; a button turn
  is refused only if it needs a model call. The turn's billed cost (also a call billed and then failed) is added after
  it. The admin has no allowance and is not stopped by CHAT_DAILY_USD; its spend still counts.
- Logged per turn (stdout): turn_id, route, calls, tokens, cost, latency and returned MLS numbers. Never the message text
  or the address.
- Telemetry (D44, app/chat_telemetry.py, docs/CHAT_TELEMETRY.md): every turn that did work (success, budget, model
  output, 500) goes to Azure Tables in the background: metadata kept 365 days, the scrubbed text 30 days. Refusals
  before any work (400/401/415/429/503) write nothing. Today's spend in `chatturns` seeds the daily cap on the first turn
  after a start, so a restart does not reset it (writes are async: a crash can lose the last few turns).
- Topic guardrail (D37): an empty or whitespace-only message is refused (400) before anything runs; prompt injection and
  "write me a poem/code" are caught by redfin.search.guard before any model call; the criteria call flags the rest as
  off_topic. Both get a fixed reply (route off_topic), still count against the hourly/daily limits and are logged.
  History turns the guard flags are dropped, so a blocked message never reaches the next turn's prompt.
- Wish ranking (the rerank call) is off unless CHAT_RERANK=1: its quality is still being measured (phase b).
- Answers to questions about one home (D41, the answer call) are off unless CHAT_ANSWERS=1: off, such a question gets
  the home's fact sheet. The verdict (never the question or the answer) is logged.
"""
import json
import os
import queue
import sys
import threading
import time
from collections import OrderedDict

from flask import Blueprint, Response, jsonify, make_response, request, stream_with_context

try:
    from . import accounts, allowance as allowances, chat_telemetry as telemetry, free_chat, ratelimit
except ImportError:
    import accounts
    import allowance as allowances
    import chat_telemetry as telemetry
    import free_chat
    import ratelimit

from redfin import config as redfin_config
from redfin.analytics.drawn_area import DrawnAreaError, clean_polygon
from redfin.search import data, engine, guard, llm

MAX_MESSAGE = 200          # characters per typed message; the page's textarea maxlength comes from here
ISSUED_KEEP_SECONDS = 24 * 3600   # feedback is accepted for turns this process answered in the last 24 h
ISSUED_MAX = 20000                # turn ids remembered at most (the oldest are forgotten first)
FEEDBACK_PER_MINUTE = 30


def _env_int(name, default):
    try:
        return int(os.getenv(name, default))
    except ValueError:
        return int(default)


class DailyLedger(llm.Ledger):
    """In-memory spend for the current Ottawa day only (D52): `total()` is what LLM.call compares with the daily cap."""

    def __init__(self, clock=allowances.utcnow):
        super().__init__(path=None)
        self._clock = clock

    def _today(self):
        return allowances.ottawa_day(self._clock()).isoformat()

    def entries(self):
        with self._lock:
            today = self._today()
            self._memory = [e for e in self._memory if e.get("day") == today]   # forget earlier days
            return list(self._memory)

    def add(self, entry):
        super().add({**entry, "day": self._today()})

    def total(self):
        today = self._today()
        return round(sum(e.get("usd", 0.0) for e in self.entries() if e.get("day") == today), 6)

    def seed(self, usd):
        """Adds what today's earlier turns already spent (read back from chatturns after a restart)."""
        if usd > 0:
            self.add({"purpose": "seed", "usd": round(float(usd), 6)})


class TurnLedger:
    """One turn's view of the shared ledger: same total (the daily cap), and it keeps the turn's own call records,
    including a call that was billed and then failed (ModelOutputError), so the turn's cost is right on every path."""

    def __init__(self, ledger, records):
        self.ledger, self.records = ledger, records

    def total(self):
        return self.ledger.total()

    def add(self, entry):
        self.ledger.add(entry)
        if entry.get("purpose") != "turn":
            self.records.append(entry)


class IssuedTurns:
    """turn_id -> issue time for the turns this process answered; bounded, forgotten after 24 h. Feedback for any other
    id is refused, so nobody can rate turns that do not exist."""

    def __init__(self, keep_seconds=ISSUED_KEEP_SECONDS, size=ISSUED_MAX, clock=time.monotonic):
        self.keep, self.size, self.clock = keep_seconds, size, clock
        self._data = OrderedDict()
        self._lock = threading.Lock()

    def add(self, turn_id):
        with self._lock:
            self._data[turn_id] = self.clock()
            self._sweep()

    def __contains__(self, turn_id):
        with self._lock:
            self._sweep()
            return turn_id in self._data

    def _sweep(self):
        cutoff = self.clock() - self.keep
        while self._data and (len(self._data) > self.size or next(iter(self._data.values())) < cutoff):
            self._data.popitem(last=False)


class AllowanceUsed(RuntimeError):
    """A button turn needed a model call, but the user's day or week allowance is used (the message is the refusal)."""


class TurnLLM(llm.LLM):
    """The per-turn model: before each call, `gate()` may refuse it (AllowanceUsed). A typed message is checked before
    the turn already; this catches a button turn that turns out to need a model call."""

    def __init__(self, *args, gate=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.gate = gate

    def call(self, **kwargs):
        refusal = self.gate() if self.gate else None
        if refusal:
            raise AllowanceUsed(refusal)
        return super().call(**kwargs)


class ChatService:
    def __init__(self, current_user=None, loader=None, client_factory=None, per_hour=30, per_day=100,
                 actions_per_minute=60, concurrency=2, daily_usd=2.0, allow_rerank=False, allow_answers=False,
                 log=None, sold_loader=None, allowance=None, free=None):
        self.current_user = current_user or (lambda: None)   # the signed-in user (dict) or None
        self.loader = loader or data.CorpusLoader(data.azure_tables)
        # the sold map's chat (D48): built only when a sold turn needs it
        self.sold_loader = sold_loader or data.CorpusLoader(data.azure_sold_tables, build=data.build_sold_corpus)
        self.client_factory = client_factory
        self.hour_limiter = ratelimit.RateLimiter(per_hour, window=3600)
        self.day_limiter = ratelimit.RateLimiter(per_day, window=86400)
        self.action_limiter = ratelimit.RateLimiter(actions_per_minute, window=60)
        self.feedback_limiter = ratelimit.RateLimiter(FEEDBACK_PER_MINUTE, window=60)
        self.issued = IssuedTurns()
        self._seeded = False
        self._seed_lock = threading.Lock()
        self.slots = threading.BoundedSemaphore(max(1, concurrency))
        self.ledger = DailyLedger()
        # per-user allowance (D52); without one (tests of other things) it is kept in memory
        self.allowance = allowance or allowances.Allowance(accounts.Store(accounts.memory_tables()))
        self.daily_usd = daily_usd
        # free questions for signed-out visitors (D58); without a FreeChat the chat needs sign-in
        self.free = free
        self.anon_ledger = DailyLedger()                     # what signed-out turns cost today (also in self.ledger)
        self.anon_slots = threading.BoundedSemaphore(max(1, concurrency - 1))     # one slot is kept for signed-in users
        self.allow_rerank = allow_rerank
        self.allow_answers = allow_answers
        self.cache = engine.ResultCache()
        self.sold_cache = engine.ResultCache()
        self.log = log or (lambda line: print(line, flush=True))
        self._client = None

    @classmethod
    def from_env(cls, current_user=None, allowance=None, free=None):
        has_key = bool(os.getenv("ANTHROPIC_API_KEY"))
        return cls(current_user=current_user, allowance=allowance, free=free,
                   client_factory=llm.make_client if has_key else None,
                   per_hour=_env_int("CHAT_PER_HOUR", 30), per_day=_env_int("CHAT_PER_DAY", 100),
                   actions_per_minute=_env_int("CHAT_ACTIONS_PER_MINUTE", 60),
                   concurrency=_env_int("CHAT_CONCURRENCY", 2),
                   daily_usd=float(os.getenv("CHAT_DAILY_USD", "2.00")),
                   allow_rerank=os.getenv("CHAT_RERANK", "0") == "1",
                   allow_answers=os.getenv("CHAT_ANSWERS", "0") == "1")

    def clear(self):
        """After /refresh-data: the next authorised turn reloads the tables."""
        self.loader.clear()
        self.sold_loader.clear()
        self.cache.clear()
        self.sold_cache.clear()

    def data_of(self, map):
        """(loader, result cache) of a map."""
        return (self.sold_loader, self.sold_cache) if map == "sold" else (self.loader, self.cache)

    # ---- session -------------------------------------------------------------------------------------------------
    def authed(self):
        return self.current_user() is not None

    def model(self):
        if self.client_factory is None:
            return None
        if self._client is None:
            self._client = llm.LLM(self.client_factory(), ledger=self.ledger, budget_usd=self.daily_usd, run_id="web")
        return self._client

    def turn_model(self, records, user=None):
        """A per-turn LLM on the shared client and ledger that also collects this turn's call records. The admin's has no
        daily cap; a user's checks the allowance before each call."""
        base = self.model()
        if base is None:
            return None
        admin = bool(user and user.get("admin"))
        return TurnLLM(base.client, ledger=TurnLedger(self.ledger, records),
                       budget_usd=float("inf") if admin else base.budget_usd, run_id=base.run_id,
                       gate=None if admin or user is None else (lambda: self.allowance.refusal(user)))

    def meter(self, user):
        return self.allowance.meter(user)

    # ---- free questions (D58) -------------------------------------------------------------------------------------
    def free_on(self):
        return self.free is not None and self.free.enabled and self.client_factory is not None

    def free_state(self, used, visitor):
        """What the page is told about a signed-out visitor who has used `used` questions in this browser."""
        left = self.free.left(used, visitor)
        paused = self.anon_ledger.total() >= self.free.daily_usd or self.ledger.total() >= self.daily_usd
        reason = "used" if left == 0 else "paused" if paused else None
        return {"remaining": 0 if reason else left, "total": self.free.per_browser, "reason": reason,
                "site_key": self.free.site_key}

    def take_slot(self, anon):
        """A concurrency slot for one turn, or False when busy."""
        if anon and not self.anon_slots.acquire(blocking=False):
            return False
        if self.slots.acquire(blocking=False):
            return True
        if anon:
            self.anon_slots.release()
        return False

    def release_slot(self, anon):
        self.slots.release()
        if anon:
            self.anon_slots.release()

    def seed_spend(self):
        """Once per process, before its first turn: the Ottawa day's spend already in chatturns joins the daily ledger,
        so a restart does not give the day a fresh budget. A failed read is logged and not retried (the cap then counts
        this process's turns only, as before)."""
        if self._seeded:
            return
        with self._seed_lock:
            if self._seeded:
                return
            self._seeded = True
            try:
                today = allowances.day_bounds(allowances.utcnow())
                self.ledger.seed(telemetry.spend_between(*today))
                if self.free_on():
                    self.anon_ledger.seed(telemetry.spend_between(*today, anon_only=True))
            except Exception as exc:
                telemetry._log_failure("reading today's spend", exc)


def _visitor():
    return ratelimit.client_key(request.remote_addr)


def _too_many(wait, message, meter=None):
    response = jsonify({"error": message, **({"meter": meter} if meter else {})})
    response.status_code = 429
    response.headers["Retry-After"] = str(int(wait))
    return response


def _refused(message, status, free=None, retry_after=None):
    """A free question refused before anything ran."""
    response = jsonify({"error": message, **({"free": free} if free else {})})
    response.status_code = status
    if retry_after:
        response.headers["Retry-After"] = str(int(retry_after))
    return response


def _reset_wait(message):
    """Seconds until the limit behind a refusal resets (Retry-After): Monday for the week, else the next Ottawa midnight."""
    now = allowances.utcnow()
    reset = allowances.next_week_reset(now) if message == allowances.WEEK_USED else allowances.next_day_reset(now)
    return max(1, int((reset - now).total_seconds()))


def _photo(blob):
    if not isinstance(blob, str) or blob.strip() in ("", "None", "nan"):
        return None
    return f"{redfin_config.PUBLIC_BLOB_URL}{blob.strip()}"


RESULT_FIELDS = ("rank", "mls", "address", "url", "list_price", "beds", "baths", "property_type", "days_on_market",
                 "neighbourhood", "latitude", "longitude", "as_of", "quote", "reason", "reason_source",
                 "price_changes", "price_vs_original")


# a sold result: the sale in place of the asking price (cards.facts_sold)
SOLD_RESULT_FIELDS = ("rank", "mls", "address", "url", "sold_price", "sold_date", "list_price_at_sale", "diff_vs_ask",
                      "diff_vs_original", "beds", "baths", "property_type", "days_on_market", "neighbourhood",
                      "latitude", "longitude", "as_of", "quote", "reason", "reason_source")
MAPS = ("active", "sold")


def _check_drawing(body, action):
    """(the shape drawn with this turn or None, how many points the turn's drawn area has). Every shape in the request
    is checked here, before anything runs or is counted: DrawnAreaError carries the message for the visitor. A bad shape
    is refused rather than dropped, which would silently search all of Ottawa."""
    drawn = body.get("drawn")
    if drawn is not None:
        drawn = clean_polygon(drawn)
    vertices = len(drawn or [])
    state = body.get("state")
    if isinstance(state, dict) and state.get("drawn_area") is not None:
        held = clean_polygon(state["drawn_area"])
        vertices = vertices or len(held)
    if action and action.get("type") == "draw":
        vertices = len(clean_polygon(action.get("points")))
    return drawn, vertices


def public_payload(out, map="active"):
    """What the browser gets: the answer and the page actions. No costs, tokens or internal state."""
    fields = SOLD_RESULT_FIELDS if map == "sold" else RESULT_FIELDS
    # "change": the dollars and percent of a percentage search (D50), "pool_kind": whose pool a pool search found (D60);
    # each sent only when there is one
    results = [{**{k: r.get(k) for k in fields}, **{k: r[k] for k in ("change", "pool_kind") if r.get(k)},
                "photo": _photo(r.get("photo_blob"))}
               for r in out.get("results") or []]
    summary, headline, data_note = out.get("summary") or "", out.get("headline"), out.get("data_note")
    return {
        "route": out.get("route_after_action") or out.get("route"), "language": out.get("language", "en"),
        "headline": headline or summary, "data_note": data_note, "notes": out.get("notes") or [],
        "question": out.get("question"), "results": results, "home": out.get("home"), "stats": out.get("stats"),
        "answer": out.get("answer"),
        "state": out.get("state"), "chips": out.get("chips") or [], "changes": out.get("changes"),
        "matched_mls": out.get("matched_mls"), "ranked_mls": out.get("ranked_mls"), "select_mls": out.get("select_mls"),
        "suggestions": out.get("suggestions") or [], "command": out.get("command"), "cached": out.get("cached", False),
        # a place the search could not find: the page offers to draw it instead (D59)
        **({"draw_offer": out["draw_offer"]} if out.get("draw_offer") else {}),
        "counts": {"matched": (out.get("counts") or {}).get("matched"),
                   "searched": (out.get("counts") or {}).get("searched")},
        "as_of": out.get("as_of"),
    }


def _clean_history(history):
    out = []
    for turn in (history if isinstance(history, list) else [])[-4:]:
        if isinstance(turn, dict) and turn.get("role") in ("user", "assistant"):
            content = str(turn.get("content", ""))[:600]
            if turn["role"] == "user" and guard.screen(content):     # a blocked message never reaches a prompt
                continue
            out.append({"role": turn["role"], "content": content})
    return out


def _error(turn_id, message, status, retry_after=None, meter=None, free=None):
    response = jsonify({"error": message, "turn_id": turn_id, **({"meter": meter} if meter else {}),
                        **({"free": free} if free else {})})
    response.status_code = status
    if retry_after:
        response.headers["Retry-After"] = str(int(retry_after))
    return response


NDJSON = "application/x-ndjson"
# The progress line must reach the browser when it is written: no cache, and no proxy buffering (nginx-style proxies
# honour X-Accel-Buffering). Flask-Compress (app/main.py) leaves the stream alone: NDJSON is not in its mimetype list.
STREAM_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
GENERIC_ERROR = "I couldn't answer that. Your filters didn't change."


def _line(obj):
    return json.dumps(obj, separators=(",", ":")) + "\n"


def _clean_reasons(reasons):
    """The reason chips without duplicates, or None when the field is not a valid list of them."""
    if reasons is None:
        return []
    if not isinstance(reasons, list) or len(reasons) > len(telemetry.REASONS):
        return None
    if not all(isinstance(r, str) and r in telemetry.REASONS for r in reasons):
        return None
    return list(dict.fromkeys(reasons))


def _clean_context(context):
    context = context if isinstance(context, dict) else {}
    selected = context.get("selected_mls")
    shown = context.get("shown_mls") if isinstance(context.get("shown_mls"), list) else []
    return {"selected_mls": str(selected)[:20] if selected else None, "shown_mls": [str(m)[:20] for m in shown[:5]]}


def make_blueprint(service):
    bp = Blueprint("chat", __name__)

    @bp.route("/ask/status", methods=["GET"])
    def status():
        user = service.current_user()
        free = None
        if user is None and service.free_on():
            service.seed_spend()                       # the budgets as of today, also right after a restart
            used, _ = service.free.read(request.cookies.get(free_chat.COOKIE_NAME))
            free = service.free_state(used, _visitor())
        response = jsonify({"enabled": True, "authed": user is not None, "username": user and user["username"],
                            "ready": service.loader.ready, "meter": service.meter(user),
                            **({"free": free} if free else {})})
        response.headers["Cache-Control"] = "no-store"
        return response

    @bp.route("/ask", methods=["POST"])
    def ask():
        user = service.current_user()                  # read here: the streamed turn's thread has no request context
        anon = user is None
        if anon:                                       # first: nothing loads, nothing is called when signed out
            asked = request.get_json(silent=True)      # unless the page asks for a free question and there are any
            if not (service.free_on() and isinstance(asked, dict) and asked.get("free") is True):
                return jsonify({"error": "Sign in to use the chat."}), 401
        if not request.headers.get(accounts.CSRF_HEADER):
            return jsonify({"error": "Missing request header."}), 403
        if not request.is_json:
            return jsonify({"error": "Send JSON."}), 415
        body = request.get_json(silent=True) or {}
        message, action = body.get("message"), body.get("action")
        map = body.get("map") or "active"
        if map not in MAPS:
            return jsonify({"error": "Unknown map."}), 400
        if message is not None and not isinstance(message, str):
            return jsonify({"error": "Send a message or an action."}), 400
        if isinstance(message, str):
            message = message.strip()
            if not message and not action:
                return jsonify({"error": "Type a question first."}), 400
            message = message or None
        if bool(message) == bool(action):
            return jsonify({"error": "Send a message or an action."}), 400
        if message is not None and len(message) > MAX_MESSAGE:
            return jsonify({"error": f"Messages are limited to {MAX_MESSAGE} characters."}), 400
        if action is not None and not isinstance(action, dict):
            return jsonify({"error": "Bad action."}), 400
        try:
            drawn, drawn_points = _check_drawing(body, action)
        except DrawnAreaError as exc:
            return jsonify({"error": str(exc)}), 400
        visitor = _visitor()
        free = service.free if anon else None
        used, expires = free.read(request.cookies.get(free_chat.COOKIE_NAME)) if anon else (0, None)
        if anon and message:                           # every check of a free question, before any model call
            model = service.model()
            wait = service.hour_limiter.hit(f"anon:{visitor}")     # also bounds the tries that are given back
            if wait:
                return _refused("Too many requests. Try again later.", 429, retry_after=wait)
            service.seed_spend()
            state_now = service.free_state(used, visitor)
            if state_now["reason"]:
                text = free_chat.USED if state_now["reason"] == "used" else free_chat.PAUSED
                return _refused(text, 429, state_now)
            try:
                human = free.turnstile.verify(body.get("turnstile_token"))
            except accounts.TurnstileUnavailable:
                return _refused("Couldn't check that you're human. Try again in a minute.", 503)
            if not human:
                return _refused(accounts.CHECK_FAILED, 403)
        elif message:
            model = service.model()
            if model is None:
                return jsonify({"error": "The chat isn't set up on this server (no API key)."}), 503
            refusal = service.allowance.refusal(user)  # before the turn limits: a refused message uses none of them
            if refusal:
                return _too_many(_reset_wait(refusal), refusal, service.meter(user))
            for limiter, text in ((service.hour_limiter, "You've reached this hour's questions. Try again later."),
                                  (service.day_limiter, "You've used today's questions. The map and filters still work.")):
                wait = limiter.hit(user["id"])          # per account (D52), not per IP
                if wait:
                    return _too_many(wait, text)
        else:
            model = service.model()
            wait = service.action_limiter.hit(visitor)
            if wait:
                return _too_many(wait, "Too many requests. Wait a minute, then try again.")
            if anon:
                model = None                           # a signed-out button never calls the model
        if not service.take_slot(anon):
            return jsonify({"error": "The assistant is busy, try again in a minute."}), 503
        if anon and message and not free.take(visitor):    # counted before the turn, given back if it fails
            service.release_slot(anon)
            return _refused(free_chat.USED, 429, service.free_state(free.per_browser, visitor))
        started = time.perf_counter()
        turn_id = telemetry.new_turn_id()              # made before the work, so every outcome below can carry it
        records = []
        if model is not None:
            model = service.turn_model(records, user)
        stream = body.get("stream") is True
        turn = {"session_id": body.get("session_id"), "kind": "message" if message else "action",
                "message": message, "action": None if message else action, "records": records, "map": map,
                "anon": anon}
        counted = []                                   # [True] once a free question ended in an answer
        rerank = service.allow_rerank and not (anon and not message)
        progress_at = []                               # seconds from the start to the progress line (streamed turns)

        def logged(out=None, error_type="", http_status=200):
            service.issued.add(turn_id)                # feedback is accepted for this turn from now on
            telemetry.write_turn(turn_id, out=out, error_type=error_type, http_status=http_status,
                                 seconds=time.perf_counter() - started, streamed=stream, drawn_vertices=drawn_points,
                                 progress_seconds=progress_at[0] if progress_at else None, **turn)

        def failed(error_type, status, text, retry_after=None):
            logged(error_type=error_type, http_status=status)
            return "error", status, text, retry_after

        def execute(on_progress=None):
            """Runs the turn, releases the concurrency slot and logs the turn once, whatever happens. Returns
            ("final", 200, payload, None), ("error", status, text, retry_after) or ("refused", 400, text, None)."""
            def progress(event):
                progress_at.append(round(time.perf_counter() - started, 3))
                on_progress(event)

            hook = progress if on_progress is not None else None
            try:
                service.seed_spend()
                loader, cache = service.data_of(map)
                corpus = loader.get()
                state = body.get("state") if isinstance(body.get("state"), dict) else {}
                context = _clean_context(body.get("context"))
                if message:
                    out = engine.run_turn(corpus, model, message, state=state, history=_clean_history(body.get("history")),
                                          context=context, cache=cache, allow_rerank=rerank,
                                          allow_answers=service.allow_answers, on_progress=hook, map=map,
                                          drawn=drawn)
                else:
                    out = engine.run_action(corpus, state, action, model_client=model, cache=cache,
                                            allow_rerank=rerank, context=context, on_progress=hook,
                                            map=map, drawn=drawn)
            except llm.BudgetExceeded:
                return failed("BudgetExceeded", 429, allowances.GLOBAL_USED, _reset_wait(allowances.GLOBAL_USED))
            except AllowanceUsed as exc:               # a button turn that needed a model call
                return failed("AllowanceUsed", 429, str(exc), _reset_wait(str(exc)))
            except ValueError as exc:
                if not progress_at:                    # a refused action: nothing ran, nothing is written
                    return "refused", 400, "That action isn't valid.", None
                sys.stderr.write(f"ERROR in /ask: {type(exc).__name__}\n")
                return failed(type(exc).__name__, 500, GENERIC_ERROR)
            except llm.ModelOutputError:
                return failed("ModelOutputError", 502, GENERIC_ERROR)
            except Exception as exc:  # the map must keep working whatever the chat does
                sys.stderr.write(f"ERROR in /ask: {type(exc).__name__}\n")
                return failed(type(exc).__name__, 500, GENERIC_ERROR)
            finally:
                service.release_slot(anon)
            logged(out)
            usage = out.get("usage") or []
            service.log(json.dumps({"turn_id": turn_id, "chat": out.get("route"),
                                    "kind": "message" if message else "action",
                                    **({"map": map} if map != "active" else {}),
                                    **({"anon": True} if anon else {}),
                                    # that an area was drawn and how many points, never where
                                    **({"drawn_vertices": out["drawn_vertices"]} if out.get("drawn_vertices") else {}),
                                    "guard": out.get("guard"),
                                    "verdict": (out.get("answer") or {}).get("verdict"),
                                    "calls": len(usage), "input_tokens": sum(u.get("input_tokens", 0) for u in usage),
                                    "output_tokens": sum(u.get("output_tokens", 0) for u in usage),
                                    "usd": round(sum(u.get("usd", 0.0) for u in usage), 6),
                                    "today_usd": service.ledger.total(),
                                    "seconds": round(time.perf_counter() - started, 2),
                                    **({"progress_seconds": progress_at[0]} if progress_at else {}),
                                    "mls": [r.get("mls") for r in out.get("results") or []][:5]}))
            return "final", 200, {**public_payload(out, map), "turn_id": turn_id}, None

        def execute_and_charge(on_progress=None):
            """The turn, then its billed dollars (every call, also one that failed after it was billed) go to the
            user's allowance, or to the signed-out visitors' budget. Then the meter is read, so the answer shows the
            spend of this turn. A free question that did not end in an answer from a billed call is given back."""
            result = None
            try:
                result = execute(on_progress)
                return result
            finally:
                usd = round(sum(r.get("usd", 0.0) for r in records), 6)
                if not anon:
                    service.allowance.add(user["id"], usd)
                else:
                    if usd:
                        service.anon_ledger.add({"purpose": "anon", "usd": usd})
                    if message:
                        if result is not None and result[0] == "final" and records:
                            counted.append(True)
                        else:
                            free.give_back(visitor, turn_id)

        def tally():
            """What the page draws after a turn: the user's meter (D52), or the free questions left (D58)."""
            if anon:
                return {"free": service.free_state(used + len(counted), visitor)}
            return {"meter": service.meter(user)}

        def with_cookie(response):
            """Writes the browser's count with this try added."""
            until = expires or free.new_expiry()
            response.set_cookie(free_chat.COOKIE_NAME, free.cookie(used + 1, until, turn_id),
                                max_age=max(1, int(until - free.clock())), httponly=True, samesite="Lax",
                                secure=not accounts.is_local_request(), path="/")
            return response

        def respond(result):
            """The plain JSON answer of a result."""
            kind, status, value, retry_after = result
            if kind == "final":
                response = jsonify({**value, **tally()})
                return with_cookie(response) if counted else response
            if kind == "refused":
                return jsonify({"error": value}), status
            return _error(turn_id, value, status, retry_after, **tally())

        if not stream:
            return respond(execute_and_charge())

        # Streamed (D47): the turn runs on its own thread, so this request can send the progress line while the rerank
        # call is still running. That thread holds the slot and logs the turn until the turn is over, also when the
        # visitor has gone (a closed tab cannot cancel a model call that is already running).
        events = queue.Queue()

        def work():
            result = ("error", 500, GENERIC_ERROR, None)
            try:
                result = execute_and_charge(on_progress=lambda event: events.put(("progress", event)))
            finally:
                events.put(("done", result))

        threading.Thread(target=work, name=f"ask-{turn_id}", daemon=True).start()
        first_kind, first = events.get()               # waits like a plain turn until there is something to send
        if first_kind == "done" and first[0] != "final":
            return respond(first)                      # nothing sent yet: the usual JSON error and status code

        def lines():
            if first_kind == "done":                   # not a ranked search: no progress line, the answer only
                yield _line({"type": "final", **first[2], **tally()})
                return
            yield _line({"type": "progress", "turn_id": turn_id, **first})
            kind, result = events.get()
            while kind != "done":
                kind, result = events.get()
            if result[0] == "final":
                yield _line({"type": "final", **result[2], **tally()})
            else:
                yield _line({"type": "error", "error": result[2], "turn_id": turn_id, **tally()})

        response = make_response(Response(stream_with_context(lines()), mimetype=NDJSON, headers=STREAM_HEADERS))
        # The headers leave before a ranked search is over, so its cookie goes out with the try added; if the turn then
        # fails, give_back marks this turn_id and the cookie reads one lower (free_chat.read).
        if anon and message and (counted or first_kind == "progress"):
            with_cookie(response)
        return response

    @bp.route("/ask/feedback", methods=["POST"])
    def feedback():
        if not service.authed():
            return jsonify({"error": "Sign in to use the chat."}), 401
        if not request.headers.get(accounts.CSRF_HEADER):
            return jsonify({"error": "Missing request header."}), 403
        if not request.is_json:
            return jsonify({"error": "Send JSON."}), 415
        wait = service.feedback_limiter.hit(_visitor())
        if wait:
            return _too_many(wait, "Too many ratings. Wait a minute, then try again.")
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return jsonify({"error": "Send a rating."}), 400
        turn_id, rating, comment = body.get("turn_id"), body.get("rating"), body.get("comment")
        reasons = _clean_reasons(body.get("reasons"))
        if telemetry.turn_day(turn_id) is None or rating not in telemetry.RATINGS or reasons is None:
            return jsonify({"error": "Bad rating."}), 400
        if comment is not None and (not isinstance(comment, str) or len(comment) > telemetry.MAX_COMMENT):
            return jsonify({"error": f"Comments are limited to {telemetry.MAX_COMMENT} characters."}), 400
        if turn_id not in service.issued:              # only answers this server gave in the last 24 h
            return jsonify({"error": "Unknown answer."}), 404
        telemetry.write_feedback(turn_id, rating, reasons, (comment or "").strip())
        return "", 204

    return bp

