"""The listing chat on /ottawa_active: private, password-protected, work in progress (P12, D35).

Routes (all under /ask, so the session cookie is never sent anywhere else):
    GET  /ask/status   {enabled, authed, ready}: whether the chat is switched on, this browser is logged in, the data loaded
    POST /ask/login    {"password": "..."} -> sets the session cookie. 401 wrong, 429 after 5 tries in 15 min, 503 disabled
    POST /ask/logout   clears the cookie
    POST /ask          one turn: {"message": "..."} (at most MAX_MESSAGE characters; one Haiku call) or {"action": {...}} (a button, no API call), with
                       {"state", "history", "context"}. Checks the cookie FIRST: without it nothing loads, nothing is
                       called and no budget is used (401).

Safety rules (from the build prompt):
- The password is CHAT_PASSWORD, checked only here with hmac.compare_digest on bytes. Unset or under 12 characters: the
  chat is disabled and every route answers 503 (fail closed). It never appears in responses or logs.
- The cookie is signed (itsdangerous) with a random key made when the process starts, so a restart, a redeploy or a
  password change (which needs a restart) logs everyone out. HttpOnly, SameSite=Strict, Path=/ask, 7 days, Secure
  except on localhost.
- Limits, in memory (one gunicorn worker and one replica, D24/D28; with more, each would count on its own):
  CHAT_PER_HOUR / CHAT_PER_DAY typed messages per visitor, CHAT_ACTIONS_PER_MINUTE button presses per visitor, at most
  CHAT_CONCURRENCY turns at once ("busy, try again"), and CHAT_DAILY_USD of API spend for the whole app per UTC day.
- Logged per turn: route, calls, tokens, cost, latency and returned MLS numbers. Never the message text or the address.
- Topic guardrail (D37): an empty or whitespace-only message is refused (400) before anything runs; prompt injection and
  "write me a poem/code" are caught by redfin.search.guard before any model call; the criteria call flags the rest as
  off_topic. Both get a fixed reply (route off_topic), still count against the hourly/daily limits and are logged.
  History turns the guard flags are dropped, so a blocked message never reaches the next turn's prompt.
- Wish ranking (the rerank call) is off unless CHAT_RERANK=1: its quality is still being measured (phase b).
- Answers to questions about one home (D41, the answer call) are off unless CHAT_ANSWERS=1: off, such a question gets
  the home's fact sheet. The verdict (never the question or the answer) is logged.
"""
import hmac
import json
import os
import secrets
import sys
import threading
import time
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

try:
    from . import ratelimit
except ImportError:
    import ratelimit

from redfin import config as redfin_config
from redfin.search import data, engine, guard, llm

COOKIE = "qi_chat"
COOKIE_DAYS = 7
MIN_PASSWORD = 12
MAX_MESSAGE = 200          # characters per typed message; the page's textarea maxlength comes from here
LOCAL_HOSTS = ("localhost", "127.0.0.1", "[::1]")


def _env_int(name, default):
    try:
        return int(os.getenv(name, default))
    except ValueError:
        return int(default)


class DailyLedger(llm.Ledger):
    """In-memory spend for the current UTC day only: `total()` is what LLM.call compares with the daily cap."""

    def __init__(self, clock=lambda: datetime.now(timezone.utc)):
        super().__init__(path=None)
        self._clock = clock

    def _today(self):
        return self._clock().date().isoformat()

    def add(self, entry):
        super().add({**entry, "day": self._today()})

    def total(self):
        today = self._today()
        return round(sum(e.get("usd", 0.0) for e in self.entries() if e.get("day") == today), 6)

    def entries(self):
        with self._lock:
            today = self._today()
            self._memory = [e for e in self._memory if e.get("day") == today]   # forget earlier days
            return list(self._memory)


class ChatService:
    def __init__(self, password=None, loader=None, client_factory=None, per_hour=30, per_day=100,
                 actions_per_minute=60, concurrency=2, daily_usd=1.0, allow_rerank=False, allow_answers=False,
                 log=None):
        self.password = password.encode("utf-8") if password and len(password) >= MIN_PASSWORD else None
        self.loader = loader or data.CorpusLoader(data.azure_tables)
        self.client_factory = client_factory
        self.login_limiter = ratelimit.RateLimiter(5, window=15 * 60)
        self.hour_limiter = ratelimit.RateLimiter(per_hour, window=3600)
        self.day_limiter = ratelimit.RateLimiter(per_day, window=86400)
        self.action_limiter = ratelimit.RateLimiter(actions_per_minute, window=60)
        self.slots = threading.BoundedSemaphore(max(1, concurrency))
        self.ledger = DailyLedger()
        self.daily_usd = daily_usd
        self.allow_rerank = allow_rerank
        self.allow_answers = allow_answers
        self.cache = engine.ResultCache()
        self.serializer = URLSafeTimedSerializer(secrets.token_bytes(32), salt="qi-chat-session")
        self.log = log or (lambda line: print(line, flush=True))
        self._client = None

    @classmethod
    def from_env(cls):
        has_key = bool(os.getenv("ANTHROPIC_API_KEY"))
        return cls(password=os.getenv("CHAT_PASSWORD"),
                   client_factory=llm.make_client if has_key else None,
                   per_hour=_env_int("CHAT_PER_HOUR", 30), per_day=_env_int("CHAT_PER_DAY", 100),
                   actions_per_minute=_env_int("CHAT_ACTIONS_PER_MINUTE", 60),
                   concurrency=_env_int("CHAT_CONCURRENCY", 2),
                   daily_usd=float(os.getenv("CHAT_DAILY_USD", "1.00")),
                   allow_rerank=os.getenv("CHAT_RERANK", "0") == "1",
                   allow_answers=os.getenv("CHAT_ANSWERS", "0") == "1")

    @property
    def enabled(self):
        return self.password is not None

    def clear(self):
        """After /refresh-data: the next authorised turn reloads the tables."""
        self.loader.clear()
        self.cache.clear()

    # ---- session -------------------------------------------------------------------------------------------------
    def authed(self):
        token = request.cookies.get(COOKIE)
        if not token:
            return False
        try:
            self.serializer.loads(token, max_age=COOKIE_DAYS * 86400)
            return True
        except (BadSignature, SignatureExpired):
            return False

    def password_ok(self, given):
        if not isinstance(given, str) or not self.enabled:
            return False
        return hmac.compare_digest(given.encode("utf-8"), self.password)

    def model(self):
        if self.client_factory is None:
            return None
        if self._client is None:
            self._client = llm.LLM(self.client_factory(), ledger=self.ledger, budget_usd=self.daily_usd, run_id="web")
        return self._client


def _visitor():
    return ratelimit.client_key(request.remote_addr)


def _local():
    return request.host.split(":")[0].lower() in LOCAL_HOSTS or request.host.startswith("[::1]")


def _too_many(wait, message):
    response = jsonify({"error": message})
    response.status_code = 429
    response.headers["Retry-After"] = str(int(wait))
    return response


def _photo(blob):
    if not isinstance(blob, str) or blob.strip() in ("", "None", "nan"):
        return None
    return f"{redfin_config.PUBLIC_BLOB_URL}{blob.strip()}"


RESULT_FIELDS = ("rank", "mls", "address", "url", "list_price", "beds", "baths", "property_type", "days_on_market",
                 "neighbourhood", "latitude", "longitude", "as_of", "quote", "reason", "reason_source",
                 "price_changes", "price_vs_original")


def public_payload(out):
    """What the browser gets: the answer and the page actions. No costs, tokens or internal state."""
    results = [{**{k: r.get(k) for k in RESULT_FIELDS}, "photo": _photo(r.get("photo_blob"))}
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


def _clean_context(context):
    context = context if isinstance(context, dict) else {}
    selected = context.get("selected_mls")
    shown = context.get("shown_mls") if isinstance(context.get("shown_mls"), list) else []
    return {"selected_mls": str(selected)[:20] if selected else None, "shown_mls": [str(m)[:20] for m in shown[:5]]}


def make_blueprint(service):
    bp = Blueprint("chat", __name__)

    def set_cookie(response):
        response.set_cookie(COOKIE, service.serializer.dumps({"v": 1}), max_age=COOKIE_DAYS * 86400, httponly=True,
                            secure=not _local(), samesite="Strict", path="/ask")
        return response

    @bp.route("/ask/status", methods=["GET"])
    def status():
        return jsonify({"enabled": service.enabled, "authed": service.enabled and service.authed(),
                        "ready": service.loader.ready})

    @bp.route("/ask/login", methods=["POST"])
    def login():
        if not service.enabled:
            return jsonify({"error": "The chat is switched off."}), 503
        if not request.is_json:
            return jsonify({"error": "Send JSON."}), 415
        wait = service.login_limiter.hit(_visitor())
        if wait:
            return _too_many(wait, "Too many tries. Wait a few minutes, then try again.")
        body = request.get_json(silent=True) or {}
        if not service.password_ok(body.get("password")):
            return jsonify({"error": "Wrong password."}), 401
        return set_cookie(jsonify({"ok": True}))

    @bp.route("/ask/logout", methods=["POST"])
    def logout():
        response = jsonify({"ok": True})
        response.delete_cookie(COOKIE, path="/ask", samesite="Strict", secure=not _local(), httponly=True)
        return response

    @bp.route("/ask", methods=["POST"])
    def ask():
        if not service.enabled:
            return jsonify({"error": "The chat is switched off."}), 503
        if not service.authed():                       # first: nothing loads, nothing is called without the cookie
            return jsonify({"error": "Log in to use the chat."}), 401
        if not request.is_json:
            return jsonify({"error": "Send JSON."}), 415
        body = request.get_json(silent=True) or {}
        message, action = body.get("message"), body.get("action")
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
        visitor = _visitor()
        if message:
            model = service.model()
            if model is None:
                return jsonify({"error": "The chat isn't set up on this server (no API key)."}), 503
            for limiter, text in ((service.hour_limiter, "You've reached this hour's questions. Try again later."),
                                  (service.day_limiter, "You've used today's questions. The map and filters still work.")):
                wait = limiter.hit(visitor)
                if wait:
                    return _too_many(wait, text)
        else:
            model = service.model()
            wait = service.action_limiter.hit(visitor)
            if wait:
                return _too_many(wait, "Too many requests. Wait a minute, then try again.")
        if not service.slots.acquire(blocking=False):
            return jsonify({"error": "The assistant is busy, try again in a minute."}), 503
        started = time.perf_counter()
        try:
            corpus = service.loader.get()
            state = body.get("state") if isinstance(body.get("state"), dict) else {}
            context = _clean_context(body.get("context"))
            if message:
                out = engine.run_turn(corpus, model, message, state=state, history=_clean_history(body.get("history")),
                                      context=context, cache=service.cache, allow_rerank=service.allow_rerank,
                                      allow_answers=service.allow_answers)
            else:
                out = engine.run_action(corpus, state, action, model_client=model, cache=service.cache,
                                        allow_rerank=service.allow_rerank, context=context)
        except llm.BudgetExceeded:
            return _too_many(3600, "Today's chat budget is used up. The map and filters still work.")
        except ValueError:
            return jsonify({"error": "That action isn't valid."}), 400
        except llm.ModelOutputError:
            return jsonify({"error": "I couldn't answer that. Your filters didn't change."}), 502
        except Exception as exc:  # the map must keep working whatever the chat does
            sys.stderr.write(f"ERROR in /ask: {type(exc).__name__}\n")
            return jsonify({"error": "I couldn't answer that. Your filters didn't change."}), 500
        finally:
            service.slots.release()
        usage = out.get("usage") or []
        service.log(json.dumps({"chat": out.get("route"), "kind": "message" if message else "action",
                                "guard": out.get("guard"),
                                "verdict": (out.get("answer") or {}).get("verdict"),
                                "calls": len(usage), "input_tokens": sum(u.get("input_tokens", 0) for u in usage),
                                "output_tokens": sum(u.get("output_tokens", 0) for u in usage),
                                "usd": round(sum(u.get("usd", 0.0) for u in usage), 6),
                                "today_usd": service.ledger.total(),
                                "seconds": round(time.perf_counter() - started, 2),
                                "mls": [r.get("mls") for r in out.get("results") or []][:5]}))
        return jsonify(public_payload(out))

    return bp

