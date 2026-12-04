"""User accounts (phase 1 of docs/ACCOUNTS_PLAN.md, D51). Setup: docs/ACCOUNTS_SETUP.md.

Routes (JSON POSTs need the X-Requested-With header, so a cross-site form cannot send them):
    GET  /account                 the sign-in / sign-up / reset / settings page
    GET  /privacy                 what is stored and why
    GET  /account/me              {signed_in, username, admin, signup_available, turnstile_site_key}
    POST /account/signup          {email, username, password, turnstile_token} -> a 6-digit code is emailed
    POST /account/signup/resend   {email}
    POST /account/signup/verify   {email, code} -> the account exists from here on, and this browser is signed in
    POST /account/login           {login (email or username), password}
    POST /account/logout
    POST /account/reset/request   {email, turnstile_token} -> always "If an account exists for that email, we sent a code"
    POST /account/reset/confirm   {email, code, password}
    POST /account/password        {current, password}   (signed in)
    POST /account/delete          {password}            (signed in) -> every row of the user, in every table, is deleted

Storage: Azure Tables in the existing storage account (no connection string: in memory, for local runs and tests).
    users           PK "user",     RK user id (random)  email, username, password_hash (scrypt), session_gen, created_at
    useremail       PK "email",    RK email (lowercase)  user_id   } written with create_entity, which fails when the row
    username        PK "username", RK username (lower)   user_id   } exists: two sign-ups can never get the same one
    pendingsignups  PK "signup",   RK email   username, password_hash, code_hash, expires, attempts, sends, window_start, last_sent
    passwordresets  PK "reset",    RK email   code_hash, expires, attempts, sends, window_start, last_sent
Never stored or logged: the password, a code (only its HMAC with SECRET_KEY), the IP address. Failures are logged as the
exception type only.

The session is Flask's signed cookie (SECRET_KEY): the user id and the user's session_gen. Changing or resetting the
password bumps session_gen, which signs out every other browser. The admin is not a row: username "admin", password
checked against ADMIN_PASSWORD_HASH (make one with `python -m app.make_password_hash`).

Limits are in memory (one process, D24/D28): 20 sign-up / resend / reset requests per visitor per hour, 5 failed login
tries per 15 minutes per visitor and per account (a try is counted before the check and taken back when it is right). The per-email limits on codes (one send per 60 s, 5 per hour, 5 wrong tries per
code) are in the table rows, so they survive a restart.
"""
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from flask import Blueprint, g, jsonify, render_template, request, session
from flask.sessions import SecureCookieSessionInterface
from werkzeug.security import check_password_hash, generate_password_hash

from redfin.saved import store as saved_tables

try:
    from . import ratelimit
except ImportError:
    import ratelimit

# ---------------- rules (docs/ACCOUNTS_PLAN.md, phase 1) ---------------------------------------------------------------
USERS, EMAIL_INDEX, NAME_INDEX, PENDING, RESETS = "users", "useremail", "username", "pendingsignups", "passwordresets"
USER_PK, EMAIL_PK, NAME_PK, SIGNUP_PK, RESET_PK = "user", "email", "username", "signup", "reset"
TABLES = (USERS, EMAIL_INDEX, NAME_INDEX, PENDING, RESETS)
# Tables of later phases whose rows have PartitionKey = user id. Deleting an account empties the user's partition in each
# (a table that does not exist yet is skipped). The saved searches (phase 4) have more than one level (a search's matches
# are keyed by the search), so delete_user removes them through redfin.saved.store.
USER_PARTITION_TABLES = ("userspend", "favourites")
# Tables created on first use: this module's own, the per-user chat spend (app/allowance.py, phase 2), the favourites
# (app/favourites.py, phase 3) and the saved searches (app/searches.py, phase 4).
CREATE_ON_USE = TABLES + ("userspend", "favourites") + saved_tables.TABLES

RESERVED = frozenset({"admin", "administrator", "root", "support", "help", "system", "moderator", "mod", "staff",
                      "quartier", "quartierinsights", "null", "undefined", "me", "account", "api"})
USERNAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{2,19}$")
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
CODE_RE = re.compile(r"^\d{6}$")
MAX_EMAIL = 254
PASSWORD_MIN, PASSWORD_MAX = 10, 128

CODE_SECONDS = 10 * 60          # a code is valid 10 minutes
CODE_TRIES = 5                  # wrong tries, then the code is void
RESEND_SECONDS = 60             # one send per email per minute
SENDS_PER_HOUR = 5              # per email
REQUESTS_PER_HOUR = 20          # sign-up, resend and reset requests per visitor
LOGIN_TRIES, LOGIN_WINDOW = 5, 15 * 60
SWEEP_SECONDS = 24 * 3600       # stale sign-ups and reset codes are swept once a day (and deleted when read)
ORPHAN_SECONDS = 10 * 60        # an index row whose user row is missing this long after it was made is freed

SESSION_DAYS = 30
COOKIE_NAME = "qi_session"
CSRF_HEADER = "X-Requested-With"
ADMIN_ID = ADMIN_NAME = "admin"
LOCAL_HOSTS = ("localhost", "127.0.0.1", "[::1]")

LOGIN_ERROR = "Email/username or password is wrong."
RESET_SENT = "If an account exists for that email, we sent a code."
SIGNUP_OFF = "Sign-up is not available right now."
CHECK_FAILED = "Please complete the check above, then try again."

EMAIL_TEXT = {
    "signup": ("Your QuartierInsights sign-up code",
               "Your code to finish creating your QuartierInsights account is:\n\n    {code}\n\n"
               "It expires in 10 minutes.\n\n"
               "If you didn't ask for this, ignore this email: no account is created without the code.\n"),
    "reset": ("Your QuartierInsights password reset code",
              "Your code to reset your QuartierInsights password is:\n\n    {code}\n\n"
              "It expires in 10 minutes.\n\n"
              "If you didn't ask for this, ignore this email: your password stays the same.\n"),
}


def _warn(message):
    sys.stderr.write(f"WARNING accounts: {message}\n")


def _log_failure(what, exc):
    """The exception type only: an Azure error can carry the account name, an email address or a URL with a key."""
    sys.stderr.write(f"ERROR accounts: {what}: {type(exc).__name__}\n")


def is_local_request():
    host = request.host.split(":")[0].lower()
    return host in LOCAL_HOSTS or request.host.startswith("[::1]")


# ---------------- validation (pure) ---------------------------------------------------------------------------------
def normalise_email(value):
    return value.strip().lower() if isinstance(value, str) else ""


def email_error(email):
    if not email or len(email) > MAX_EMAIL or not EMAIL_RE.match(email):
        return "Enter a valid email address."
    return None


def username_error(username):
    if not isinstance(username, str) or not USERNAME_RE.match(username):
        return "Usernames are 3-20 letters, digits or _, and start with a letter."
    if username.lower() in RESERVED:
        return "That username is reserved. Choose another."
    return None


def password_error(password, username="", email=""):
    if not isinstance(password, str) or not PASSWORD_MIN <= len(password) <= PASSWORD_MAX:
        return f"Passwords are {PASSWORD_MIN}-{PASSWORD_MAX} characters."
    if password.lower() in {str(username or "").lower(), str(email or "").lower()}:
        return "The password can't be your username or your email."
    return None


def hash_password(password):
    return generate_password_hash(password, method="scrypt")


def safe_next(value):
    """Where to go after signing in: a path on this site only (never //host or a full URL)."""
    if isinstance(value, str) and value.startswith("/") and not value.startswith("//") and "\\" not in value \
            and len(value) <= 200:
        return value
    return "/ottawa_active"


# ---------------- storage -------------------------------------------------------------------------------------------
class MemoryTable:
    """The part of azure.data.tables.TableClient this module uses, in memory (no connection string: local runs, tests)."""

    def __init__(self):
        self.rows = {}
        self._lock = threading.Lock()

    def create_entity(self, entity):
        key = (entity["PartitionKey"], entity["RowKey"])
        with self._lock:
            if key in self.rows:
                raise ResourceExistsError("The specified entity already exists.")
            self.rows[key] = dict(entity)

    def upsert_entity(self, entity, mode=None):
        with self._lock:
            self.rows[(entity["PartitionKey"], entity["RowKey"])] = dict(entity)

    def get_entity(self, partition_key, row_key):
        with self._lock:
            try:
                return dict(self.rows[(partition_key, row_key)])
            except KeyError:
                raise ResourceNotFoundError("The specified resource does not exist.")

    def delete_entity(self, partition_key, row_key):
        with self._lock:
            self.rows.pop((partition_key, row_key), None)

    def query_entities(self, query_filter, parameters=None):
        if query_filter != "PartitionKey eq @pk":
            raise NotImplementedError(query_filter)
        with self._lock:
            return iter([dict(r) for (pk, _), r in sorted(self.rows.items()) if pk == parameters["pk"]])

    def list_entities(self):
        with self._lock:
            return iter([dict(r) for _, r in sorted(self.rows.items())])

    def submit_transaction(self, operations):
        for operation in operations:
            if operation[0] == "delete":
                self.delete_entity(operation[1]["PartitionKey"], operation[1]["RowKey"])
            elif operation[0] == "upsert":
                self.upsert_entity(operation[1])
            else:
                raise NotImplementedError(operation[0])


def memory_tables():
    tables = {}
    return lambda name: tables.setdefault(name, MemoryTable())


def azure_tables(conn_str):
    """name -> TableClient. The tables of CREATE_ON_USE are created on first use; later phases' tables are not yet (a
    query on a table that does not exist yet finds nothing)."""
    from azure.data.tables import TableServiceClient
    service = TableServiceClient.from_connection_string(conn_str)
    clients, lock = {}, threading.Lock()

    def get(name):
        with lock:
            if name not in clients:
                if name in CREATE_ON_USE:
                    service.create_table_if_not_exists(name)
                clients[name] = service.get_table_client(name)
            return clients[name]
    return get


class Store:
    def __init__(self, get_table):
        self._table = get_table

    def table(self, name):
        """The TableClient itself, for a module with its own queries (redfin.saved.store)."""
        return self._table(name)

    def get(self, table, pk, rk):
        try:
            return dict(self._table(table).get_entity(pk, rk))
        except ResourceNotFoundError:
            return None

    def create(self, table, entity):
        """True when written; False when the row already exists (the uniqueness check that cannot race)."""
        try:
            self._table(table).create_entity(entity)
            return True
        except ResourceExistsError:
            return False

    def put(self, table, entity):
        try:
            from azure.data.tables import UpdateMode
            mode = UpdateMode.REPLACE
        except ImportError:  # pragma: no cover - azure-data-tables is in requirements.txt
            mode = None
        self._table(table).upsert_entity(entity, mode=mode)

    def delete(self, table, pk, rk):
        try:
            self._table(table).delete_entity(pk, rk)
        except ResourceNotFoundError:
            pass

    def partition(self, table, pk):
        try:
            return list(self._table(table).query_entities("PartitionKey eq @pk", parameters={"pk": pk}))
        except ResourceNotFoundError:
            return []


# ---------------- Turnstile and email -------------------------------------------------------------------------------
class TurnstileUnavailable(Exception):
    pass


class Turnstile:
    """Cloudflare Turnstile. Without TURNSTILE_SECRET the check is skipped (local development; a warning at start)."""
    URL = "https://challenges.cloudflare.com/turnstile/v0/siteverify"

    def __init__(self, site_key="", secret="", post=None):
        self.site_key, self._secret = site_key or "", secret or ""
        self._post = post or self._urllib_post

    @property
    def enabled(self):
        return bool(self._secret)

    @staticmethod
    def _urllib_post(url, fields):
        data = urllib.parse.urlencode(fields).encode()
        with urllib.request.urlopen(urllib.request.Request(url, data=data, method="POST"), timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))

    def verify(self, token):
        if not self.enabled:
            return True
        if not isinstance(token, str) or not token or len(token) > 2048:
            return False
        try:
            result = self._post(self.URL, {"secret": self._secret, "response": token})
        except Exception as exc:
            _log_failure("checking Turnstile", exc)
            raise TurnstileUnavailable() from exc
        return isinstance(result, dict) and result.get("success") is True


class AcsMailer:
    """Azure Communication Services Email. The send is accepted by ACS before this returns; delivery is not awaited."""
    local_only = False

    def __init__(self, conn_str, sender):
        self._conn, self.sender = conn_str, sender
        self._client = None

    def send(self, to, subject, text):
        if self._client is None:
            from azure.communication.email import EmailClient
            self._client = EmailClient.from_connection_string(self._conn)
        self._client.begin_send({"senderAddress": self.sender, "recipients": {"to": [{"address": to}]},
                                 "content": {"subject": subject, "plainText": text}})


class ConsoleMailer:
    """EMAIL_DEV_LOG=1 and no ACS: prints the email (with the code) to the console. Refused on any host but localhost,
    so a stray EMAIL_DEV_LOG=1 in production cannot put codes in a log."""
    local_only = True

    def send(self, to, subject, text):
        print(f"[EMAIL_DEV_LOG] to {to}: {subject}\n{text}", flush=True)


# ---------------- configuration -------------------------------------------------------------------------------------
def secret_key_from_env():
    """SECRET_KEY (Container App secret flask-secret). Missing or short: a random key for this process, with a warning;
    sessions and codes then end at the next restart."""
    key = os.getenv("SECRET_KEY", "")
    if len(key) >= 32:
        return key
    _warn("SECRET_KEY is not set (or under 32 characters): using a random key, so every restart signs everyone out.")
    return secrets.token_urlsafe(48)


class _SessionInterface(SecureCookieSessionInterface):
    def get_cookie_secure(self, app):
        """Secure everywhere except on local http (the deployed app sees http behind Azure's proxy, but its host is real)."""
        return not is_local_request()


def configure_session(app, secret_key):
    app.secret_key = secret_key
    app.config.update(SESSION_COOKIE_NAME=COOKIE_NAME, SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax",
                      PERMANENT_SESSION_LIFETIME=timedelta(days=SESSION_DAYS),
                      SESSION_REFRESH_EACH_REQUEST=False)   # 30 days from signing in, not from the last visit
    app.session_interface = _SessionInterface()


# ---------------- the service ---------------------------------------------------------------------------------------
class AccountService:
    def __init__(self, store, secret_key, mailer=None, turnstile=None, admin_hash="", clock=time.time,
                 background=None, privacy_contact=""):
        self.store = store
        self._key = secret_key.encode("utf-8") if isinstance(secret_key, str) else secret_key
        self.mailer = mailer
        self.turnstile = turnstile or Turnstile()
        self.admin_hash = admin_hash or ""
        self.admin_gen = hashlib.sha256(self.admin_hash.encode()).hexdigest()[:16] if self.admin_hash else ""
        self.clock = clock
        self.background = background or (lambda fn: threading.Thread(target=fn, daemon=True).start())
        self.privacy_contact = privacy_contact
        self.request_limiter = ratelimit.RateLimiter(REQUESTS_PER_HOUR, window=3600)
        self.login_visitor_limiter = ratelimit.RateLimiter(LOGIN_TRIES, window=LOGIN_WINDOW)
        self.login_account_limiter = ratelimit.RateLimiter(LOGIN_TRIES, window=LOGIN_WINDOW)
        self._lock = threading.Lock()   # one code check or code send at a time (attempt and send counters stay exact)
        self._swept_at = None
        self._dummy_hash = None

    @classmethod
    def from_env(cls, secret_key):
        conn = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "")
        if not conn:
            _warn("no AZURE_STORAGE_CONNECTION_STRING: accounts are kept in memory until the process stops.")
        acs, sender = os.getenv("ACS_EMAIL_CONNECTION_STRING", ""), os.getenv("EMAIL_SENDER", "")
        if acs and sender:
            mailer = AcsMailer(acs, sender)
        elif os.getenv("EMAIL_DEV_LOG") == "1":
            mailer = ConsoleMailer()
            _warn("EMAIL_DEV_LOG=1: codes are printed to this console (localhost only).")
        else:
            mailer = None
            _warn("no ACS_EMAIL_CONNECTION_STRING / EMAIL_SENDER: sign-up and password reset answer 503.")
        site, secret = os.getenv("TURNSTILE_SITE_KEY", ""), os.getenv("TURNSTILE_SECRET", "")
        if not secret:
            _warn("no TURNSTILE_SECRET: the bot check on sign-up and password reset is skipped.")
        elif not site:
            _warn("TURNSTILE_SECRET is set but TURNSTILE_SITE_KEY is not: the page cannot show the check.")
        admin_hash = os.getenv("ADMIN_PASSWORD_HASH", "")
        if admin_hash and not admin_hash.startswith("scrypt:"):
            _warn("ADMIN_PASSWORD_HASH is not an scrypt hash from app.make_password_hash: the admin cannot sign in.")
            admin_hash = ""
        return cls(Store(azure_tables(conn) if conn else memory_tables()), secret_key, mailer=mailer,
                   turnstile=Turnstile(site, secret), admin_hash=admin_hash,
                   privacy_contact=os.getenv("PRIVACY_CONTACT_EMAIL", ""))

    # ---- small helpers ---------------------------------------------------------------------------------------------
    def sign(self, text):
        """HMAC-SHA256 of `text` with SECRET_KEY, in hex. Start the text with what it is for, so one use's signature is
        never good for another (codes here; the free-question cookie, app/free_chat.py)."""
        return hmac.new(self._key, text.encode("utf-8"), hashlib.sha256).hexdigest()

    def code_hash(self, purpose, email, code):
        return self.sign(f"{purpose}|{email}|{code}")

    def mail_available(self):
        if self.mailer is None:
            return False
        return not getattr(self.mailer, "local_only", False) or is_local_request()

    def dummy_hash(self):
        """Checked when the account does not exist, so a wrong username takes as long as a wrong password."""
        if self._dummy_hash is None:
            self._dummy_hash = hash_password(secrets.token_urlsafe(16))
        return self._dummy_hash

    def _stale(self, row, now):
        """A code row nobody can use any more and that no longer holds this hour's send count."""
        return now > row.get("expires", 0) and now - row.get("window_start", 0) >= 3600

    def _live_row(self, table, pk, email, now):
        row = self.store.get(table, pk, email)
        if row is not None and self._stale(row, now):
            self.store.delete(table, pk, email)
            return None
        return row

    def sweep_if_due(self):
        now = self.clock()
        if self._swept_at is not None and now - self._swept_at < SWEEP_SECONDS:
            return
        self._swept_at = now
        try:
            for table, pk in ((PENDING, SIGNUP_PK), (RESETS, RESET_PK)):
                for row in self.store.partition(table, pk):
                    if self._stale(row, now):
                        self.store.delete(table, pk, row["RowKey"])
        except Exception as exc:
            _log_failure("sweeping old codes", exc)

    @staticmethod
    def send_wait(row, now):
        """(seconds to wait, message) before another code may go to this email, or (0, None)."""
        if row is None:
            return 0, None
        since = now - row.get("last_sent", 0)
        if since < RESEND_SECONDS:
            wait = int(RESEND_SECONDS - since) + 1
            return wait, f"Wait {wait} seconds before asking for a new code."
        if now - row.get("window_start", 0) < 3600 and row.get("sends", 0) >= SENDS_PER_HOUR:
            return int(row["window_start"] + 3600 - now) + 1, "Too many codes for this email. Try again in an hour."
        return 0, None

    def new_code_fields(self, purpose, email, row, now):
        """(code, the fields of a fresh code row): a new code voids the old one and resets its tries."""
        code = f"{secrets.randbelow(10 ** 6):06d}"
        same_window = row is not None and now - row.get("window_start", 0) < 3600
        return code, {"code_hash": self.code_hash(purpose, email, code), "expires": now + CODE_SECONDS, "attempts": 0,
                      "sends": row.get("sends", 0) + 1 if same_window else 1,
                      "window_start": row["window_start"] if same_window else now, "last_sent": now}

    def check_code(self, purpose, table, row, email, code, now):
        """None when right; else the error (a wrong try is counted in the row)."""
        if row is None:
            return "This code has expired. Start again."
        if now > row.get("expires", 0):
            return "This code has expired. Ask for a new one."
        if row.get("attempts", 0) >= CODE_TRIES:
            return "Too many wrong codes. Ask for a new one."
        if hmac.compare_digest(self.code_hash(purpose, email, code), row.get("code_hash", "")):
            return None
        row["attempts"] = row.get("attempts", 0) + 1
        self.store.put(table, row)
        return "That code is wrong." + (" Ask for a new one." if row["attempts"] >= CODE_TRIES else "")

    def send_code(self, purpose, email, code):
        subject, text = EMAIL_TEXT[purpose]
        self.mailer.send(email, subject, text.format(code=code))

    # ---- users -----------------------------------------------------------------------------------------------------
    def user_id_for(self, identifier):
        """The user id for an email or a username, or None."""
        if "@" in identifier:
            row = self.store.get(EMAIL_INDEX, EMAIL_PK, normalise_email(identifier))
        else:
            row = self.store.get(NAME_INDEX, NAME_PK, identifier.lower())
        return row.get("user_id") if row else None

    def user_row(self, user_id):
        return self.store.get(USERS, USER_PK, user_id) if user_id else None

    def _taken(self, table, pk, rk):
        """True when this email / username belongs to an account. An index row whose user row has been missing for over
        ORPHAN_SECONDS (an account delete that stopped half way) is freed."""
        row = self.store.get(table, pk, rk)
        if row is None:
            return False
        if self.user_row(row.get("user_id")) is not None:
            return True
        if self.clock() - row.get("created", 0) > ORPHAN_SECONDS:
            self.store.delete(table, pk, rk)
            return False
        return True

    def _claim(self, table, pk, rk, user_id, now):
        if self.store.create(table, {"PartitionKey": pk, "RowKey": rk, "user_id": user_id, "created": now}):
            return True
        return not self._taken(table, pk, rk) and self.store.create(
            table, {"PartitionKey": pk, "RowKey": rk, "user_id": user_id, "created": now})

    def create_user(self, email, username, password_hash):
        """(user id, None) or (None, "email" | "username") when another account got it first."""
        now = self.clock()
        user_id = secrets.token_hex(16)
        if not self._claim(EMAIL_INDEX, EMAIL_PK, email, user_id, now):
            return None, "email"
        if not self._claim(NAME_INDEX, NAME_PK, username.lower(), user_id, now):
            self.store.delete(EMAIL_INDEX, EMAIL_PK, email)
            return None, "username"
        try:
            self.store.create(USERS, {"PartitionKey": USER_PK, "RowKey": user_id, "email": email, "username": username,
                                      "password_hash": password_hash, "session_gen": 1,
                                      "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        except Exception:
            self.store.delete(NAME_INDEX, NAME_PK, username.lower())
            self.store.delete(EMAIL_INDEX, EMAIL_PK, email)
            raise
        return user_id, None

    def set_password(self, row, password):
        """New hash and session_gen + 1 (every other session ends). Returns the new session_gen."""
        row["password_hash"] = hash_password(password)
        row["session_gen"] = int(row.get("session_gen", 1)) + 1
        self.store.put(USERS, row)
        return row["session_gen"]

    def delete_user(self, user_id):
        """Every row of this user in every table of the plan. The user row goes first, so the account is gone (and every
        session ends) even if a later delete fails; a left-over index row is freed later (_taken)."""
        row = self.user_row(user_id)
        if row is None:
            return
        self.store.delete(USERS, USER_PK, user_id)
        self.store.delete(EMAIL_INDEX, EMAIL_PK, row["email"])
        self.store.delete(NAME_INDEX, NAME_PK, row["username"].lower())
        self.store.delete(PENDING, SIGNUP_PK, row["email"])
        self.store.delete(RESETS, RESET_PK, row["email"])
        for table in USER_PARTITION_TABLES:
            for r in self.store.partition(table, user_id):
                self.store.delete(table, r["PartitionKey"], r["RowKey"])
        saved_tables.SavedStore(self.store.table).delete_user(user_id)    # searches, their matches and their cache

    # ---- session ---------------------------------------------------------------------------------------------------
    def current_user(self):
        """{"id", "username", "admin"} for the signed-in browser, or None. Read once per request."""
        if "account_user" not in g:
            g.account_user = self._session_user()
        return g.account_user

    def _session_user(self):
        user_id, gen = session.get("uid"), session.get("gen")
        if not user_id:
            return None
        if user_id == ADMIN_ID:
            if self.admin_gen and isinstance(gen, str) and hmac.compare_digest(gen, self.admin_gen):
                return {"id": ADMIN_ID, "username": ADMIN_NAME, "admin": True}
        else:
            try:
                row = self.user_row(user_id)
            except Exception as exc:     # storage down: signed out for this request, the cookie is kept
                _log_failure("reading the user", exc)
                return None
            if row is not None and row.get("session_gen") == gen:
                return {"id": user_id, "username": row["username"], "admin": False}
        session.clear()                  # signed out elsewhere (password changed), deleted, or the admin hash changed
        return None

    def sign_in(self, user_id, gen):
        session.clear()
        session["uid"], session["gen"] = user_id, gen
        session.permanent = True
        g.pop("account_user", None)

    def sign_out(self):
        session.clear()
        g.pop("account_user", None)


# ---------------- routes --------------------------------------------------------------------------------------------
def _visitor():
    return ratelimit.client_key(request.remote_addr)


def _error(message, status, retry_after=None):
    response = jsonify({"error": message})
    response.status_code = status
    if retry_after:
        response.headers["Retry-After"] = str(int(retry_after))
    return response


def json_post_error():
    """The checks every state-changing JSON route makes: the custom header (a cross-site form cannot set it), JSON."""
    if not request.headers.get(CSRF_HEADER):
        return _error("Missing request header.", 403)
    if not request.is_json:
        return _error("Send JSON.", 415)
    if not isinstance(request.get_json(silent=True), dict):
        return _error("Send a JSON object.", 400)
    return None


def make_blueprint(service):
    bp = Blueprint("accounts", __name__)

    def body():
        return request.get_json(silent=True) or {}

    def requests_left():
        wait = service.request_limiter.hit(_visitor())
        return _error("Too many requests. Try again later.", 429, wait) if wait else None

    def turnstile_error(token):
        try:
            return None if service.turnstile.verify(token) else _error(CHECK_FAILED, 400)
        except TurnstileUnavailable:
            return _error("Couldn't check that you're human. Try again in a minute.", 503)

    @bp.before_request
    def check_json_posts():
        if request.method == "POST":
            return json_post_error()

    @bp.route("/account", methods=["GET"])
    def account_page():
        return render_template("account.html", turnstile_site_key=service.turnstile.site_key,
                               next_path=safe_next(request.args.get("next")))

    @bp.route("/privacy", methods=["GET"])
    def privacy_page():
        return render_template("privacy.html", contact=service.privacy_contact)

    @bp.route("/account/me", methods=["GET"])
    def me():
        user = service.current_user()
        response = jsonify({"signed_in": user is not None, "username": user and user["username"],
                            "admin": bool(user and user["admin"]), "signup_available": service.mail_available(),
                            "turnstile_site_key": service.turnstile.site_key})
        response.headers["Cache-Control"] = "no-store"
        return response

    # ---- sign-up ---------------------------------------------------------------------------------------------------
    @bp.route("/account/signup", methods=["POST"])
    def signup():
        limited = requests_left()
        if limited:
            return limited
        b = body()
        email, username, password = normalise_email(b.get("email")), b.get("username"), b.get("password")
        problem = email_error(email) or username_error(username) or password_error(password, username, email)
        if problem:
            return _error(problem, 400)
        if not service.mail_available():
            return _error(SIGNUP_OFF, 503)
        bad = turnstile_error(b.get("turnstile_token"))      # before any lookup and before any email
        if bad:
            return bad
        service.sweep_if_due()
        if service._taken(EMAIL_INDEX, EMAIL_PK, email):
            return _error("That email already has an account. Sign in, or reset your password.", 409)
        if service._taken(NAME_INDEX, NAME_PK, username.lower()):
            return _error("That username is taken. Choose another.", 409)
        password_hash = hash_password(password)
        with service._lock:
            now = service.clock()
            row = service._live_row(PENDING, SIGNUP_PK, email, now)
            wait, message = service.send_wait(row, now)
            if wait:
                return _error(message, 429, wait)
            code, fields = service.new_code_fields("signup", email, row, now)
            service.store.put(PENDING, {"PartitionKey": SIGNUP_PK, "RowKey": email, "username": username,
                                        "password_hash": password_hash, **fields})
        try:
            service.send_code("signup", email, code)
        except Exception as exc:
            _log_failure("sending the sign-up code", exc)
            return _error("Couldn't send the email. Try again in a few minutes.", 503)
        return jsonify({"ok": True, "message": "We sent a 6-digit code to your email. It expires in 10 minutes."})

    @bp.route("/account/signup/resend", methods=["POST"])
    def signup_resend():
        limited = requests_left()
        if limited:
            return limited
        email = normalise_email(body().get("email"))
        if email_error(email):
            return _error(email_error(email), 400)
        if not service.mail_available():
            return _error(SIGNUP_OFF, 503)
        with service._lock:
            now = service.clock()
            row = service._live_row(PENDING, SIGNUP_PK, email, now)
            if row is None:
                return _error("This sign-up has expired. Start again.", 400)
            wait, message = service.send_wait(row, now)
            if wait:
                return _error(message, 429, wait)
            code, fields = service.new_code_fields("signup", email, row, now)
            service.store.put(PENDING, {**row, **fields})
        try:
            service.send_code("signup", email, code)
        except Exception as exc:
            _log_failure("sending the sign-up code", exc)
            return _error("Couldn't send the email. Try again in a few minutes.", 503)
        return jsonify({"ok": True, "message": "We sent a new code."})

    @bp.route("/account/signup/verify", methods=["POST"])
    def signup_verify():
        b = body()
        email, code = normalise_email(b.get("email")), b.get("code")
        if email_error(email) or not isinstance(code, str) or not CODE_RE.match(code.strip()):
            return _error("Enter the 6-digit code from the email.", 400)
        with service._lock:
            now = service.clock()
            row = service._live_row(PENDING, SIGNUP_PK, email, now)
            problem = service.check_code("signup", PENDING, row, email, code.strip(), now)
            if problem:
                return _error(problem, 400)
            service.store.delete(PENDING, SIGNUP_PK, email)      # a code works once
        try:
            user_id, taken = service.create_user(email, row["username"], row["password_hash"])
        except Exception as exc:
            _log_failure("creating the account", exc)
            return _error("Couldn't create the account. Sign up again in a few minutes.", 503)
        if taken == "email":
            return _error("That email already has an account. Sign in, or reset your password.", 409)
        if taken == "username":
            return _error("Someone just took that username. Sign up again with another one.", 409)
        service.sign_in(user_id, 1)
        return jsonify({"ok": True, "username": row["username"]})

    # ---- sign in / out ---------------------------------------------------------------------------------------------
    @bp.route("/account/login", methods=["POST"])
    def login():
        visitor = _visitor()
        wait = service.login_visitor_limiter.hit(visitor)
        if wait:
            return _error("Too many tries. Wait a few minutes, then try again.", 429, wait)
        b = body()
        identifier, password = b.get("login"), b.get("password")
        if not isinstance(identifier, str) or not identifier.strip() or len(identifier) > MAX_EMAIL \
                or not isinstance(password, str) or len(password) > PASSWORD_MAX:
            return _error(LOGIN_ERROR, 401)
        identifier = identifier.strip()
        if identifier.lower() == ADMIN_NAME:
            wait = service.login_account_limiter.hit(ADMIN_ID)
            if wait:
                return _error("Too many tries. Wait a few minutes, then try again.", 429, wait)
            if service.admin_hash and check_password_hash(service.admin_hash, password):
                service.login_visitor_limiter.undo(visitor)
                service.login_account_limiter.undo(ADMIN_ID)
                service.sign_in(ADMIN_ID, service.admin_gen)
                return jsonify({"ok": True, "username": ADMIN_NAME, "admin": True})
            if not service.admin_hash:
                check_password_hash(service.dummy_hash(), password)
            return _error(LOGIN_ERROR, 401)
        user_id = service.user_id_for(identifier)
        account = user_id or f"?{identifier.lower()}"
        wait = service.login_account_limiter.hit(account)
        if wait:
            return _error("Too many tries. Wait a few minutes, then try again.", 429, wait)
        row = service.user_row(user_id)
        ok = check_password_hash(row["password_hash"] if row else service.dummy_hash(), password)
        if not (row and ok):
            return _error(LOGIN_ERROR, 401)
        service.login_visitor_limiter.undo(visitor)          # only failed tries count against the limits
        service.login_account_limiter.undo(account)
        service.sign_in(user_id, row["session_gen"])
        return jsonify({"ok": True, "username": row["username"], "admin": False})

    @bp.route("/account/logout", methods=["POST"])
    def logout():
        service.sign_out()
        return jsonify({"ok": True})

    # ---- password reset --------------------------------------------------------------------------------------------
    @bp.route("/account/reset/request", methods=["POST"])
    def reset_request():
        limited = requests_left()
        if limited:
            return limited
        b = body()
        email = normalise_email(b.get("email"))
        if email_error(email):
            return _error(email_error(email), 400)
        if not service.mail_available():
            return _error("Password reset is not available right now.", 503)
        bad = turnstile_error(b.get("turnstile_token"))
        if bad:
            return bad
        service.sweep_if_due()
        if service.user_row(service.user_id_for(email)) is not None:
            with service._lock:
                now = service.clock()
                row = service._live_row(RESETS, RESET_PK, email, now)
                wait, _ = service.send_wait(row, now)
                code = None
                if not wait:      # over the limit: the same answer, so the reply never says whether the account exists
                    code, fields = service.new_code_fields("reset", email, row, now)
                    service.store.put(RESETS, {"PartitionKey": RESET_PK, "RowKey": email, **fields})
            if code:
                def send():
                    try:
                        service.send_code("reset", email, code)
                    except Exception as exc:
                        _log_failure("sending the reset code", exc)
                service.background(send)   # off the request: the answer takes as long with or without an account
        return jsonify({"ok": True, "message": RESET_SENT})

    @bp.route("/account/reset/confirm", methods=["POST"])
    def reset_confirm():
        b = body()
        email, code, password = normalise_email(b.get("email")), b.get("code"), b.get("password")
        if email_error(email) or not isinstance(code, str) or not CODE_RE.match(code.strip()):
            return _error("Enter the 6-digit code from the email.", 400)
        problem = password_error(password)
        if problem:
            return _error(problem, 400)
        with service._lock:
            now = service.clock()
            row = service._live_row(RESETS, RESET_PK, email, now)
            problem = service.check_code("reset", RESETS, row, email, code.strip(), now)
            if problem:
                return _error(problem, 400)
            user = service.user_row(service.user_id_for(email))
            if user is None:
                service.store.delete(RESETS, RESET_PK, email)
                return _error("This code has expired. Start again.", 400)
            problem = password_error(password, user["username"], email)
            if problem:                                          # the code stays valid: fix the password and resend
                return _error(problem, 400)
            service.store.delete(RESETS, RESET_PK, email)
            gen = service.set_password(user, password)
        service.sign_in(user["RowKey"], gen)
        return jsonify({"ok": True, "username": user["username"]})

    # ---- settings (signed in) --------------------------------------------------------------------------------------
    def signed_in_row(password):
        """(user row, None) when signed in as a user and the password is right; else (None, error response)."""
        user = service.current_user()
        if user is None:
            return None, _error("Sign in first.", 401)
        if user["admin"]:
            return None, _error("The admin account is managed on the server.", 400)
        wait = service.login_account_limiter.hit(user["id"])
        if wait:
            return None, _error("Too many tries. Wait a few minutes, then try again.", 429, wait)
        row = service.user_row(user["id"])
        if row is None or not isinstance(password, str) or len(password) > PASSWORD_MAX \
                or not check_password_hash(row["password_hash"], password):
            return None, _error("Your current password is wrong.", 401)
        service.login_account_limiter.undo(user["id"])
        return row, None

    @bp.route("/account/password", methods=["POST"])
    def change_password():
        b = body()
        row, refused = signed_in_row(b.get("current"))
        if refused:
            return refused
        problem = password_error(b.get("password"), row["username"], row["email"])
        if problem:
            return _error(problem, 400)
        gen = service.set_password(row, b["password"])
        service.sign_in(row["RowKey"], gen)                     # this browser stays signed in, the others are out
        return jsonify({"ok": True})

    @bp.route("/account/delete", methods=["POST"])
    def delete_account():
        row, refused = signed_in_row(body().get("password"))
        if refused:
            return refused
        service.delete_user(row["RowKey"])
        service.sign_out()
        return jsonify({"ok": True})

    return bp
