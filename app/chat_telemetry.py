"""Turn logging and feedback for the listing chat (D44). What is and is not stored, retention, switches: docs/CHAT_TELEMETRY.md.

Every /ask turn that does work gets a server-made turn_id. Three Azure tables, in the same storage account as the
page-view analytics (app/analytics.py), written from one background thread so a request never waits on Azure and never
fails because of it:
    chatturns     metadata of each turn (route, models, prompt versions, tokens, cost, timings, counts, errors), 365 days
    chatcontent   the text of each turn (scrubbed message or action, answer, search state), 30 days (180 with feedback)
    chatfeedback  one 👍/👎 per turn (a new rating replaces the old), 365 days
Never stored: the IP, the user agent, the cookie, the password. Failures are logged as the exception type only.

Switches: no AZURE_STORAGE_CONNECTION_STRING (tests, local) or CHAT_TELEMETRY=0 -> everything here does nothing;
CHAT_STORE_TEXT=0 -> metadata only (no chatcontent rows, no feedback comments).

This module must stay importable without Flask and the data (scripts/chat_dashboard.py and chat_purge.py use it).
"""
import json
import logging
import os
import queue
import re
import secrets
import subprocess
import threading
from datetime import datetime, timedelta, timezone

log = logging.getLogger("chat_telemetry")

TURNS_TABLE = "chatturns"
CONTENT_TABLE = "chatcontent"
FEEDBACK_TABLE = "chatfeedback"
TABLES = (TURNS_TABLE, CONTENT_TABLE, FEEDBACK_TABLE)

TURN_KEEP_DAYS = 365             # chatturns and chatfeedback
CONTENT_KEEP_DAYS = 30           # chatcontent
CONTENT_KEEP_DAYS_FEEDBACK = 180 # chatcontent of a turn that has feedback

QUEUE_SIZE = 1000                # writes waiting; a burst beyond this is dropped, never queued without limit

# Azure Tables: a string property holds at most 64 KiB (32K UTF-16 characters), an entity at most 1 MiB.
# Every text field is cut far below that.
MAX_MESSAGE_CHARS = 1000
MAX_TEXT_CHARS = 4000
MAX_JSON_CHARS = 16000
MAX_COMMENT = 300
MAX_MLS = 5

STEPS = ("criteria", "filters", "bm25", "rerank", "answer", "verify")
REASONS = ("wrong_homes", "missed_filter", "wrong_fact", "too_slow", "other")
RATINGS = ("up", "down")

TURN_ID_RE = re.compile(r"^\d{8}T\d{12}-[0-9a-f]{8}$")
SESSION_RE = re.compile(r"^[A-Za-z0-9_-]{8,40}$")

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
# North American numbers, with or without +1, spaces, dots, dashes or brackets; not inside a longer run of digits, so
# prices, MLS numbers and coordinates are left alone.
PHONE_RE = re.compile(r"(?<![\d.])(?:\+?1[\s.-]?)?\(?\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}(?![\d])")


# ---------------- switches -------------------------------------------------
def _conn_str():
    return os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")


def is_enabled():
    """False (nothing is written or read) without a connection string or with CHAT_TELEMETRY=0."""
    return bool(_conn_str()) and os.environ.get("CHAT_TELEMETRY", "1") != "0"


def stores_text():
    return os.environ.get("CHAT_STORE_TEXT", "1") != "0"


# ---------------- pure helpers ---------------------------------------------
def utcnow():
    return datetime.now(timezone.utc)


def new_turn_id(now=None):
    """'20261201T153012123456-1a2b3c4d': sorts by time (UTC), the random tail keeps two turns in one microsecond apart."""
    now = now or utcnow()
    return f"{now.strftime('%Y%m%dT%H%M%S%f')}-{secrets.token_hex(4)}"


def turn_day(turn_id):
    """The UTC date of a turn id ('2026-12-01'), or None when it is not one."""
    if not isinstance(turn_id, str) or not TURN_ID_RE.match(turn_id):
        return None
    return f"{turn_id[0:4]}-{turn_id[4:6]}-{turn_id[6:8]}"


def clean_session_id(value):
    return value if isinstance(value, str) and SESSION_RE.match(value) else ""


def scrub(text):
    """Emails -> [email], phone numbers -> [phone]. Applied to every stored text (and to JSON before it is stored)."""
    if not text:
        return ""
    return PHONE_RE.sub("[phone]", EMAIL_RE.sub("[email]", str(text)))


def _cut(text, limit):
    text = text or ""
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _json(value, limit=MAX_JSON_CHARS):
    if value is None:
        return ""
    return _cut(scrub(json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)), limit)


def _app_version():
    """APP_VERSION from the environment (a deploy can set it to the commit SHA), else `git rev-parse` in a checkout, else
    ''. The container image has no .git, so it is '' there unless APP_VERSION is set."""
    version = os.environ.get("APP_VERSION", "").strip()
    if version:
        return version[:40]
    try:
        out = subprocess.run(["git", "rev-parse", "--short=12", "HEAD"], capture_output=True, text=True, timeout=2,
                             cwd=os.path.dirname(os.path.abspath(__file__)))
        return out.stdout.strip()[:40] if out.returncode == 0 else ""
    except Exception:
        return ""


APP_VERSION = _app_version()


# A drawn area (D59) is coordinates: stored text keeps only how many points it had
SHAPE_KEYS = ("drawn_area", "points", "drawn")


def without_shapes(value):
    """A copy of a state or an action with every drawn shape replaced by {"vertices": n}."""
    if isinstance(value, dict):
        return {k: {"vertices": len(v) if isinstance(v, list) else 0} if k in SHAPE_KEYS and v is not None
                else without_shapes(v) for k, v in value.items()}
    if isinstance(value, list):
        return [without_shapes(v) for v in value]
    return value


def step_timings(out, records):
    """{step: seconds} for one turn: the non-model steps from the engine's `timings`, the model steps (criteria,
    rerank, answer) from the calls' own records."""
    timings = {k: v for k, v in ((out or {}).get("timings") or {}).items() if k in STEPS}
    for record in records or []:
        purpose = record.get("purpose")
        if purpose in STEPS and record.get("seconds") is not None:
            timings[purpose] = round(timings.get(purpose, 0.0) + float(record["seconds"]), 4)
    return timings


def build_turn_rows(turn_id, *, session_id="", kind="message", out=None, records=(), seconds=0.0, error_type="",
                    http_status=200, message=None, action=None, now=None, store_text=True, streamed=False,
                    progress_seconds=None, map="active", anon=False, drawn_vertices=0):
    """(chatturns entity, chatcontent entity or None) for one turn. Pure. `out` is the engine's result (None when the
    turn failed), `records` the model calls the turn made (including a call that failed after it was billed).
    `streamed`: the page asked for the two-step answer (D47); `progress_seconds`: when its progress line was ready
    (None: no progress line, stored as 0). `map`: which chat the turn came from, "active" or "sold" (D48; a row
    written before the column existed is an active turn). `anon`: a signed-out visitor's free question (D58); a row
    written before the column existed is a signed-in turn. `drawn_vertices`: the points of the drawn area the request
    held (D59), used when the turn failed; a finished turn says itself what it used. Only the count is kept."""
    now = now or utcnow()
    out = out or {}
    records = [r for r in records or [] if r.get("purpose") != "turn"]
    day = turn_day(turn_id) or now.date().isoformat()
    counts = out.get("counts") or {}
    route = out.get("route_after_action") if out.get("route") == "ui_action" else out.get("route")
    vertices = int((out.get("drawn_vertices") if out else drawn_vertices) or 0)
    versions = {}
    for r in records:
        if r.get("purpose") and r.get("prompt_version"):
            versions[r["purpose"]] = r["prompt_version"]
    turn = {
        "PartitionKey": day, "RowKey": turn_id, "turn_id": turn_id, "session_id": clean_session_id(session_id),
        "created_at": now.isoformat(), "kind": kind, "map": str(map or "active"), "anon": bool(anon), "route": str(route or ""),
        "cached": bool(out.get("cached")),
        "guard": str(out.get("guard") or ""), "verdict": str((out.get("answer") or {}).get("verdict") or ""),
        "models": json.dumps(sorted({r["model"] for r in records if r.get("model")})),
        "prompt_version": json.dumps(versions, sort_keys=True), "app_version": APP_VERSION,
        "calls": len(records),
        "input_tokens": sum(int(r.get("input_tokens") or 0) for r in records),
        "output_tokens": sum(int(r.get("output_tokens") or 0) for r in records),
        "cache_read_tokens": sum(int(r.get("cache_read_input_tokens") or 0) for r in records),
        "cache_write_tokens": sum(int(r.get("cache_creation_input_tokens") or 0) for r in records),
        "usd": round(sum(float(r.get("usd") or 0.0) for r in records), 6),
        "seconds": round(float(seconds or 0.0), 3),
        "streamed": bool(streamed), "progress_seconds": round(float(progress_seconds or 0.0), 3),
        "timings": json.dumps(step_timings(out, records), sort_keys=True),
        "matched": int(counts.get("matched") or 0), "searched": int(counts.get("searched") or 0),
        "mls": json.dumps([str(r.get("mls")) for r in (out.get("results") or [])][:MAX_MLS]),
        "error_type": str(error_type or ""), "http_status": int(http_status),
        "drawn": vertices > 0, "drawn_vertices": vertices,
    }
    if not store_text:
        return turn, None
    content = {
        "PartitionKey": day, "RowKey": turn_id, "kind": kind,
        "message": _cut(scrub(message), MAX_MESSAGE_CHARS) if message else "",
        "action": _json(without_shapes(action), MAX_TEXT_CHARS) if action is not None else "",
        "headline": _cut(scrub(out.get("headline") or out.get("question") or ""), MAX_TEXT_CHARS),
        "summary": _cut(scrub(out.get("summary") or ""), MAX_TEXT_CHARS),
        "answer": _json(out.get("answer"), MAX_TEXT_CHARS) if out.get("answer") else "",
        "state": _json(without_shapes(out.get("state"))) if out.get("state") is not None else "",
    }
    return turn, content


def build_feedback_row(turn_id, rating, reasons=(), comment="", now=None, store_text=True):
    now = now or utcnow()
    return {"PartitionKey": turn_day(turn_id), "RowKey": turn_id, "rating": rating,
            "reasons": ",".join(r for r in REASONS if r in set(reasons or ())) if rating == "down" else "",
            "comment": _cut(scrub(comment), MAX_COMMENT) if (comment and store_text) else "",
            "created_at": now.isoformat()}


def purge_plan(turn_keys, content_keys, feedback_keys, today):
    """What retention deletes. Each argument is an iterable of (PartitionKey, RowKey); `today` a date. Pure.
    Returns {table: [(pk, rk), ...]}:
        chatcontent  older than CONTENT_KEEP_DAYS, or CONTENT_KEEP_DAYS_FEEDBACK when the turn has feedback
        chatturns, chatfeedback  older than TURN_KEEP_DAYS
    'Older than N days' = the turn's UTC date is before today - N."""
    content_cut = (today - timedelta(days=CONTENT_KEEP_DAYS)).isoformat()
    content_cut_fb = (today - timedelta(days=CONTENT_KEEP_DAYS_FEEDBACK)).isoformat()
    turn_cut = (today - timedelta(days=TURN_KEEP_DAYS)).isoformat()
    feedback = {rk for _, rk in feedback_keys}
    return {
        CONTENT_TABLE: [(pk, rk) for pk, rk in content_keys
                        if pk < (content_cut_fb if rk in feedback else content_cut)],
        TURNS_TABLE: [(pk, rk) for pk, rk in turn_keys if pk < turn_cut],
        FEEDBACK_TABLE: [(pk, rk) for pk, rk in feedback_keys if pk < turn_cut],
    }


# ---------------- Azure Tables ---------------------------------------------
_clients = None
_clients_lock = threading.Lock()


def _get_clients():
    """{table name: TableClient}, created on first use. The tables are created if they do not exist yet."""
    global _clients
    with _clients_lock:
        if _clients is None:
            from azure.data.tables import TableServiceClient  # not at import: tests and the web app start without it
            service = TableServiceClient.from_connection_string(_conn_str())
            _clients = {name: service.create_table_if_not_exists(name) for name in TABLES}
        return _clients


def _log_failure(what, exc):
    """The kind of error only: never its message (it could echo a row) and never the connection string."""
    code = getattr(exc, "error_code", None) or getattr(exc, "status_code", None) or ""
    log.warning("chat telemetry: %s failed (%s %s)", what, type(exc).__name__, code)


def _process(job):
    kind, entity = job
    try:
        table = _get_clients()[kind]
        if kind == FEEDBACK_TABLE:
            from azure.data.tables import UpdateMode
            table.upsert_entity(entity, mode=UpdateMode.REPLACE)
        else:
            table.create_entity(entity)
    except Exception as exc:
        _log_failure(f"writing to {kind}", exc)


_queue = queue.Queue(maxsize=QUEUE_SIZE)
_worker = None
_worker_lock = threading.Lock()


def _work():
    while True:
        job = _queue.get()
        try:
            _process(job)
        finally:
            _queue.task_done()


def _enqueue(job):
    global _worker
    with _worker_lock:
        if _worker is None or not _worker.is_alive():
            _worker = threading.Thread(target=_work, name="chat-telemetry-writer", daemon=True)
            _worker.start()
    try:
        _queue.put_nowait(job)
    except queue.Full:
        log.warning("chat telemetry: write queue full, row dropped")
        return False
    return True


def write_turn(turn_id, **fields):
    """Queues the turn's rows (build_turn_rows' arguments). Returns True when queued. Never raises, never waits."""
    if not is_enabled():
        return False
    try:
        turn, content = build_turn_rows(turn_id, store_text=stores_text(), **fields)
        queued = _enqueue((TURNS_TABLE, turn))
        if content is not None:
            _enqueue((CONTENT_TABLE, content))
        return queued
    except Exception as exc:
        _log_failure("building a turn row", exc)
        return False


def write_feedback(turn_id, rating, reasons=(), comment=""):
    """Queues the turn's feedback (replacing an earlier rating of the same turn). Never raises, never waits."""
    if not is_enabled():
        return False
    try:
        return _enqueue((FEEDBACK_TABLE, build_feedback_row(turn_id, rating, reasons, comment,
                                                            store_text=stores_text())))
    except Exception as exc:
        _log_failure("building a feedback row", exc)
        return False


def flush(timeout=5.0):
    """Waits (up to `timeout` s) for the queue to empty. For scripts and tests; the web app never calls it."""
    done = threading.Event()
    threading.Thread(target=lambda: (_queue.join(), done.set()), daemon=True).start()
    return done.wait(timeout)


def spend_between(start, end, anon_only=False):
    """Dollars of the turns written in [start, end) (aware datetimes): seeds the chat's daily cap after a restart with
    the Ottawa day's spend so far (app/chat.py). An Ottawa day spans two UTC dates, so both partitions are read and
    each row is kept by its `created_at`. 0.0 when disabled. Raises on an Azure error (the caller decides).
    `anon_only`: the signed-out visitors' turns only (their own daily budget, D58)."""
    if not is_enabled():
        return 0.0
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    total, day, last = 0.0, start.date(), (end - timedelta(microseconds=1)).date()
    while day <= last:
        rows = _get_clients()[TURNS_TABLE].query_entities("PartitionKey eq @day", parameters={"day": day.isoformat()},
                                                          select=["usd", "created_at", "anon"])
        for r in rows:
            try:
                created = datetime.fromisoformat(str(r.get("created_at")))
            except ValueError:
                continue
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            if start <= created < end and (r.get("anon") or not anon_only):
                total += float(r.get("usd") or 0.0)
        day += timedelta(days=1)
    return round(total, 6)


# The scripts (dashboard, purge) use plain table clients: they never create a table, and a table that does not exist
# yet (no turn written so far) reads as empty.
_readers = {}


def _reader(table_name):
    if table_name not in _readers:
        from azure.data.tables import TableServiceClient
        _readers[table_name] = TableServiceClient.from_connection_string(_conn_str()).get_table_client(table_name)
    return _readers[table_name]


def _rows(table_name, query, parameters, select=None):
    from azure.core.exceptions import ResourceNotFoundError
    try:
        if query is None:
            return list(_reader(table_name).list_entities(select=select))
        return list(_reader(table_name).query_entities(query, parameters=parameters, select=select))
    except ResourceNotFoundError:
        return []


def read_since(table_name, start_day, select=None):
    """Every row of one table from `start_day` (a 'YYYY-MM-DD' string) on. For the dashboard."""
    return _rows(table_name, "PartitionKey ge @start", {"start": start_day}, select)


def keys_before(table_name, cutoff_day):
    """(PartitionKey, RowKey) of every row before `cutoff_day`. For the purge."""
    return [(r["PartitionKey"], r["RowKey"]) for r in
            _rows(table_name, "PartitionKey lt @cutoff", {"cutoff": cutoff_day}, ["PartitionKey", "RowKey"])]


def all_keys(table_name):
    return [(r["PartitionKey"], r["RowKey"]) for r in _rows(table_name, None, None, ["PartitionKey", "RowKey"])]


def delete_keys(table_name, keys):
    """Deletes rows, 100 per transaction (one partition each). Returns how many."""
    table = _reader(table_name)
    by_day = {}
    for pk, rk in keys:
        by_day.setdefault(pk, []).append(rk)
    for day, row_keys in by_day.items():
        for i in range(0, len(row_keys), 100):
            table.submit_transaction([("delete", {"PartitionKey": day, "RowKey": rk}) for rk in row_keys[i:i + 100]])
    return sum(len(v) for v in by_day.values())
