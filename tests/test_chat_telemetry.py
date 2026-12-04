"""Chat telemetry (D44): turn rows, content scrubbing, the spend seed, feedback, the dashboard numbers and the purge
selection. In-memory tables and a fake model: no network, no Azure, no API spend."""
import importlib.util
import json
import os
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest
from azure.core.exceptions import ResourceExistsError

from app import allowance, chat, chat_telemetry as telemetry
from app.allowance import GLOBAL_USED
from redfin.search import criteria, engine
from test_chat import HEADERS, PASSWORD, ask, login, logout, make  # the chat test helpers (tiny corpus, fake model)

spec = importlib.util.spec_from_file_location(
    "chat_dashboard", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts", "chat_dashboard.py"))
dashboard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dashboard)


class Table:
    """Just enough of azure.data.tables.TableClient for chat_telemetry, in memory."""

    def __init__(self):
        self.rows = {}

    def create_entity(self, entity):
        key = (entity["PartitionKey"], entity["RowKey"])
        if key in self.rows:
            raise ResourceExistsError("exists")
        self.rows[key] = dict(entity)

    def upsert_entity(self, entity, mode=None):
        self.rows[(entity["PartitionKey"], entity["RowKey"])] = dict(entity)

    def query_entities(self, query_filter, parameters=None, select=None):
        assert query_filter == "PartitionKey eq @day"
        return iter([dict(r) for (pk, _), r in sorted(self.rows.items()) if pk == parameters["day"]])


@pytest.fixture
def tables(monkeypatch):
    """Telemetry switched on, wired to in-memory tables, and written at once (no thread) so tests can read the rows."""
    t = {name: Table() for name in telemetry.TABLES}
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", "UseDevelopmentStorage=true;FAKE-SECRET-KEY")
    monkeypatch.delenv("CHAT_TELEMETRY", raising=False)
    monkeypatch.delenv("CHAT_STORE_TEXT", raising=False)
    monkeypatch.setattr(telemetry, "_get_clients", lambda: t)
    monkeypatch.setattr(telemetry, "_enqueue", lambda job: (telemetry._process(job), True)[1])
    return t


def rows(table):
    return list(table.rows.values())


# ---------------- turn rows --------------------------------------------------------------------------------------

def test_a_successful_turn_writes_metadata_and_text(tables):
    client, service, counting, logs = make()
    login(client)
    response = ask(client, {"message": "homes under 650k", "session_id": "tab_ABC-123xyz"})
    body = response.get_json()
    assert response.status_code == 200 and telemetry.turn_day(body["turn_id"])
    [turn] = rows(tables["chatturns"])
    assert turn["RowKey"] == body["turn_id"] and turn["PartitionKey"] == telemetry.turn_day(body["turn_id"])
    assert turn["kind"] == "message" and turn["route"] == "filters_only" and turn["session_id"] == "tab_ABC-123xyz"
    assert turn["calls"] == 1 and turn["input_tokens"] == 1000 and turn["output_tokens"] == 200 and turn["usd"] > 0
    assert json.loads(turn["models"]) == ["claude-haiku-5-5"]
    assert json.loads(turn["prompt_version"]) == {"criteria": criteria.PROMPT_VERSION}
    assert {"criteria", "filters"} <= set(json.loads(turn["timings"]))
    assert turn["matched"] == 3 and turn["searched"] == 4 and len(json.loads(turn["mls"])) <= 5
    assert turn["error_type"] == "" and turn["http_status"] == 200
    [content] = rows(tables["chatcontent"])
    assert content["RowKey"] == turn["RowKey"] and content["message"] == "homes under 650k"
    assert json.loads(content["state"])["max_price"] == 650_000 and content["headline"]
    assert json.loads(logs[0])["turn_id"] == body["turn_id"]                       # the stdout line has it too


def test_an_action_turn_stores_the_action_json(tables):
    client, *_ = make(with_key=False)
    login(client)
    ask(client, {"action": {"type": "set", "values": {"max_price": 600_000}}})
    [turn], [content] = rows(tables["chatturns"]), rows(tables["chatcontent"])
    assert turn["kind"] == "action" and turn["route"] == "filters_only" and turn["calls"] == 0
    assert json.loads(content["action"]) == {"type": "set", "values": {"max_price": 600_000}} and content["message"] == ""


def test_a_bad_session_id_is_stored_empty(tables):
    client, *_ = make()
    login(client)
    ask(client, {"message": "under 650k", "session_id": "<script>alert(1)</script>"})
    ask(client, {"message": "under 650k", "session_id": "short"})
    assert [t["session_id"] for t in rows(tables["chatturns"])] == ["", ""]


def test_budget_error_is_logged_with_its_turn_id(tables):
    client, service, counting, _ = make(daily_usd=0.0002)
    login(client)
    ask(client, {"message": "a"})
    blocked = ask(client, {"message": "b"})
    assert blocked.status_code == 429 and blocked.get_json()["turn_id"]
    turn = tables["chatturns"].rows[(telemetry.turn_day(blocked.get_json()["turn_id"]), blocked.get_json()["turn_id"])]
    assert turn["error_type"] == "BudgetExceeded" and turn["http_status"] == 429 and turn["calls"] == 0


class Refusing:
    """The model stops with a refusal: billed, then ModelOutputError."""

    def create(self, **kwargs):
        return SimpleNamespace(content=[], stop_reason="refusal",
                               usage=SimpleNamespace(input_tokens=500, output_tokens=10, cache_read_input_tokens=0,
                                                     cache_creation_input_tokens=0))


def test_model_output_error_is_logged_with_the_billed_call(tables):
    client, service, counting, _ = make()
    counting.messages = Refusing()
    login(client)
    response = ask(client, {"message": "a"})
    assert response.status_code == 502 and response.get_json()["turn_id"]
    [turn] = rows(tables["chatturns"])
    assert turn["error_type"] == "ModelOutputError" and turn["http_status"] == 502
    assert turn["calls"] == 1 and turn["input_tokens"] == 500 and turn["usd"] > 0     # the refused call still cost
    [content] = rows(tables["chatcontent"])
    assert content["message"] == "a" and content["state"] == ""


def test_an_unexpected_exception_is_logged_as_its_class(tables, monkeypatch):
    client, *_ = make()
    login(client)
    monkeypatch.setattr(engine, "run_turn", lambda *a, **k: {}["boom"])
    response = ask(client, {"message": "a"})
    assert response.status_code == 500 and response.get_json()["turn_id"]
    [turn] = rows(tables["chatturns"])
    assert turn["error_type"] == "KeyError" and turn["http_status"] == 500


def test_refusals_write_nothing(tables):
    client, service, *_ = make(per_hour=1)
    assert ask(client, {"message": "a"}).status_code == 401                        # no cookie
    login(client)
    assert ask(client, {"message": "   "}).status_code == 400                      # empty
    assert ask(client, {"message": "x" * 201}).status_code == 400                  # too long
    assert ask(client, {"action": {"type": "nonsense"}}).status_code == 400        # bad action (ValueError)
    assert "turn_id" not in ask(client, {"action": {"type": "nonsense"}}).get_json()
    assert ask(client, {"message": "a"}).status_code == 200
    assert ask(client, {"message": "b"}).status_code == 429                        # hourly limit
    assert len(rows(tables["chatturns"])) == 1


def test_telemetry_switches(tables, monkeypatch):
    client, *_ = make()
    login(client)
    monkeypatch.setenv("CHAT_STORE_TEXT", "0")
    ask(client, {"message": "under 650k"})
    assert len(rows(tables["chatturns"])) == 1 and rows(tables["chatcontent"]) == []
    monkeypatch.setenv("CHAT_TELEMETRY", "0")
    ask(client, {"message": "under 650k"})
    assert len(rows(tables["chatturns"])) == 1


def test_no_connection_string_means_no_op(monkeypatch):
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    monkeypatch.setattr(telemetry, "_get_clients", lambda: pytest.fail("must not connect"))
    client, *_ = make()
    login(client)
    body = ask(client, {"message": "under 650k"}).get_json()
    assert body["turn_id"] and telemetry.write_turn(body["turn_id"]) is False and telemetry.spend_between(*allowance.day_bounds(allowance.utcnow())) == 0.0


def test_no_ip_user_agent_cookie_or_password_is_stored(tables):
    client, *_ = make()
    cookie = login(client)
    client.post("/ask", json={"message": f"my password is {PASSWORD}"}, base_url="https://example.test",
                headers={**HEADERS, "User-Agent": "Mozilla/5.0 UniqueAgent/9.9"},
                environ_base={"REMOTE_ADDR": "203.0.113.77"})
    stored = json.dumps([rows(t) for t in tables.values()])
    for secret in (cookie, "UniqueAgent", "203.0.113.77"):
        assert secret not in stored
    fields = set(rows(tables["chatturns"])[0]) | set(rows(tables["chatcontent"])[0])
    assert not fields & {"ip", "user_agent", "cookie", "password", "remote_addr"}


# ---------------- scrubbing ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("text, expected", [
    ("mail me at jane.doe+homes@example.co.uk please", "mail me at [email] please"),
    ("call 613-555-0199 or (613) 555 0199", "call [phone] or [phone]"),
    ("+1 613.555.0199", "[phone]"),
    ("6135550199", "[phone]"),
    ("3 bed under 650000 near 45.4215296, -75.6971931 MLS X1234567", "3 bed under 650000 near 45.4215296, -75.6971931 MLS X1234567"),
    ("", ""),
])
def test_scrub(text, expected):
    assert telemetry.scrub(text) == expected


def test_content_fields_are_scrubbed_and_cut():
    out = {"route": "filters_only", "headline": "x" * 10_000, "state": {"soft": [{"text": "email bob@example.com"}]}}
    turn, content = telemetry.build_turn_rows(telemetry.new_turn_id(), out=out, message="call 613-555-0199 now")
    assert content["message"] == "call [phone] now" and "[email]" in content["state"]
    assert len(content["headline"]) == telemetry.MAX_TEXT_CHARS
    assert all(len(v) < 32_000 for v in content.values() if isinstance(v, str))


# ---------------- the daily cap survives a restart -----------------------------------------------------------------

def test_spend_seed_from_todays_rows_reaches_the_cap(tables):
    now = allowance.utcnow()
    today = now.date().isoformat()
    for i, usd in enumerate((0.4, 0.35, 0.3)):
        tables["chatturns"].create_entity({"PartitionKey": today, "RowKey": f"r{i}", "usd": usd,
                                           "created_at": now.isoformat()})
    tables["chatturns"].create_entity({"PartitionKey": "2000-01-01", "RowKey": "old", "usd": 50.0,
                                       "created_at": "2000-01-01T12:00:00+00:00"})   # another day
    assert telemetry.spend_between(*allowance.day_bounds(now)) == pytest.approx(1.05)
    client, service, counting, _ = make(daily_usd=1.0)        # a fresh process: its own ledger is empty
    login(client)
    blocked = ask(client, {"message": "a"})
    assert blocked.status_code == 429 and blocked.get_json()["error"] == GLOBAL_USED
    assert counting.messages.calls == 0 and service.ledger.total() == pytest.approx(1.05)
    ask(client, {"message": "b"})
    assert service.ledger.total() == pytest.approx(1.05)      # seeded once, not on every turn


def test_the_seed_reads_the_ottawa_day_across_two_utc_dates(tables):
    """Ottawa 2026-12-03 runs from 05:00 UTC on the 3rd to 05:00 UTC on the 4th (EST, UTC-5)."""
    def turn(pk, rk, at, usd):
        tables["chatturns"].create_entity({"PartitionKey": pk, "RowKey": rk, "usd": usd, "created_at": at})
    turn("2026-12-03", "a", "2026-12-03T04:59:59+00:00", 5.0)     # Dec 2, 23:59 in Ottawa: not counted
    turn("2026-12-03", "b", "2026-12-03T05:00:00+00:00", 0.25)    # Dec 3, 00:00 in Ottawa
    turn("2026-12-03", "c", "2026-12-03T23:30:00+00:00", 0.5)
    turn("2026-12-04", "d", "2026-12-04T04:59:00+00:00", 0.125)   # Dec 3, 23:59 in Ottawa, a UTC date later
    turn("2026-12-04", "e", "2026-12-04T05:00:00+00:00", 9.0)     # Dec 4 in Ottawa: not counted
    noon = datetime(2026, 12, 3, 17, 0, tzinfo=timezone.utc)
    assert telemetry.spend_between(*allowance.day_bounds(noon)) == pytest.approx(0.875)


def test_a_failed_seed_does_not_block_the_chat(tables, monkeypatch):
    monkeypatch.setattr(telemetry, "spend_between", lambda *a: (_ for _ in ()).throw(OSError("azure down")))
    client, *_ = make()
    login(client)
    assert ask(client, {"message": "under 650k"}).status_code == 200


# ---------------- feedback -----------------------------------------------------------------------------------------

def rate(client, body, **kw):
    return client.post("/ask/feedback", json=body, base_url="https://example.test", headers=HEADERS, **kw)


def answered(client):
    login(client)
    return ask(client, {"message": "under 650k"}).get_json()["turn_id"]


def test_feedback_needs_the_cookie_and_json(tables):
    client, *_ = make()
    turn_id = answered(client)
    logout(client)
    assert rate(client, {"turn_id": turn_id, "rating": "up"}).status_code == 401
    login(client)
    assert client.post("/ask/feedback", data="rating=up", base_url="https://example.test", headers=HEADERS).status_code == 415
    assert rows(tables["chatfeedback"]) == []


@pytest.mark.parametrize("body", [
    {"rating": "up"}, {"turn_id": "nope", "rating": "up"}, {"turn_id": "TURN", "rating": "meh"},
    {"turn_id": "TURN", "rating": "down", "reasons": ["bad_vibes"]}, {"turn_id": "TURN", "rating": "down", "reasons": "other"},
    {"turn_id": "TURN", "rating": "down", "comment": "x" * 301}, {"turn_id": "TURN", "rating": "down", "comment": 5},
    {"turn_id": 12, "rating": "up"},
])
def test_feedback_validation(tables, body):
    client, *_ = make()
    turn_id = answered(client)
    body = {k: (turn_id if v == "TURN" else v) for k, v in body.items()}
    assert rate(client, body).status_code == 400 and rows(tables["chatfeedback"]) == []


def test_feedback_for_unknown_turns_is_refused(tables):
    client, service, *_ = make()
    answered(client)
    made_up = telemetry.new_turn_id()                       # well formed, but this server never issued it
    assert rate(client, {"turn_id": made_up, "rating": "down"}).status_code == 404
    other_client, *_ = make()                               # another process: its turn ids are not ours
    other_id = answered(other_client)
    assert rate(client, {"turn_id": other_id, "rating": "up"}).status_code == 404
    assert rows(tables["chatfeedback"]) == []


def test_feedback_is_written_and_a_new_rating_replaces_the_old(tables):
    client, *_ = make()
    turn_id = answered(client)
    assert rate(client, {"turn_id": turn_id, "rating": "up", "reasons": ["other"]}).status_code == 204
    [row] = rows(tables["chatfeedback"])
    assert row["RowKey"] == turn_id and row["PartitionKey"] == telemetry.turn_day(turn_id)
    assert row["rating"] == "up" and row["reasons"] == ""   # reasons belong to a 👎
    response = rate(client, {"turn_id": turn_id, "rating": "down", "reasons": ["too_slow", "wrong_homes", "too_slow"],
                             "comment": " Wrong area, mail me at a@b.ca "})
    assert response.status_code == 204 and response.get_data() == b""
    [row] = rows(tables["chatfeedback"])
    assert row["rating"] == "down" and row["reasons"] == "wrong_homes,too_slow"
    assert row["comment"] == "Wrong area, mail me at [email]" and row["created_at"]


def test_feedback_comment_is_dropped_when_text_is_off(tables, monkeypatch):
    client, *_ = make()
    turn_id = answered(client)
    monkeypatch.setenv("CHAT_STORE_TEXT", "0")
    rate(client, {"turn_id": turn_id, "rating": "down", "comment": "too many condos"})
    assert rows(tables["chatfeedback"])[0]["comment"] == ""


def test_feedback_is_rate_limited(tables):
    client, *_ = make()
    turn_id = answered(client)
    for _ in range(chat.FEEDBACK_PER_MINUTE):
        assert rate(client, {"turn_id": turn_id, "rating": "up"}).status_code == 204
    blocked = rate(client, {"turn_id": turn_id, "rating": "up"})
    assert blocked.status_code == 429 and int(blocked.headers["Retry-After"]) > 0


def test_issued_turns_are_forgotten_after_a_day_and_bounded():
    now = {"t": 0.0}
    issued = chat.IssuedTurns(keep_seconds=100, size=3, clock=lambda: now["t"])
    for i in range(5):
        issued.add(f"t{i}")
    assert "t0" not in issued and "t1" not in issued and "t4" in issued      # the oldest go first
    now["t"] = 101
    assert "t4" not in issued


# ---------------- dashboard numbers ---------------------------------------------------------------------------------

TODAY = date(2026, 12, 1)


def turn(day, rk, route="filters_only", usd=0.001, seconds=1.0, session="s1", error="", versions=None, timings=None):
    return {"PartitionKey": day, "RowKey": rk, "route": route, "usd": usd, "seconds": seconds, "session_id": session,
            "error_type": error, "http_status": 500 if error else 200, "kind": "message",
            "prompt_version": json.dumps(versions or {"criteria": "v1"}), "timings": json.dumps(timings or {}),
            "mls": json.dumps(["A1"])}


def test_percentile():
    assert dashboard.percentile([], 50) is None
    assert dashboard.percentile([3, 1, 2], 50) == 2
    assert dashboard.percentile([0, 10], 95) == pytest.approx(9.5)


def test_summarize_on_hand_made_rows():
    turns = [turn("2026-12-01", "a", usd=0.002, seconds=2.0, timings={"criteria": 1.0, "filters": 0.01}),
             turn("2026-12-01", "b", route="rerank", usd=0.004, seconds=4.0, session="s2", versions={"criteria": "v2", "rerank": "r1"}),
             turn("2026-11-30", "c", route="", usd=0.0, seconds=0.5, error="KeyError"),
             turn("2026-10-01", "old")]                                                     # outside the window
    feedback = [{"PartitionKey": "2026-12-01", "RowKey": "a", "rating": "up", "reasons": ""},
                {"PartitionKey": "2026-12-01", "RowKey": "b", "rating": "down", "reasons": "wrong_homes,too_slow",
                 "comment": "slow"}]
    contents = [{"PartitionKey": "2026-12-01", "RowKey": "b", "message": "big yard", "headline": "The best match…",
                 "state": "{}"}]
    s = dashboard.summarize(turns, feedback, contents, days=7, today=TODAY)
    top = s["top"]
    assert top["turns"] == 3 and top["conversations"] == 2 and top["usd_total"] == pytest.approx(0.006)
    assert top["usd_mean"] == pytest.approx(0.002) and top["latency_p50"] == 2.0
    assert top["error_rate"] == pytest.approx(1 / 3) and top["feedback_rate"] == pytest.approx(2 / 3)
    assert top["up_share"] == 0.5
    assert [d["day"] for d in s["per_day"]][-2:] == ["2026-11-30", "2026-12-01"] and len(s["per_day"]) == 7
    assert s["per_day"][-1]["turns"] == 2 and s["per_day"][-2]["errors"] == 1
    routes = {g["route"]: g for g in s["per_route"]}
    assert routes["rerank"]["down_rate"] == 1.0 and routes["filters_only"]["down_rate"] == 0.0
    assert routes["(error)"]["errors"] == 1
    prompts = {(g["purpose"], g["version"]): g for g in s["per_prompt"]}
    assert prompts[("criteria", "v1")]["turns"] == 2 and prompts[("criteria", "v2")]["down_rate"] == 1.0
    assert [g["step"] for g in s["per_step"]] == ["criteria", "filters"]
    assert dict(s["reasons"]) == {"wrong_homes": 1, "missed_filter": 0, "wrong_fact": 0, "too_slow": 1, "other": 0}
    assert [f["turn_id"] for f in s["flagged"]] == ["c", "b"]                                # newest first
    assert s["flagged"][1]["message"] == "big yard" and s["flagged"][0]["has_text"] is False


def test_sample_rows_render_a_dashboard():
    turns, feedback, contents = dashboard.sample_rows(days=14, today=TODAY)
    s = dashboard.summarize(turns, feedback, contents, days=14, today=TODAY)
    assert s["top"]["turns"] == len(turns) and len({g["version"] for g in s["per_prompt"] if g["purpose"] == "criteria"}) == 2
    page = dashboard.render_html(s, "sample")
    assert page.startswith("<!doctype html>") and "<svg" in page and "Per prompt version" in page
    assert "613-555-0199" not in page                                                    # sample text is scrubbed too
    assert "<script src" not in page and "<link" not in page                             # self-contained


# ---------------- purge selection -----------------------------------------------------------------------------------

def test_purge_plan_by_age_and_feedback():
    today = date(2026, 12, 1)
    content = [("2026-11-01", "day30"), ("2026-10-31", "day31"), ("2026-10-31", "day31fb"), ("2026-06-03", "day181fb"),
               ("2026-06-05", "day179fb")]
    feedback = [("2026-10-31", "day31fb"), ("2026-06-03", "day181fb"), ("2026-06-05", "day179fb"),
                ("2025-11-30", "year_old_fb")]
    turns = [("2025-12-01", "day365"), ("2025-11-30", "day366")]
    plan = telemetry.purge_plan(turns, content, feedback, today)
    assert sorted(rk for _, rk in plan["chatcontent"]) == ["day181fb", "day31"]
    assert plan["chatturns"] == [("2025-11-30", "day366")]
    assert plan["chatfeedback"] == [("2025-11-30", "year_old_fb")]


def test_turn_row_records_the_two_step_answer():
    """D47: whether the page asked for the stream, and when its progress line was ready (0 = no progress line)."""
    plain, _ = telemetry.build_turn_rows(telemetry.new_turn_id())
    assert plain["streamed"] is False and plain["progress_seconds"] == 0.0
    ranked, _ = telemetry.build_turn_rows(telemetry.new_turn_id(), streamed=True, progress_seconds=1.98765)
    assert ranked["streamed"] is True and ranked["progress_seconds"] == 1.988
