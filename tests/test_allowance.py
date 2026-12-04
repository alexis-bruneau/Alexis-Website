"""Per-user chat allowance and the usage meter (app/allowance.py, D52; docs/ACCOUNTS_PLAN.md phase 2).

Ottawa days and weeks (including the DST changes), the userspend rows, the refusals and their exact messages, the meter
in /ask and /ask/status, the admin, and the global cap. In-memory tables and the fake model of test_chat: no network,
no Azure, no API spend."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from flask import Flask, session

import test_chat as web                      # first: it switches Azure and the API key off before redfin.config loads
from app import accounts, allowance, chat
from app.allowance import DAY_USED, GLOBAL_USED, WEEK_USED
from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import criteria, data

UTC = timezone.utc


def at(*args):
    return datetime(*args, tzinfo=UTC)


class Clock:
    def __init__(self, moment):
        self.now = moment

    def __call__(self):
        return self.now


def store():
    return accounts.Store(accounts.memory_tables())


def rows_of(s, user_id):
    return {r["RowKey"]: r["usd"] for r in s.partition(allowance.SPEND_TABLE, user_id)}


# ---------------- Ottawa days and weeks ----------------------------------------------------------------------------

def test_the_ottawa_day_starts_at_midnight_ottawa_not_utc():
    assert allowance.ottawa_day(at(2026, 12, 4, 4, 59)) == date(2026, 12, 3)      # 23:59 EST
    assert allowance.ottawa_day(at(2026, 12, 4, 5, 0)) == date(2026, 12, 4)       # 00:00 EST
    assert allowance.ottawa_day(at(2026, 7, 2, 3, 59)) == date(2026, 7, 1)        # 23:59 EDT
    assert allowance.ottawa_day(at(2026, 7, 2, 4, 0)) == date(2026, 7, 2)         # 00:00 EDT


def test_the_week_starts_monday_at_midnight_ottawa():
    assert allowance.week_start(date(2026, 12, 6)) == date(2026, 11, 30)           # Sunday -> that week's Monday
    assert allowance.week_start(date(2026, 12, 7)) == date(2026, 12, 7)            # Monday
    assert allowance.next_week_reset(at(2026, 12, 8, 4, 59)) == at(2026, 12, 14, 5, 0)   # Mon 7th, 23:59 EST


@pytest.mark.parametrize("day, hours, start", [
    (date(2026, 11, 1), 25, at(2026, 11, 1, 4, 0)),     # DST ends: 00:00 EDT (UTC-4) to 00:00 EST (UTC-5)
    (date(2026, 3, 8), 23, at(2026, 3, 8, 5, 0)),       # DST starts: 00:00 EST to 00:00 EDT
    (date(2026, 12, 3), 24, at(2026, 12, 3, 5, 0)),
])
def test_day_bounds_follow_daylight_saving_time(day, hours, start):
    begin, end = allowance.day_bounds(start + timedelta(hours=12))
    assert begin == start and end - begin == timedelta(hours=hours)
    assert allowance.ottawa_day(begin) == day and allowance.ottawa_day(end - timedelta(microseconds=1)) == day


def test_spend_on_the_night_of_the_dst_change_lands_on_the_right_day():
    """Sunday 2026-11-01 has 25 hours in Ottawa: 04:30 UTC on the 2nd is still 23:30 on the 1st (EST)."""
    clock, s = Clock(at(2026, 11, 2, 4, 30)), store()
    spend = allowance.Allowance(s, clock=clock)
    spend.add("u1", 0.05)
    assert rows_of(s, "u1") == {"2026-11-01": 0.05}
    assert spend.spent("u1") == (0.05, 0.05)
    clock.now = at(2026, 11, 2, 5, 0)                  # Monday 00:00 EST: a new day and a new week
    assert spend.spent("u1") == (0.0, 0.0)
    assert spend.meter({"id": "u1"})["week"]["resets_at"] == "2026-11-09T05:00:00Z"


def test_the_spring_change_week_reset_is_at_ottawa_midnight():
    meter = allowance.Allowance(store(), clock=Clock(at(2026, 3, 5, 12, 0))).meter({"id": "u1"})   # Thursday, EST
    assert meter["week"]["resets_at"] == "2026-03-09T04:00:00Z"        # Monday 00:00 EDT, after the change
    assert meter["day"]["resets_at"] == "2026-03-06T05:00:00Z"


# ---------------- the allowance ------------------------------------------------------------------------------------

def test_the_day_resets_at_ottawa_midnight_and_the_week_keeps_counting():
    clock = Clock(at(2026, 12, 3, 4, 0))               # Wednesday Dec 2, 23:00 EST
    spend = allowance.Allowance(store(), clock=clock)
    user = {"id": "u1"}
    spend.add("u1", 0.16)
    assert spend.refusal(user) == DAY_USED
    clock.now = at(2026, 12, 3, 5, 0)                  # Thursday 00:00 EST
    assert spend.refusal(user) is None and spend.spent("u1") == (0.0, 0.16)


def test_the_week_is_the_sum_of_its_days_and_its_message_comes_first():
    clock = Clock(at(2026, 11, 30, 17, 0))             # Monday
    spend = allowance.Allowance(store(), clock=clock)
    user = {"id": "u1"}
    for day in range(3):                               # Mon, Tue, Wed: 0.12 each, under the day limit every day
        clock.now = at(2026, 11, 30 + day, 17, 0) if day == 0 else at(2026, 12, day, 17, 0)
        assert spend.refusal(user) is None
        spend.add("u1", 0.12)
    assert spend.spent("u1") == (0.12, 0.36)
    assert spend.refusal(user) == WEEK_USED
    spend.add("u1", 0.05)                              # the day is used too: the week's message still wins
    assert spend.refusal(user) == WEEK_USED
    clock.now = at(2026, 12, 6, 23, 0)                 # Sunday 18:00: still this week
    assert spend.refusal(user) == WEEK_USED
    clock.now = at(2026, 12, 7, 5, 0)                  # Monday 00:00 EST
    assert spend.refusal(user) is None and spend.spent("u1") == (0.0, 0.0)


def test_the_messages_are_the_specs():
    assert DAY_USED == "You've used today's chat allowance. It resets at midnight (Ottawa time)."
    assert WEEK_USED == "You've used this week's chat allowance. It resets Monday at midnight (Ottawa time)."
    assert GLOBAL_USED == ("The chat has reached its usage limit for today. We're looking at adding more for tomorrow. "
                           "Please check back after midnight (Ottawa time).")
    assert not any(word in m.lower() for m in (DAY_USED, WEEK_USED, GLOBAL_USED) for word in ("$", "budget", "money"))


def test_a_restart_keeps_the_spend():
    s, clock = store(), Clock(at(2026, 12, 3, 17, 0))
    allowance.Allowance(s, clock=clock).add("u1", 0.10)
    allowance.Allowance(s, clock=clock).add("u1", 0.06)          # each a fresh process reading the rows
    assert rows_of(s, "u1") == {"2026-12-03": pytest.approx(0.16)}
    assert allowance.Allowance(s, clock=clock).refusal({"id": "u1"}) == DAY_USED


def test_a_failed_read_allows_the_turn_and_never_overwrites_the_row():
    s, clock = store(), Clock(at(2026, 12, 3, 17, 0))
    allowance.Allowance(s, clock=clock).add("u1", 0.10)
    broken = allowance.Allowance(SimpleNamespace(partition=lambda *a: (_ for _ in ()).throw(OSError("down")),
                                                 put=lambda *a: pytest.fail("must not write")), clock=clock)
    assert broken.refusal({"id": "u1"}) is None
    broken.add("u1", 0.5)
    assert rows_of(s, "u1") == {"2026-12-03": 0.10}


@pytest.mark.parametrize("usd, percent", [(0, 0), (0.0001, 1), (0.0345, 23), (0.1499, 99), (0.15, 100), (0.9, 100)])
def test_percent_is_capped_and_never_100_before_the_limit(usd, percent):
    assert allowance._percent(usd, 0.15) == percent


def test_the_meter():
    clock = Clock(at(2026, 12, 3, 17, 0))              # Thursday 12:00 EST
    spend = allowance.Allowance(store(), clock=clock)
    spend.add("u1", 0.0345)
    assert spend.meter({"id": "u1"}) == {"admin": False,
                                         "day": {"percent": 23, "resets_at": "2026-12-04T05:00:00Z"},
                                         "week": {"percent": 9, "resets_at": "2026-12-07T05:00:00Z"}}
    assert spend.meter({"id": "admin", "admin": True}) == {"admin": True}
    assert spend.meter(None) is None


# ---------------- through /ask --------------------------------------------------------------------------------------

def current():
    uid = session.get("uid")
    return uid and {"id": uid, "username": "boss" if uid == "admin" else uid, "admin": uid == "admin"}


def make(spend=None, **kw):
    counting = web.Counting(criteria.to_wire(criteria.normalise({"max_price": 650_000})))
    spend = spend or allowance.Allowance(store())
    service = chat.ChatService(current_user=current, client_factory=counting.client, allowance=spend, log=lambda _: None,
                               loader=data.CorpusLoader(counting.tables, load_neighbourhoods(web.FIXTURE),
                                                        log=lambda *_: None), **kw)
    app = Flask(__name__)
    app.secret_key = "test-only-secret-key-0123456789abcdef"
    app.register_blueprint(chat.make_blueprint(service))
    return app.test_client(), service, counting, spend


def sign_in(client, uid, host="example.test"):
    with client.session_transaction(base_url=f"https://{host}") as s:
        s["uid"] = uid


def ask(client, body, remote="10.0.0.1"):
    return client.post("/ask", json=body, base_url="https://example.test", headers=web.HEADERS,
                       environ_base={"REMOTE_ADDR": remote})


def test_one_turn_may_go_past_the_limit_then_the_next_is_refused():
    client, service, counting, spend = make(spend=allowance.Allowance(store(), day_usd=0.0001, week_usd=1.0))
    sign_in(client, "u1")
    first = ask(client, {"message": "homes under 650k"})
    assert first.status_code == 200
    cost = spend.spent("u1")[0]
    assert cost > 0.0001                               # this one turn went past the limit
    assert first.get_json()["meter"]["day"]["percent"] == 100
    refused = ask(client, {"message": "homes under 600k"})
    assert refused.status_code == 429 and refused.get_json()["error"] == DAY_USED
    assert refused.get_json()["meter"]["day"]["percent"] == 100 and 0 < int(refused.headers["Retry-After"]) <= 90000
    assert counting.messages.calls == 1 and counting.loads == 1 and spend.spent("u1")[0] == cost   # nothing ran
    assert ask(client, {"action": {"type": "restore"}}).status_code == 200    # a button without a model call still works


def test_the_week_refusal_through_ask():
    spend = allowance.Allowance(store(), day_usd=1.0, week_usd=0.0001)
    client, *_ = make(spend=spend)
    sign_in(client, "u1")
    ask(client, {"message": "homes under 650k"})
    refused = ask(client, {"message": "homes under 600k"})
    assert refused.status_code == 429 and refused.get_json()["error"] == WEEK_USED
    assert int(refused.headers["Retry-After"]) <= 7 * 86400 + 3600


def test_a_refused_message_uses_none_of_the_hourly_questions():
    client, service, *_ = make(spend=allowance.Allowance(store(), day_usd=0.0001), per_hour=2)
    sign_in(client, "u1")
    ask(client, {"message": "a"})
    for _ in range(3):
        assert ask(client, {"message": "b"}).get_json()["error"] == DAY_USED
    assert len(service.hour_limiter._hits.get("u1", [])) == 1


class Refusing:
    """The model stops with a refusal: billed, then ModelOutputError."""

    def create(self, **kwargs):
        return SimpleNamespace(content=[], stop_reason="refusal",
                               usage=SimpleNamespace(input_tokens=500, output_tokens=10, cache_read_input_tokens=0,
                                                     cache_creation_input_tokens=0))


def test_a_billed_then_failed_turn_is_counted():
    client, service, counting, spend = make()
    counting.messages = Refusing()
    sign_in(client, "u1")
    response = ask(client, {"message": "a"})
    assert response.status_code == 502
    assert spend.spent("u1")[0] > 0 and response.get_json()["meter"]["day"]["percent"] >= 1


def test_the_spend_is_written_to_userspend_on_the_ottawa_date():
    s = store()
    client, *_ = make(spend=allowance.Allowance(s))
    sign_in(client, "u1")
    ask(client, {"message": "a"})
    today = allowance.ottawa_day(allowance.utcnow()).isoformat()
    assert list(rows_of(s, "u1")) == [today] and rows_of(s, "u1")[today] > 0


def test_a_restarted_server_refuses_the_same_user():
    s = store()
    client, *_ = make(spend=allowance.Allowance(s, day_usd=0.0001))
    sign_in(client, "u1")
    assert ask(client, {"message": "a"}).status_code == 200
    client, _, counting, _ = make(spend=allowance.Allowance(s, day_usd=0.0001))   # a new process, same table
    sign_in(client, "u1")
    assert ask(client, {"message": "a"}).get_json()["error"] == DAY_USED and counting.messages.calls == 0


def test_the_admin_has_no_allowance_and_no_global_cap_but_its_spend_counts():
    s = store()
    client, service, counting, spend = make(spend=allowance.Allowance(s, day_usd=0.0001, week_usd=0.0001),
                                            daily_usd=0.0001)
    sign_in(client, "admin")
    for i in range(3):
        response = ask(client, {"message": f"homes under {600 + i}k"})
        assert response.status_code == 200 and response.get_json()["meter"] == {"admin": True}
    assert counting.messages.calls == 3
    assert rows_of(s, "admin") and service.ledger.total() > 0.0001          # recorded, and counted in the global total
    sign_in(client, "u1")                                                   # a user now meets the global cap
    blocked = ask(client, {"message": "homes under 650k"})
    assert blocked.status_code == 429 and blocked.get_json()["error"] == GLOBAL_USED
    assert blocked.get_json()["meter"]["admin"] is False


def test_the_global_cap_message():
    client, service, counting, _ = make(daily_usd=0.0001)
    sign_in(client, "u1")
    ask(client, {"message": "a"})
    sign_in(client, "u2")                              # another user, own allowance untouched
    blocked = ask(client, {"message": "b"})
    assert blocked.status_code == 429 and blocked.get_json()["error"] == GLOBAL_USED
    assert counting.messages.calls == 1
    assert 0 < int(blocked.headers["Retry-After"]) <= 25 * 3600


def test_the_daily_cap_defaults_to_two_dollars(monkeypatch):
    monkeypatch.delenv("CHAT_DAILY_USD", raising=False)
    assert chat.ChatService.from_env().daily_usd == 2.0


def test_a_button_that_needs_a_model_call_is_refused_when_the_allowance_is_used():
    client, service, counting, spend = make(spend=allowance.Allowance(store(), day_usd=0.0001))
    sign_in(client, "u1")
    ask(client, {"message": "a"})
    model = service.turn_model([], {"id": "u1", "admin": False})
    with pytest.raises(chat.AllowanceUsed, match="today's chat allowance"):
        model.call(model="claude-haiku-5-5", purpose="criteria", system="s", user="u", schema={})
    admin = service.turn_model([], {"id": "admin", "admin": True})
    assert admin.budget_usd == float("inf") and admin.gate is None


def test_the_turn_limits_count_per_account_not_per_ip():
    client, service, *_ = make(per_hour=1)
    sign_in(client, "u1")
    assert ask(client, {"message": "a"}, remote="10.0.0.1").status_code == 200
    assert ask(client, {"message": "b"}, remote="10.9.9.9").status_code == 429     # same account, another address
    sign_in(client, "u2")
    assert ask(client, {"message": "c"}, remote="10.0.0.1").status_code == 200     # another account, same address


def test_status_carries_the_meter_and_ask_updates_it():
    client, *_ = make()
    status = client.get("/ask/status", base_url="https://example.test").get_json()
    assert status["authed"] is False and status["meter"] is None
    sign_in(client, "u1")
    before = client.get("/ask/status", base_url="https://example.test").get_json()["meter"]
    assert before["day"]["percent"] == 0 and before["week"]["percent"] == 0
    after = ask(client, {"message": "a"}).get_json()["meter"]
    assert after["day"]["percent"] >= 1 and after["week"]["percent"] >= 1
    assert client.get("/ask/status", base_url="https://example.test").get_json()["meter"] == after


def test_a_streamed_turn_carries_the_meter_on_its_final_line():
    import json
    client, *_ = make()
    sign_in(client, "u1")
    response = ask(client, {"message": "a", "stream": True})
    final = [json.loads(line) for line in response.get_data(as_text=True).splitlines() if line][-1]
    assert final["type"] == "final" and final["meter"]["day"]["percent"] >= 1
