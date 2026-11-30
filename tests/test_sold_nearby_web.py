""""Sold nearby" in the web app (D38): the flag (off by default, and off means no route, no script, no new field), the
/ask/sold route behind the chat's cookie, and the chat turn that returns a block. Fake model, tiny corpus, no network."""
import os

os.environ["AZURE_STORAGE_CONNECTION_STRING"] = ""
os.environ["ANTHROPIC_API_KEY"] = ""
os.environ["CHAT_PASSWORD"] = ""
from pathlib import Path

import pandas as pd
import pytest
from flask import Flask

from app import chat, sold_nearby
from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import criteria, data
from test_chat import FIXTURE, PASSWORD, Counting, ask, login, tiny_tables

ROOT = Path(__file__).resolve().parents[1]


def tables():
    """The chat tests' four homes (townhomes) plus townhome sales next to A1 (at 0.5, 0.5)."""
    out = tiny_tables()
    out["sold"] = pd.DataFrame([{
        "url": f"https://example.test/home/{i}", "MLS": f"S{i}", "Sold Price": price, "Sold Date": day,
        "Number Beds": 3, "Number Baths": 2, "Property Type": "Townhouse", "Days On Market": 12,
        "sold_vs_last_list": 5000, "latitude": 0.5, "longitude": 0.5 + i * 0.001, "Address": f"{i} Test St"}
        for i, (price, day) in enumerate([(505_000, "2026-11-20"), (515_000, "2026-10-02"), (525_000, "2026-09-09")], 1)])
    return out


def make(on=True, password=PASSWORD):
    counting = Counting({**criteria.to_wire(criteria.normalise({})), "similar_sales": True})
    counting.tables = lambda: (setattr(counting, "loads", counting.loads + 1), tables())[1]
    service = chat.ChatService(password=password, loader=data.CorpusLoader(counting.tables, load_neighbourhoods(FIXTURE),
                                                                          log=lambda *_: None),
                               client_factory=counting.client, log=lambda *_: None, sold_nearby=on)
    app = Flask(__name__)
    app.register_blueprint(chat.make_blueprint(service))
    return app.test_client(), service, counting


def sold(client, body):
    return client.post("/ask/sold", json=body, base_url="https://example.test")


PICKED = {"sold_focus": {"picked": "A1", "answer": {"kind": "none", "mls": []}}, "state": {}, "lang": "en"}


# ---------------- the flag --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("value,expected", [(None, False), ("", False), ("0", False), ("false", False), ("no", False),
                                            ("1", True), ("true", True), (" ON ", True)])
def test_the_flag_is_off_unless_switched_on(monkeypatch, value, expected):
    monkeypatch.delenv("SOLD_NEARBY_ENABLED", raising=False)
    if value is not None:
        monkeypatch.setenv("SOLD_NEARBY_ENABLED", value)
    assert sold_nearby.enabled_from_env() is expected
    assert chat.ChatService.from_env().sold_nearby is expected
    assert chat.ChatService().sold_nearby is False


def test_off_there_is_no_route_and_no_new_field():
    client, service, counting = make(on=False)
    login(client)
    assert sold(client, PICKED).status_code == 404
    out = ask(client, {"action": {"type": "set", "values": {"max_price": 600_000}}, "state": {}})
    assert out.status_code == 200 and "sold_nearby" not in out.get_json()
    assert ask(client, {"action": {"type": "similar", "mls": "A1"}}).status_code == 400
    assert chat._clean_context({"sold_focus": {"picked": "A1"}, "asked_which": True}) == {
        "selected_mls": None, "shown_mls": []}


# ---------------- /ask/sold ---------------------------------------------------------------------------------------------

def test_the_cookie_comes_first():
    client, service, counting = make()
    assert sold(client, PICKED).status_code == 401
    assert counting.loads == 0
    assert make(password=None)[0].post("/ask/sold", json=PICKED).status_code == 503


def test_a_picked_home_gets_the_offer_and_its_rows_without_a_model_call():
    client, service, counting = make()
    login(client)
    out = sold(client, PICKED)
    assert out.status_code == 200
    body = out.get_json()
    assert body["focus"] == {"kind": "one_home", "mls": ["A1"]}
    assert body["offer"]["title"] == "Sold near A1 Test St · 3 sales"
    assert body["offer"]["line"] == "within 500 m · from $505K to $525K"
    assert len(body["block"]["rows"]) == 3 and body["block"]["link"].startswith("/ottawa_map#sn=1")
    assert counting.clients == 0 and counting.messages.calls == 0 and service.ledger.total() == 0


def test_nothing_to_offer_loads_nothing():
    client, service, counting = make()
    login(client)
    out = sold(client, {"sold_focus": {"picked": None, "answer": {"kind": "none"}}}).get_json()
    assert out["offer"] is None and counting.loads == 0
    assert sold(client, ["not", "an", "object"]).status_code == 200


def test_json_only():
    client, *_ = make()
    login(client)
    assert client.post("/ask/sold", data="x=1", base_url="https://example.test").status_code == 415


def test_a_search_offers_the_same_filters():
    client, *_ = make()
    login(client)
    out = sold(client, {"sold_focus": {"answer": {"kind": "results", "mls": ["A1", "A2"]}},
                        "state": {"beds_min": 3}}).get_json()
    assert out["offer"]["title"] == "Sold with these filters · 3 sales"


# ---------------- the chat ------------------------------------------------------------------------------------------------

def test_a_search_answer_says_what_it_was_about():
    client, *_ = make()
    login(client)
    out = ask(client, {"action": {"type": "set", "values": {"max_price": 600_000}}, "state": {}}).get_json()
    assert out["sold_nearby"] == {"focus": {"kind": "results", "mls": ["A1", "A2"]}, "block": None,
                                  "asked_which": False}


def test_asking_in_words_returns_the_block_and_the_sentence():
    client, service, counting = make()
    login(client)
    out = ask(client, {"message": "what did similar homes sell for?",
                       "context": {"sold_focus": {"picked": "A1"}}}).get_json()
    assert out["route"] == "similar_sales" and out["headline"].startswith("3 similar townhomes sold nearby")
    assert out["sold_nearby"]["block"]["mls"] == "A1" and out["select_mls"] == "A1" and out["matched_mls"] is None
    assert counting.messages.calls == 1


# ---------------- the pages ------------------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def main_app():
    mp = pytest.MonkeyPatch()
    mp.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    try:
        from app import main
    finally:
        mp.undo()
    return main


@pytest.mark.parametrize("path", ["/ottawa_active", "/ottawa_map"])
def test_off_the_pages_are_the_templates_alone(main_app, monkeypatch, path):
    monkeypatch.setattr(main_app.chat_service, "sold_nearby", False)
    page = main_app.app.test_client().get(path).get_data(as_text=True)
    template = (ROOT / "templates" / f"{path[1:]}.html").read_text(encoding="utf-8")
    assert page.rstrip() == template.rstrip() and "sold_" + "nearby" not in page and "sold_link" not in page


def test_on_the_pages_load_the_add_on_after_the_chat(main_app, monkeypatch):
    monkeypatch.setattr(main_app.chat_service, "sold_nearby", True)
    monkeypatch.setattr(main_app.chat_service, "password", PASSWORD.encode())
    client = main_app.app.test_client()
    active = client.get("/ottawa_active").get_data(as_text=True)
    assert active.index("/static/js/chat.js") < active.index("/static/js/sold_nearby.js")
    assert "/static/css/sold_nearby.css" in active and "sold_link.js" not in active
    sold_page = client.get("/ottawa_map").get_data(as_text=True)
    assert sold_page.index("/static/js/map.js") < sold_page.index("/static/js/sold_link.js")
    assert "sold_nearby.js" not in sold_page


def test_on_with_the_chat_off_adds_nothing(main_app, monkeypatch):
    monkeypatch.setattr(main_app.chat_service, "sold_nearby", True)
    monkeypatch.setattr(main_app.chat_service, "password", None)
    page = main_app.app.test_client().get("/ottawa_active").get_data(as_text=True)
    assert "sold_nearby" not in page
