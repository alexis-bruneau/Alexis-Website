"""User accounts (app/accounts.py, D51): sign-up with an emailed code, login, reset, settings, admin, the session, and the
chat gate. The tables are in memory, the email and Turnstile calls are fakes: no network, no Azure, no email sent."""
import json
import os
import re
from pathlib import Path

os.environ["AZURE_STORAGE_CONNECTION_STRING"] = ""
os.environ["ANTHROPIC_API_KEY"] = ""

import pytest
from flask import Flask
from werkzeug.security import generate_password_hash

from app import accounts, chat, make_password_hash
from redfin.analytics.neighbourhoods import load_neighbourhoods
from redfin.search import data
from test_chat import FIXTURE, Counting

SECRET = "test-only-secret-key-0123456789abcdef-not-real"
H = {"X-Requested-With": "fetch"}
TEMPLATES = str(Path(__file__).resolve().parents[1] / "templates")
PW = "a good long password"


@pytest.fixture(autouse=True)
def fast_hash(monkeypatch):
    """scrypt takes ~50 ms a hash; the flows here only need some hash. test_passwords_are_scrypt checks the real one."""
    monkeypatch.setattr(accounts, "hash_password", lambda pw: generate_password_hash(pw, method="pbkdf2:sha256:1"))


class Clock:
    def __init__(self):
        self.t = 1_800_000_000.0

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class FakeMailer:
    local_only = False

    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def send(self, to, subject, text):
        if self.fail:
            raise ConnectionError("smtp down")
        self.sent.append((to, subject, text))

    def last_code(self, to=None):
        for addr, _, text in reversed(self.sent):
            if to is None or addr == to:
                return re.search(r"\b(\d{6})\b", text).group(1)
        return None


class FakeTurnstilePost:
    def __init__(self, success=True, fail=False):
        self.calls, self.success, self.fail = [], success, fail

    def __call__(self, url, fields):
        self.calls.append((url, fields))
        if self.fail:
            raise TimeoutError("cloudflare down")
        return {"success": self.success}


class World:
    """An app with the accounts and the chat blueprints, in-memory tables, a fake mailer and a fake clock."""

    def __init__(self, mailer="fake", turnstile=None, admin_hash="", secret=SECRET):
        self.tables = {}
        self.clock = Clock()
        self.mailer = FakeMailer() if mailer == "fake" else mailer
        self.service = accounts.AccountService(
            accounts.Store(lambda name: self.tables.setdefault(name, accounts.MemoryTable())), secret,
            mailer=self.mailer, turnstile=turnstile, admin_hash=admin_hash, clock=self.clock,
            background=lambda fn: fn(), privacy_contact="privacy@example.test")
        self.counting = Counting({})
        self.chat = chat.ChatService(current_user=self.service.current_user,
                                     loader=data.CorpusLoader(self.counting.tables, load_neighbourhoods(FIXTURE),
                                                              log=lambda *_: None), client_factory=None)
        self.app = Flask(__name__, template_folder=TEMPLATES)
        accounts.configure_session(self.app, secret)
        self.app.register_blueprint(accounts.make_blueprint(self.service))
        self.app.register_blueprint(chat.make_blueprint(self.chat))

    def client(self):
        return self.app.test_client()

    def rows(self, table):
        return list(self.tables[table].rows.values()) if table in self.tables else []

    def signup(self, client, email="jane@example.test", username="Jane_1", password=PW, **kw):
        response = post(client, "/account/signup", {"email": email, "username": username, "password": password}, **kw)
        return response

    def register(self, client, email="jane@example.test", username="Jane_1", password=PW):
        assert self.signup(client, email, username, password).status_code == 200
        response = post(client, "/account/signup/verify", {"email": email, "code": self.mailer.last_code(email)})
        assert response.status_code == 200, response.get_json()
        self.clock.advance(61)            # the next send to anyone is not inside this one's 60 s
        return response


def post(client, path, body=None, host="example.test", headers=H, ip="198.51.100.1"):
    return client.post(path, json=body or {}, base_url=f"https://{host}", headers=headers,
                       environ_base={"REMOTE_ADDR": ip})


def me(client, host="example.test"):
    return client.get("/account/me", base_url=f"https://{host}").get_json()


def login(client, who="Jane_1", password=PW, ip="198.51.100.1"):
    return post(client, "/account/login", {"login": who, "password": password}, ip=ip)


# ---------------- sign-up --------------------------------------------------------------------------------------------

def test_signup_emails_a_code_and_the_account_exists_only_after_it():
    w = World()
    c = w.client()
    response = w.signup(c, email="  Jane@Example.TEST ")
    assert response.status_code == 200
    [(to, subject, text)] = w.mailer.sent
    assert to == "jane@example.test" and "sign-up code" in subject and "expires in 10 minutes" in text
    assert w.rows("users") == [] and me(c)["signed_in"] is False
    assert post(c, "/account/signup/verify", {"email": "jane@example.test", "code": w.mailer.last_code()}).status_code == 200
    [user] = w.rows("users")
    assert user["email"] == "jane@example.test" and user["username"] == "Jane_1" and user["session_gen"] == 1
    assert w.rows("useremail")[0]["RowKey"] == "jane@example.test"
    assert w.rows("username")[0]["RowKey"] == "jane_1"
    assert w.rows("pendingsignups") == []                                      # deleted on success
    assert me(c) == {**me(c), "signed_in": True, "username": "Jane_1", "admin": False}


def test_code_and_password_are_never_stored_as_is():
    w = World()
    c = w.client()
    w.signup(c)
    code = w.mailer.last_code()
    stored = json.dumps(w.rows("pendingsignups"))
    assert code not in stored and PW not in stored and "code_hash" in stored
    post(c, "/account/signup/verify", {"email": "jane@example.test", "code": code})
    assert PW not in json.dumps([w.rows(t) for t in w.tables])


def test_passwords_are_scrypt(monkeypatch):
    monkeypatch.undo()
    assert accounts.hash_password(PW).startswith("scrypt:")


@pytest.mark.parametrize("username", ["ab", "a" * 21, "1abc", "_abc", "ab-c", "ab c", "é_abc"])
def test_username_format(username):
    w = World()
    response = w.signup(w.client(), username=username)
    assert response.status_code == 400 and "3-20" in response.get_json()["error"] and w.mailer.sent == []


@pytest.mark.parametrize("username", sorted(accounts.RESERVED - {"me", "mod", "api"}) + ["Admin", "ROOT", "QuartierInsights"])
def test_reserved_usernames_ignoring_case(username):
    w = World()
    response = w.signup(w.client(), username=username)
    assert response.status_code == 400 and "reserved" in response.get_json()["error"]


@pytest.mark.parametrize("email", ["", "no-at-sign", "a@b", "a b@c.de", "x" * 250 + "@c.de"])
def test_email_format(email):
    w = World()
    assert w.signup(w.client(), email=email).status_code == 400


@pytest.mark.parametrize("password", ["short", "x" * 9, "x" * 129])
def test_password_length(password):
    w = World()
    response = w.signup(w.client(), password=password)
    assert response.status_code == 400 and "10-128" in response.get_json()["error"]


def test_password_cannot_be_the_username():
    w = World()
    response = w.signup(w.client(), username="Jane_Longname", password="jane_longname")
    assert response.status_code == 400 and "username" in response.get_json()["error"]


def test_password_cannot_be_the_email():
    w = World()
    response = w.signup(w.client(), email="longname@example.test", password="LongName@example.test")
    assert response.status_code == 400 and "email" in response.get_json()["error"]


def test_email_and_username_are_unique_ignoring_case():
    w = World()
    w.register(w.client())
    assert w.signup(w.client(), email="JANE@example.test", username="Other1").status_code == 409
    response = w.signup(w.client(), email="other@example.test", username="jane_1")
    assert response.status_code == 409 and "taken" in response.get_json()["error"]


def test_uniqueness_race_two_pending_signups_for_one_username():
    """Both pass the sign-up check (nobody has the name yet); the index row written with create_entity decides, and the
    loser's email row is rolled back."""
    w = World()
    a, b = w.client(), w.client()
    assert w.signup(a, email="a@example.test", username="Sam_1").status_code == 200
    w.clock.advance(1)
    assert w.signup(b, email="b@example.test", username="SAM_1").status_code == 200
    code_a, code_b = w.mailer.last_code("a@example.test"), w.mailer.last_code("b@example.test")
    assert post(a, "/account/signup/verify", {"email": "a@example.test", "code": code_a}).status_code == 200
    response = post(b, "/account/signup/verify", {"email": "b@example.test", "code": code_b})
    assert response.status_code == 409 and "username" in response.get_json()["error"]
    assert [r["RowKey"] for r in w.rows("useremail")] == ["a@example.test"]
    assert len(w.rows("users")) == 1 and me(b)["signed_in"] is False


def test_uniqueness_race_on_the_email_index():
    w = World()
    c = w.client()
    w.signup(c)
    # another replica created the account between the check and the verification
    w.tables["users"] = accounts.MemoryTable()
    w.tables["users"].create_entity({"PartitionKey": "user", "RowKey": "other", "email": "jane@example.test",
                                     "username": "X_other", "password_hash": "x", "session_gen": 1})
    w.service.store.create("useremail", {"PartitionKey": "email", "RowKey": "jane@example.test", "user_id": "other",
                                         "created": w.clock()})
    response = post(c, "/account/signup/verify", {"email": "jane@example.test", "code": w.mailer.last_code()})
    assert response.status_code == 409 and w.rows("username") == []


# ---------------- codes ----------------------------------------------------------------------------------------------

def test_wrong_codes_are_counted_and_the_fifth_voids_the_code():
    w = World()
    c = w.client()
    w.signup(c)
    good = w.mailer.last_code()
    bad = "000000" if good != "000000" else "111111"
    for i in range(4):
        assert post(c, "/account/signup/verify", {"email": "jane@example.test", "code": bad}).get_json()["error"] == \
            "That code is wrong."
    last = post(c, "/account/signup/verify", {"email": "jane@example.test", "code": bad}).get_json()["error"]
    assert "Ask for a new one" in last
    response = post(c, "/account/signup/verify", {"email": "jane@example.test", "code": good})
    assert response.status_code == 400 and "Too many wrong codes" in response.get_json()["error"]
    assert w.rows("users") == []


def test_codes_expire_after_ten_minutes():
    w = World()
    c = w.client()
    w.signup(c)
    w.clock.advance(601)
    response = post(c, "/account/signup/verify", {"email": "jane@example.test", "code": w.mailer.last_code()})
    assert response.status_code == 400 and "expired" in response.get_json()["error"]


@pytest.mark.parametrize("code", ["12345", "1234567", "abcdef", 123456, None])
def test_code_format(code):
    w = World()
    assert post(w.client(), "/account/signup/verify", {"email": "jane@example.test", "code": code}).status_code == 400


def test_resend_after_60_seconds_and_at_most_five_sends_an_hour():
    w = World()
    c = w.client()
    assert w.signup(c).status_code == 200
    first = w.mailer.last_code()
    early = post(c, "/account/signup/resend", {"email": "jane@example.test"})
    assert early.status_code == 429 and int(early.headers["Retry-After"]) <= 61
    for _ in range(4):
        w.clock.advance(61)
        assert post(c, "/account/signup/resend", {"email": "jane@example.test"}).status_code == 200
    assert len(w.mailer.sent) == 5
    w.clock.advance(61)
    sixth = post(c, "/account/signup/resend", {"email": "jane@example.test"})
    assert sixth.status_code == 429 and "hour" in sixth.get_json()["error"] and len(w.mailer.sent) == 5
    # a new code voids the old one
    assert post(c, "/account/signup/verify", {"email": "jane@example.test", "code": first}).status_code in (400,)
    w.clock.advance(3600)
    assert post(c, "/account/signup/resend", {"email": "jane@example.test"}).status_code == 400   # swept: start again
    assert w.signup(c).status_code == 200


def test_signing_up_again_counts_as_a_resend():
    w = World()
    c = w.client()
    w.signup(c)
    assert w.signup(c).status_code == 429 and len(w.mailer.sent) == 1


def test_twenty_requests_per_visitor_per_hour():
    w = World()
    c = w.client()
    for i in range(20):
        assert w.signup(c, email=f"u{i}@example.test", username=f"User_{i}").status_code == 200
    response = w.signup(c, email="u99@example.test", username="User_99")
    assert response.status_code == 429 and len(w.mailer.sent) == 20
    assert post(c, "/account/reset/request", {"email": "x@example.test"}).status_code == 429
    assert w.signup(c, email="u99@example.test", username="User_99", ip="203.0.113.9").status_code == 200


def test_stale_rows_are_swept_once_a_day():
    w = World()
    c = w.client()
    w.signup(c, email="old@example.test", username="Old_1")
    w.clock.advance(2 * 86400)
    w.signup(c, email="new@example.test", username="New_1")
    assert [r["RowKey"] for r in w.rows("pendingsignups")] == ["new@example.test"]


# ---------------- Turnstile and email --------------------------------------------------------------------------------

def test_turnstile_is_checked_before_any_lookup_or_email():
    fake = FakeTurnstilePost(success=False)
    w = World(turnstile=accounts.Turnstile("site-key", "ts-secret", post=fake))
    c = w.client()
    response = post(c, "/account/signup", {"email": "jane@example.test", "username": "Jane_1", "password": PW,
                                           "turnstile_token": "tok"})
    assert response.status_code == 400 and w.mailer.sent == []
    [(url, fields)] = fake.calls
    assert url.endswith("/turnstile/v0/siteverify") and fields == {"secret": "ts-secret", "response": "tok"}
    assert post(c, "/account/signup", {"email": "jane@example.test", "username": "Jane_1",
                                       "password": PW}).status_code == 400            # no token: no call at all
    assert len(fake.calls) == 1
    fake.success = True
    assert post(c, "/account/signup", {"email": "jane@example.test", "username": "Jane_1", "password": PW,
                                       "turnstile_token": "tok"}).status_code == 200
    assert me(c)["turnstile_site_key"] == "site-key"


def test_turnstile_down_is_a_503_and_reset_needs_it_too():
    fake = FakeTurnstilePost(fail=True)
    w = World(turnstile=accounts.Turnstile("site-key", "ts-secret", post=fake))
    c = w.client()
    assert post(c, "/account/signup", {"email": "jane@example.test", "username": "Jane_1", "password": PW,
                                       "turnstile_token": "tok"}).status_code == 503
    assert post(c, "/account/reset/request", {"email": "jane@example.test", "turnstile_token": "t"}).status_code == 503
    assert w.mailer.sent == []


def test_no_email_service_means_signup_is_off():
    w = World(mailer=None)
    c = w.client()
    response = w.signup(c)
    assert response.status_code == 503 and response.get_json()["error"] == accounts.SIGNUP_OFF
    assert me(c)["signup_available"] is False


def test_console_mailer_works_on_localhost_only(capsys):
    w = World(mailer=accounts.ConsoleMailer())
    c = w.client()
    assert w.signup(c, host="example.test").status_code == 503              # never in production
    assert capsys.readouterr().out == ""
    assert w.signup(c, host="localhost").status_code == 200
    assert re.search(r"\b\d{6}\b", capsys.readouterr().out)


def test_a_failed_send_is_a_503_and_logs_no_code_or_email(capsys):
    w = World(mailer=FakeMailer(fail=True))
    assert w.signup(w.client()).status_code == 503
    err = capsys.readouterr().err
    assert "ConnectionError" in err and "jane@example.test" not in err and "smtp down" not in err


# ---------------- login and the session ------------------------------------------------------------------------------

def test_login_by_email_or_username_and_one_generic_error():
    w = World()
    w.register(w.client())
    for who in ("jane@example.test", " JANE@example.test", "Jane_1", "jane_1"):
        c = w.client()
        assert login(c, who).status_code == 200 and me(c)["username"] == "Jane_1"
    wrong_pw = login(w.client(), "Jane_1", "not the password").get_json()
    no_user = login(w.client(), "nobody_here", PW, ip="198.51.100.2").get_json()
    assert wrong_pw == no_user == {"error": accounts.LOGIN_ERROR}


def test_successful_logins_do_not_count_as_tries():
    w = World()
    w.register(w.client())
    for _ in range(8):
        assert login(w.client()).status_code == 200


def test_five_login_tries_per_visitor():
    w = World()
    w.register(w.client())
    c = w.client()
    for i in range(5):
        assert login(c, f"nobody{i}", "wrong password").status_code == 401
    blocked = login(c)
    assert blocked.status_code == 429 and int(blocked.headers["Retry-After"]) > 0
    assert login(c, ip="198.51.100.77").status_code == 200


def test_five_login_tries_per_account_from_any_address():
    w = World()
    w.register(w.client())
    for i in range(5):
        assert login(w.client(), "jane@example.test", "wrong password", ip=f"203.0.113.{i}").status_code == 401
    assert login(w.client(), "Jane_1", ip="203.0.113.50").status_code == 429     # same account by its username


def test_cookie_flags():
    w = World()
    c = w.client()
    w.signup(c)
    response = post(c, "/account/signup/verify", {"email": "jane@example.test", "code": w.mailer.last_code()})
    cookie = response.headers["Set-Cookie"]
    assert cookie.startswith("qi_session=") and "HttpOnly" in cookie and "SameSite=Lax" in cookie
    assert "Secure" in cookie and "Path=/" in cookie
    assert "Expires=" in cookie and PW not in cookie
    local = w.client()
    response = post(local, "/account/login", {"login": "Jane_1", "password": PW}, host="localhost")
    assert response.status_code == 200 and "Secure" not in response.headers["Set-Cookie"]


def test_the_session_survives_a_restart_with_the_same_secret_key():
    w = World()
    c = w.client()
    w.register(c)
    cookie = c.get_cookie("qi_session", domain="example.test").value
    restarted = accounts.AccountService(w.service.store, SECRET)
    app = Flask(__name__)
    accounts.configure_session(app, SECRET)
    app.register_blueprint(accounts.make_blueprint(restarted))
    c2 = app.test_client()
    c2.set_cookie("qi_session", cookie, domain="example.test")
    assert me(c2)["username"] == "Jane_1"
    other_key = Flask(__name__)
    accounts.configure_session(other_key, "a-different-secret-key-0123456789abcdef")
    other_key.register_blueprint(accounts.make_blueprint(restarted))
    c3 = other_key.test_client()
    c3.set_cookie("qi_session", cookie, domain="example.test")
    assert me(c3)["signed_in"] is False


def test_changing_the_password_signs_out_every_other_session():
    w = World()
    a = w.client()
    w.register(a)
    b = w.client()
    assert login(b).status_code == 200 and me(b)["signed_in"]
    assert post(a, "/account/password", {"current": "wrong one!!", "password": "a new long password"}).status_code == 401
    assert post(a, "/account/password", {"current": PW, "password": "short"}).status_code == 400
    assert post(a, "/account/password", {"current": PW, "password": "a new long password"}).status_code == 200
    assert me(a)["signed_in"] is True and me(b)["signed_in"] is False
    assert w.rows("users")[0]["session_gen"] == 2
    assert login(w.client(), password=PW, ip="198.51.100.9").status_code == 401
    assert login(w.client(), password="a new long password", ip="198.51.100.9").status_code == 200


def test_logout():
    w = World()
    c = w.client()
    w.register(c)
    assert post(c, "/account/logout").status_code == 200 and me(c)["signed_in"] is False


def test_posts_need_the_custom_header_and_json():
    w = World()
    c = w.client()
    for path in ("/account/signup", "/account/login", "/account/logout", "/account/reset/request",
                 "/account/password", "/account/delete"):
        assert post(c, path, {"email": "jane@example.test"}, headers={}).status_code == 403
    assert c.post("/account/login", data="login=x&password=y", base_url="https://example.test",
                  headers=H).status_code == 415


# ---------------- password reset -------------------------------------------------------------------------------------

def test_reset_never_says_whether_the_account_exists():
    w = World()
    w.register(w.client())
    sent = len(w.mailer.sent)
    unknown = post(w.client(), "/account/reset/request", {"email": "nobody@example.test"})
    known = post(w.client(), "/account/reset/request", {"email": "jane@example.test"})
    assert unknown.status_code == known.status_code == 200
    assert unknown.get_json() == known.get_json() == {"ok": True, "message": accounts.RESET_SENT}
    assert len(w.mailer.sent) == sent + 1 and w.mailer.sent[-1][0] == "jane@example.test"
    again = post(w.client(), "/account/reset/request", {"email": "jane@example.test"})   # inside 60 s: same answer, no send
    assert again.get_json() == known.get_json() and len(w.mailer.sent) == sent + 1


def test_reset_sets_the_password_and_signs_out_other_sessions():
    w = World()
    old = w.client()
    w.register(old)
    c = w.client()
    post(c, "/account/reset/request", {"email": "jane@example.test"})
    code = w.mailer.last_code()
    assert post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": code,
                                              "password": "Jane_1"}).status_code == 400   # too short
    assert post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": code,
                                              "password": "jane@example.test"}).status_code == 400   # = the email
    response = post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": code,
                                                  "password": "brand new password"})
    assert response.status_code == 200 and me(c)["signed_in"] and me(old)["signed_in"] is False
    assert w.rows("passwordresets") == []                                       # a used code is deleted
    assert post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": code,
                                              "password": "another password"}).status_code == 400
    assert login(w.client(), password="brand new password", ip="198.51.100.3").status_code == 200


def test_reset_codes_have_five_tries():
    w = World()
    w.register(w.client())
    c = w.client()
    post(c, "/account/reset/request", {"email": "jane@example.test"})
    good = w.mailer.last_code()
    bad = "000000" if good != "000000" else "111111"
    for _ in range(5):
        post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": bad, "password": "brand new password"})
    response = post(c, "/account/reset/confirm", {"email": "jane@example.test", "code": good,
                                                  "password": "brand new password"})
    assert response.status_code == 400 and "Too many" in response.get_json()["error"]


# ---------------- delete ---------------------------------------------------------------------------------------------

def test_delete_removes_every_row_of_the_user_and_nothing_else():
    w = World()
    other = w.client()
    w.register(other, email="other@example.test", username="Other_1")
    c = w.client()
    w.register(c)
    uid = next(r["RowKey"] for r in w.rows("users") if r["username"] == "Jane_1")
    other_uid = next(r["RowKey"] for r in w.rows("users") if r["username"] == "Other_1")
    post(c, "/account/reset/request", {"email": "jane@example.test"})          # a reset row for her email
    for table in accounts.USER_PARTITION_TABLES:                                 # rows of later phases
        for owner in (uid, other_uid):
            w.service.store.create(table, {"PartitionKey": owner, "RowKey": "X1", "v": 1})
    assert post(c, "/account/delete", {"password": "wrong password"}).status_code == 401
    assert post(c, "/account/delete", {"password": PW}).status_code == 200
    everything = json.dumps([w.rows(t) for t in w.tables])
    assert uid not in everything and "jane" not in everything.lower()
    assert other_uid in everything and len(w.rows("users")) == 1
    assert me(c)["signed_in"] is False
    assert login(w.client(), ip="198.51.100.4").status_code == 401
    w.clock.advance(61)
    assert w.signup(w.client()).status_code == 200                               # the email and name are free again


def test_a_half_finished_delete_frees_the_email_later():
    w = World()
    w.register(w.client())
    uid = w.rows("users")[0]["RowKey"]
    w.service.store.delete("users", "user", uid)                                 # the rest of the delete never ran
    assert w.signup(w.client(), username="Jane_2").status_code == 409            # fresh: could be a sign-up in flight
    w.clock.advance(accounts.ORPHAN_SECONDS + 1)
    assert w.signup(w.client(), username="Jane_2").status_code == 200


def test_settings_need_a_session():
    w = World()
    c = w.client()
    assert post(c, "/account/password", {"current": PW, "password": "a new long password"}).status_code == 401
    assert post(c, "/account/delete", {"password": PW}).status_code == 401


# ---------------- admin ----------------------------------------------------------------------------------------------

ADMIN_PW = "admin password for tests only"


def test_admin_signs_in_against_the_hash():
    w = World(admin_hash=generate_password_hash(ADMIN_PW, method="pbkdf2:sha256:1"))
    c = w.client()
    assert login(c, "admin", "wrong").get_json() == {"error": accounts.LOGIN_ERROR}
    assert login(c, "Admin", ADMIN_PW).status_code == 200
    assert me(c) == {**me(c), "signed_in": True, "username": "admin", "admin": True}
    assert w.rows("users") == []
    assert post(c, "/account/delete", {"password": ADMIN_PW}).status_code == 400
    assert post(c, "/account/password", {"current": ADMIN_PW, "password": "x" * 20}).status_code == 400


def test_no_admin_hash_means_no_admin():
    w = World()
    assert login(w.client(), "admin", "").status_code == 401


def test_a_new_admin_hash_ends_old_admin_sessions():
    w = World(admin_hash=generate_password_hash(ADMIN_PW, method="pbkdf2:sha256:1"))
    c = w.client()
    login(c, "admin", ADMIN_PW)
    w.service.admin_gen = "changed"   # what a restart with another ADMIN_PASSWORD_HASH gives
    assert me(c)["signed_in"] is False


def test_from_env_refuses_a_hash_that_is_not_scrypt(monkeypatch):
    monkeypatch.setenv("ADMIN_PASSWORD_HASH", "plain text password")
    assert accounts.AccountService.from_env(SECRET).admin_hash == ""


def test_make_password_hash():
    with pytest.raises(ValueError):
        make_password_hash.make_hash("too short")
    from werkzeug.security import check_password_hash
    h = make_password_hash.make_hash("a long admin password here")
    assert h.startswith("scrypt:") and check_password_hash(h, "a long admin password here")


def test_secret_key_from_env(monkeypatch):
    monkeypatch.setenv("SECRET_KEY", "k" * 40)
    assert accounts.secret_key_from_env() == "k" * 40
    monkeypatch.setenv("SECRET_KEY", "short")
    a, b = accounts.secret_key_from_env(), accounts.secret_key_from_env()
    assert a != b and len(a) >= 32


# ---------------- the chat gate --------------------------------------------------------------------------------------

def test_ask_is_401_when_signed_out_and_nothing_loads():
    w = World()
    c = w.client()
    response = post(c, "/ask", {"message": "3 bed under 650k"})
    assert response.status_code == 401
    assert w.counting.loads == 0 and w.counting.clients == 0
    assert c.get("/ask/status", base_url="https://example.test").get_json()["authed"] is False


def test_a_signed_in_user_reaches_the_chat():
    w = World()
    c = w.client()
    w.register(c)
    status = c.get("/ask/status", base_url="https://example.test").get_json()
    assert status["authed"] is True and status["username"] == "Jane_1"
    assert post(c, "/ask", {"action": {"type": "restore"}}).status_code == 200
    post(c, "/account/logout")
    assert post(c, "/ask", {"action": {"type": "restore"}}).status_code == 401


def test_chat_login_routes_are_gone():
    w = World()
    assert post(w.client(), "/ask/login", {"password": "x"}).status_code in (404, 405)


@pytest.mark.parametrize("value, expected", [("/ottawa_active#chat", "/ottawa_active#chat"), ("//evil.test", "/ottawa_active"),
                                             ("https://evil.test", "/ottawa_active"), ("/\\evil", "/ottawa_active"),
                                             (None, "/ottawa_active")])
def test_safe_next(value, expected):
    assert accounts.safe_next(value) == expected


def test_pages_render():
    w = World()
    c = w.client()
    page = c.get("/account?next=//evil.test", base_url="https://example.test").get_data(as_text=True)
    assert 'id="signupForm"' in page and 'data-next="/ottawa_active"' in page
    assert "challenges.cloudflare.com" not in page                              # no site key: no Turnstile script
    privacy = c.get("/privacy", base_url="https://example.test").get_data(as_text=True)
    assert "privacy@example.test" in privacy and "qi_session" in privacy and "Cloudflare Turnstile" in privacy
