"""Favourites (app/favourites.py, D53; docs/ACCOUNTS_PLAN.md phase 3): the routes, the card copy taken from the
active snapshot, the 200 cap, the three statuses, and deleting an account removing its favourites. In-memory tables
and fake lookups; the last tests run the real lookups of app/main.py on small frames (no Azure)."""
import json

import pandas as pd
import pytest

from app import accounts, favourites
from test_accounts import PW, World, fast_hash, me, post  # noqa: F401  (fast_hash: autouse fixture)

HOST = "https://example.test"

ACTIVE = {   # today's active snapshot, as app/main.py's active_cards gives it
    "A1": {"address": "1 Elm St", "price": 650_000, "beds": 3, "baths": 2, "ptype": "Townhouse",
           "photo": "https://img.example.test/a1.jpg", "url": "https://www.redfin.ca/on/ottawa/1-elm/home/1",
           "neighbourhood": "Alpha Area"},
    "A2": {"address": "2 Oak St", "price": 500_000, "beds": 2, "baths": 1, "ptype": "Condo", "photo": None,
           "url": "https://www.redfin.ca/on/ottawa/2-oak/home/2", "neighbourhood": None},
}
SOLD = {"S1": {"price": 640_000, "date": "2026-11-20"}}


class Data:
    """The two lookups, with data a test can change between saving and reading (a listing sells, a price moves)."""

    def __init__(self):
        self.active = {k: dict(v) for k, v in ACTIVE.items()}
        self.sold = dict(SOLD)

    def active_lookup(self, mls_list):
        return {m: dict(self.active[m]) for m in mls_list if m in self.active}

    def sold_lookup(self, mls_list):
        return {m: self.sold[m] for m in mls_list if m in self.sold}


def world(**kw):
    """The accounts World (test_accounts) plus the favourites routes on the same store and session."""
    w = World()
    w.data = Data()
    w.favs = favourites.Favourites(w.service.store, w.data.active_lookup, w.data.sold_lookup, **kw)
    w.app.register_blueprint(favourites.make_blueprint(w.favs, w.service.current_user))
    return w


def signed_in(w, **kw):
    c = w.client()
    w.register(c, **kw)
    return c


def add(c, mls, **kw):
    return post(c, "/account/favourites/add", {"mls": mls, **kw})


def remove(c, mls):
    return post(c, "/account/favourites/remove", {"mls": mls})


def cards(c):
    response = c.get("/account/favourites", base_url=HOST)
    assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
    return response.get_json()


def ids(c):
    return c.get("/account/favourites/ids", base_url=HOST).get_json()


def uid(w, username="Jane_1"):
    return next(r["RowKey"] for r in w.rows("users") if r["username"] == username)


# ---------------- routes -----------------------------------------------------------------------------------------------

def test_signed_out_the_hearts_are_empty_and_nothing_can_be_saved():
    w = world()
    c = w.client()
    assert ids(c) == {"signed_in": False, "mls": []}
    assert c.get("/account/favourites", base_url=HOST).status_code == 401
    response = add(c, "A1")
    assert response.status_code == 401 and response.get_json()["error"] == favourites.SIGN_IN
    assert remove(c, "A1").status_code == 401 and w.rows("favourites") == []


def test_save_list_and_remove():
    w = world()
    c = signed_in(w)
    response = add(c, "A1")
    assert response.status_code == 200 and response.get_json() == {"saved": True, "count": 1}
    assert add(c, "A1").get_json() == {"saved": True, "count": 1}                      # twice: still one
    assert add(c, "A2").get_json()["count"] == 2
    assert ids(c) == {"signed_in": True, "mls": ["A1", "A2"]}
    assert [f["mls"] for f in cards(c)["favourites"]] and cards(c)["count"] == 2 and cards(c)["max"] == 200
    assert remove(c, "A1").get_json() == {"saved": False, "count": 1}
    assert remove(c, "A1").status_code == 200                                         # already gone: fine
    assert ids(c)["mls"] == ["A2"]


def test_the_newest_favourite_comes_first():
    w = world()
    c = signed_in(w)
    add(c, "A1")
    w.favs.clock = lambda: favourites.utcnow().replace(year=2100)
    add(c, "A2")
    assert [f["mls"] for f in cards(c)["favourites"]] == ["A2", "A1"]


def test_the_posts_need_the_header_and_json_and_a_real_mls_number():
    w = world()
    c = signed_in(w)
    assert c.post("/account/favourites/add", json={"mls": "A1"}, base_url=HOST).status_code == 403
    assert c.post("/account/favourites/add", data="mls=A1", base_url=HOST,
                  headers={"X-Requested-With": "fetch"}).status_code == 415
    for bad in (None, 7, "", "A1; drop", "x" * 21, "<script>"):
        assert add(c, bad).status_code == 400
    assert w.rows("favourites") == []


def test_a_home_not_on_todays_map_cannot_be_saved():
    w = world()
    c = signed_in(w)
    response = add(c, "S1")                                       # sold: not in the active snapshot
    assert response.status_code == 404 and response.get_json()["error"] == favourites.NOT_LISTED
    assert add(c, "ZZZ").status_code == 404 and w.rows("favourites") == []


def test_the_card_is_copied_from_the_snapshot_never_from_the_browser():
    w = world()
    c = signed_in(w)
    add(c, "A1", address="Evil St", url="javascript:alert(1)", price=1, photo="https://evil.test/x.jpg")
    [row] = w.rows("favourites")
    assert row["PartitionKey"] == uid(w) and row["RowKey"] == "A1" and row["saved_at"]
    assert {k: row[k] for k in favourites.CARD_FIELDS} == ACTIVE["A1"]
    w.data.active["A2"]["neighbourhood"] = None
    add(c, "A2")
    assert "photo" not in w.rows("favourites")[1] and "neighbourhood" not in w.rows("favourites")[1]   # no empty fields


def test_only_https_links_and_photos_reach_the_page():
    w = world()
    c = signed_in(w)
    w.data.active["A1"].update(url="javascript:alert(1)", photo="http://img.example.test/a1.jpg")
    add(c, "A1")
    [card] = cards(c)["favourites"]
    assert card["url"] is None and card["photo"] is None


def test_each_user_sees_only_their_own_favourites():
    w = world()
    jane = signed_in(w)
    add(jane, "A1")
    other = signed_in(w, email="other@example.test", username="Other_1")
    assert ids(other)["mls"] == [] and cards(other)["favourites"] == []
    add(other, "A2")
    remove(other, "A1")                                           # someone else's: no effect on Jane's
    assert ids(jane)["mls"] == ["A1"]


def test_the_admin_can_save_homes_too():
    from werkzeug.security import generate_password_hash
    w = World(admin_hash=generate_password_hash("admin password 123", method="scrypt"))
    w.data = Data()
    w.favs = favourites.Favourites(w.service.store, w.data.active_lookup, w.data.sold_lookup)
    w.app.register_blueprint(favourites.make_blueprint(w.favs, w.service.current_user))
    c = w.client()
    assert post(c, "/account/login", {"login": "admin", "password": "admin password 123"}).status_code == 200
    assert add(c, "A1").status_code == 200 and w.rows("favourites")[0]["PartitionKey"] == "admin"


def test_too_many_changes_in_a_minute():
    w = world()
    c = signed_in(w)
    for _ in range(favourites.WRITES_PER_MINUTE):
        add(c, "A1")
    response = remove(c, "A1")
    assert response.status_code == 429 and int(response.headers["Retry-After"]) > 0


# ---------------- the 200 cap ------------------------------------------------------------------------------------------

def test_at_most_200_favourites():
    w = world()
    c = signed_in(w)
    user = uid(w)
    for i in range(favourites.MAX_FAVOURITES):                    # 200 saved earlier
        w.service.store.put("favourites", {"PartitionKey": user, "RowKey": f"OLD{i}", "saved_at": "2026-01-01"})
    response = add(c, "A1")
    assert response.status_code == 409 and response.get_json() == {"error": favourites.FULL, "count": 200}
    assert len(w.rows("favourites")) == 200
    assert "200" in favourites.FULL
    remove(c, "OLD0")
    assert add(c, "A1").get_json() == {"saved": True, "count": 200}
    assert add(c, "A2").status_code == 409
    assert add(c, "A1").status_code == 200                        # already saved: not refused at the cap


def test_the_cap_holds_when_two_saves_race():
    import threading
    w = world(max_per_user=1)
    c = signed_in(w)
    user = uid(w)
    barrier, results = threading.Barrier(2), []

    def save(mls):
        barrier.wait()
        results.append(w.favs.add(user, mls)[0])
    threads = [threading.Thread(target=save, args=(m,)) for m in ("A1", "A2")]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sorted(results) == ["full", "saved"] and len(w.rows("favourites")) == 1


# ---------------- the three statuses -----------------------------------------------------------------------------------

def test_active_with_todays_price_and_the_change_since_saving():
    w = world()
    c = signed_in(w)
    add(c, "A1")
    add(c, "A2")
    w.data.active["A1"]["price"] = 625_000                        # cut by $25,000 since it was saved
    by_mls = {f["mls"]: f for f in cards(c)["favourites"]}
    a1, a2 = by_mls["A1"], by_mls["A2"]
    assert a1["status"] == "active" and a1["price"] == 625_000 and a1["saved_price"] == 650_000 and a1["change"] == -25_000
    assert a2["status"] == "active" and a2["price"] == 500_000 and a2["change"] is None      # unchanged: no change shown
    assert a1["address"] == "1 Elm St" and a1["neighbourhood"] == "Alpha Area" and a1["beds"] == 3


def test_sold_with_the_sold_price_and_date():
    w = world()
    c = signed_in(w)
    add(c, "A1")
    del w.data.active["A1"]                                       # left the snapshot ...
    w.data.sold["A1"] = {"price": 640_000, "date": "2026-11-20"}  # ... and is in the sold data
    [card] = cards(c)["favourites"]
    assert card["status"] == "sold" and card["sold_price"] == 640_000 and card["sold_date"] == "2026-11-20"
    assert card["saved_price"] == 650_000 and card["address"] == "1 Elm St" and "price" not in card


def test_off_market_when_in_neither_and_the_card_stays():
    w = world()
    c = signed_in(w)
    add(c, "A1")
    del w.data.active["A1"]
    [card] = cards(c)["favourites"]
    assert card["status"] == "off_market" and card["saved_price"] == 650_000 and card["address"] == "1 Elm St"
    assert ids(c)["mls"] == ["A1"]                                # still saved until the user removes it
    w.data.active["A1"] = dict(ACTIVE["A1"])                      # back on the market
    assert cards(c)["favourites"][0]["status"] == "active"


def test_active_wins_over_an_old_sale_of_the_same_mls():
    w = world()
    c = signed_in(w)
    add(c, "A1")
    w.data.sold["A1"] = {"price": 1, "date": "2020-01-01"}
    assert cards(c)["favourites"][0]["status"] == "active"


# ---------------- deleting the account ---------------------------------------------------------------------------------

def test_deleting_the_account_removes_its_favourites_and_no_one_elses():
    w = world()
    other = signed_in(w, email="other@example.test", username="Other_1")
    add(other, "A2")
    c = signed_in(w)
    add(c, "A1")
    add(c, "A2")
    jane = uid(w)
    assert "favourites" in accounts.USER_PARTITION_TABLES
    assert post(c, "/account/delete", {"password": PW}).status_code == 200
    rows = w.rows("favourites")
    assert [r["PartitionKey"] for r in rows] == [uid(w, "Other_1")] and jane not in json.dumps(rows)
    assert ids(c) == {"signed_in": False, "mls": []}


# ---------------- the lookups of app/main.py ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def main():
    mp = pytest.MonkeyPatch()
    mp.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    try:
        from app import main as module
    finally:
        mp.undo()
    return module


def test_main_active_cards_copy_the_snapshot(main, monkeypatch):
    df = pd.DataFrame([
        {"mls": "X1", "address": "9 Pine St", "list_price": 700_000.0, "beds": 4.0, "baths": 3.0, "latitude": None,
         "longitude": None, "url": "https://www.redfin.ca/x1", "photo_blob": "images/X1_1.jpg",
         "property_type_name": "Detached"},
        {"mls": "X2", "address": "8 Pine St", "list_price": float("nan"), "beds": None, "baths": None, "latitude": None,
         "longitude": None, "url": "https://www.redfin.ca/x2", "photo_blob": "None", "property_type_name": None},
    ])
    for col in main.ACTIVE_COLUMNS:
        if col not in df.columns:
            df[col] = None
    monkeypatch.setattr(main, "active_df", df)
    monkeypatch.setattr(main, "_active_frame", None)
    out = main.active_cards(["X1", "X2", "NOPE"])
    assert set(out) == {"X1", "X2"}
    assert out["X1"] == {"address": "9 Pine St", "price": 700_000.0, "beds": 4.0, "baths": 3.0, "ptype": "Detached",
                         "photo": f"{main.BASE_IMG_URL}images/X1_1.jpg", "url": "https://www.redfin.ca/x1",
                         "neighbourhood": None, "dom": None}       # no coordinates: on no map, so no neighbourhood
    assert out["X2"]["price"] is None and out["X2"]["photo"] is None


def test_main_sold_by_mls_takes_the_latest_sale(main, monkeypatch):
    sales = pd.DataFrame({"MLS": ["S1", "S1", "S2", ""], "Sold Price": [500_000, 640_000, 300_000, 1],
                          "Sold Date": ["2024-05-01", "2026-11-20", "Nov 3, 2026", "2026-01-01"]})
    main.con.register("fav_test_sales", sales)
    monkeypatch.setattr(main, "_sold_by_mls", None)
    original = main.con.execute
    monkeypatch.setattr(main, "con", type("C", (), {"execute": staticmethod(
        lambda sql, *a: original(sql.replace("FROM properties", "FROM fav_test_sales"), *a))})())
    assert main.sold_by_mls(["S1", "S2", "S3", ""]) == {"S1": {"price": 640_000.0, "date": "2026-11-20"},
                                                         "S2": {"price": 300_000.0, "date": "2026-11-03"}}
