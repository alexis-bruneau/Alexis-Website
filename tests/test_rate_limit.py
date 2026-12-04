"""The per-visitor limit on the map's data routes (app/ratelimit.py)."""
import pytest

from app import ratelimit

DATA_ROUTES = ["/filtered-points", "/active-points", "/neighbourhood-summary", "/active-neighbourhood-summary"]


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def test_allows_up_to_the_limit_then_says_how_long_to_wait():
    clock = Clock()
    limiter = ratelimit.RateLimiter(3, window=60, clock=clock)
    assert [limiter.hit("a") for _ in range(3)] == [0, 0, 0]
    assert limiter.hit("a") == 60
    clock.now += 45.5
    assert limiter.hit("a") == 15                    # whole seconds, rounded up


def test_the_window_slides():
    clock = Clock()
    limiter = ratelimit.RateLimiter(2, window=60, clock=clock)
    limiter.hit("a")
    clock.now += 30
    limiter.hit("a")
    clock.now += 30                                  # the first request is now a window old, the second is not
    assert limiter.hit("a") == 0
    assert limiter.hit("a") == 30


def test_refused_requests_do_not_extend_the_wait():
    clock = Clock()
    limiter = ratelimit.RateLimiter(1, window=60, clock=clock)
    limiter.hit("a")
    for _ in range(5):
        clock.now += 10
        assert limiter.hit("a") > 0
    clock.now += 10
    assert limiter.hit("a") == 0


def test_visitors_are_counted_apart():
    limiter = ratelimit.RateLimiter(1, clock=Clock())
    assert limiter.hit("a") == 0
    assert limiter.hit("b") == 0
    assert limiter.hit("a") > 0


def test_zero_means_no_limit():
    limiter = ratelimit.RateLimiter(0, clock=Clock())
    assert all(limiter.hit("a") == 0 for _ in range(1000))
    assert limiter._hits == {}


def test_old_visitors_are_forgotten():
    clock = Clock()
    limiter = ratelimit.RateLimiter(5, window=60, clock=clock)
    for i in range(100):
        limiter.hit(f"visitor-{i}")
    clock.now += 61
    limiter.hit("late")
    assert list(limiter._hits) == ["late"]


@pytest.mark.parametrize("address, key", [
    ("203.0.113.7", "203.0.113.7"),
    ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::"),
    ("2001:db8:1:2::99", "2001:db8:1:2::"),           # the same /64: one visitor
    ("2001:db8:1:3::99", "2001:db8:1:3::"),
    ("::ffff:203.0.113.7", "203.0.113.7"),
    (None, "None"),
    ("not an address", "not an address"),
])
def test_client_key(address, key):
    assert ratelimit.client_key(address) == key


@pytest.fixture(scope="module")
def main_app():
    """app.main with no Azure (see test_analytics_wiring.py)."""
    mp = pytest.MonkeyPatch()
    mp.setenv("AZURE_STORAGE_CONNECTION_STRING", "")
    try:
        from app import main
    finally:
        mp.undo()
    return main


@pytest.fixture
def client(main_app, monkeypatch):
    """The app with a limit of 3 a minute and nobody counted yet."""
    monkeypatch.setattr(main_app.data_limiter, "limit", 3)
    main_app.data_limiter.reset()
    yield main_app.app.test_client()
    main_app.data_limiter.reset()


def ask(client, route="/filtered-points", forwarded_for="203.0.113.7"):
    return client.post(route, json={}, headers={"X-Forwarded-For": forwarded_for})


def test_the_data_routes_share_one_limit(client):
    assert all(ask(client, route).status_code != 429 for route in DATA_ROUTES[:3])
    for route in DATA_ROUTES:
        assert ask(client, route).status_code == 429


@pytest.mark.parametrize("route", DATA_ROUTES)
def test_every_data_route_is_limited(client, route):
    for _ in range(3):
        assert ask(client, route).status_code != 429
    response = ask(client, route)
    assert response.status_code == 429
    assert response.get_json() == {"error": ratelimit.MESSAGE}
    assert 1 <= int(response.headers["Retry-After"]) <= 60


def test_each_visitor_has_their_own_limit(client):
    for _ in range(4):
        ask(client, forwarded_for="203.0.113.7")
    assert ask(client, forwarded_for="203.0.113.8").status_code != 429


def test_a_visitor_cannot_get_a_new_limit_by_sending_a_forwarded_header(client):
    """The proxy appends the real address last; whatever the visitor put before it is ignored (PROXY_HOPS)."""
    for i in range(3):
        ask(client, forwarded_for=f"10.0.0.{i}, 203.0.113.7")
    assert ask(client, forwarded_for="10.0.0.99, 203.0.113.7").status_code == 429


def test_pages_and_other_routes_are_not_limited(client):
    for _ in range(4):
        ask(client)
    for path in ("/ottawa_map", "/ottawa_active", "/points.json", "/neighbourhood-boundaries.geojson"):
        assert client.get(path, headers={"X-Forwarded-For": "203.0.113.7"}).status_code == 200


def test_the_default_limit(main_app):
    assert main_app.DATA_REQUESTS_PER_MINUTE == 120


def test_undo_takes_back_the_latest_request():
    from app.ratelimit import RateLimiter
    now = [0.0]
    limiter = RateLimiter(2, window=60, clock=lambda: now[0])
    assert limiter.hit("k") == 0 and limiter.hit("k") == 0 and limiter.hit("k") > 0
    limiter.undo("k")
    assert limiter.hit("k") == 0
    limiter.undo("never-seen")   # no error
