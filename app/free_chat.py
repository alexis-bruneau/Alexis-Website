"""Free chat questions for signed-out visitors (D58): who may still ask, and what is counted. The routes are app/chat.py.

A free question needs all of:
- the browser: fewer than FREE_QUESTIONS used, kept in the `qi_free` cookie (signed with SECRET_KEY, 7 days from the
  first free question). A cookie that is not signed by us counts as used up.
- the connection: fewer than FREE_PER_NETWORK in the last 24 hours, counted in memory under ratelimit.client_key (the
  IPv4 address, or the IPv6 /64). Higher than the browser's limit because campuses, offices and mobile carriers share
  addresses. The address is never written, logged or stored.
- the budget: signed-out turns have spent less than CHAT_ANON_DAILY_USD this Ottawa day (counted in app/chat.py).
- a Turnstile token, checked on the server. Without TURNSTILE_SECRET and TURNSTILE_SITE_KEY there are no free questions
  (the accounts' check passes everything when it is not configured, which would leave the chat open to scripts).

Only a successful answer uses up a try; anything else gives it back.

Known limit: the per-connection count and the refunds live in this process (one gunicorn worker, one replica; D28). A
restart forgets them, and with more processes each would count on its own. Never store the address, or a hash of it, to
fix that without a new decision.
"""
import hmac
import math
import os
import threading
import time
from collections import OrderedDict

try:
    from . import ratelimit
except ImportError:
    import ratelimit

COOKIE_NAME = "qi_free"
FREE_QUESTIONS = 2             # per browser (the cookie)
FREE_PER_NETWORK = 6           # per connection, rolling 24 hours
ANON_DAILY_USD = 0.50          # all signed-out turns together, per Ottawa day
COOKIE_SECONDS = 7 * 24 * 3600
NETWORK_WINDOW = 24 * 3600
REFUNDS_MAX = 10000            # refunded turn ids remembered at most (the oldest are forgotten first)

USED = "You've used your free questions."
PAUSED = "Free questions are paused for today."


def _env_number(name, default, kind):
    """A number from the environment; anything unreadable, infinite or negative is the default. 0 switches the free
    questions off (never "no limit")."""
    try:
        value = kind(os.getenv(name, default))
    except ValueError:
        return default
    return value if math.isfinite(value) and value >= 0 else default


class FreeChat:
    def __init__(self, sign, turnstile, per_browser=FREE_QUESTIONS, per_network=FREE_PER_NETWORK,
                 daily_usd=ANON_DAILY_USD, clock=None):
        """`sign(text) -> hex` with SECRET_KEY (accounts.AccountService.sign); `turnstile` an accounts.Turnstile.
        `clock` (tests) replaces both the wall clock of the cookie and the monotonic clock of the 24 h window."""
        self._sign = sign
        self.turnstile = turnstile
        self.per_browser, self.per_network = per_browser, per_network
        self.daily_usd = daily_usd
        self.clock = clock or time.time
        self.network = ratelimit.RateLimiter(per_network, window=NETWORK_WINDOW, clock=clock or time.monotonic)
        self._refunded = OrderedDict()      # turn_id -> None: tries given back after their cookie had left (streams)
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls, sign, turnstile):
        return cls(sign, turnstile,
                   per_browser=_env_number("FREE_QUESTIONS", FREE_QUESTIONS, int),
                   per_network=_env_number("FREE_PER_NETWORK", FREE_PER_NETWORK, int),
                   daily_usd=_env_number("CHAT_ANON_DAILY_USD", ANON_DAILY_USD, float))

    @property
    def enabled(self):
        return (self.per_browser > 0 and self.per_network > 0 and self.daily_usd > 0
                and self.turnstile.enabled and bool(self.turnstile.site_key))

    @property
    def site_key(self):
        return self.turnstile.site_key

    # ---- the browser's count (the cookie): "<used>.<expires>.<turn_id>.<signature>" -------------------------------
    def _signature(self, payload):
        return self._sign(f"freechat|{payload}")

    def cookie(self, used, expires, turn_id):
        payload = f"{int(used)}.{int(expires)}.{turn_id}"
        return f"{payload}.{self._signature(payload)}"

    def new_expiry(self):
        return int(self.clock()) + COOKIE_SECONDS

    def read(self, value):
        """(questions used, expiry or None) of a cookie value. No cookie, or an expired one of ours: (0, None). Anything
        we did not sign: used up. The last try is taken off again when it was given back after the cookie was sent."""
        if not value:
            return 0, None
        payload, _, signature = value.rpartition(".")
        if not hmac.compare_digest(self._signature(payload).encode(), signature.encode("utf-8", "replace")):
            return self.per_browser, None
        used, expires, turn_id = payload.split(".", 2)
        if int(expires) <= self.clock():
            return 0, None
        with self._lock:
            refunded = turn_id in self._refunded
        return max(0, int(used) - refunded), int(expires)

    # ---- the connection's count (memory only) ---------------------------------------------------------------------
    def left(self, used, key):
        """Free questions this browser on this connection could still ask (the budget aside)."""
        return max(0, min(self.per_browser - used, self.per_network - self.network.count(key)))

    def take(self, key):
        """Counts a try against the connection before the turn runs (so parallel tries are all counted). False when the
        connection has none left."""
        return self.network.hit(key) == 0

    def give_back(self, key, turn_id):
        """The try did not end in an answer: the connection's count and, if its cookie already went out, the browser's."""
        self.network.undo(key)
        with self._lock:
            self._refunded[turn_id] = None
            while len(self._refunded) > REFUNDS_MAX:
                self._refunded.popitem(last=False)
