"""A per-visitor limit on how often the map's data routes may be called.

In memory only: nothing about a visitor is written or logged (docs/ANALYTICS.md promises that no IP address is stored).
That is enough because the app is one process (gunicorn with one worker, one replica; D28). With more of either, each
would count on its own and the real limit would be a multiple of this one.
"""
import ipaddress
import math
import threading
import time
from collections import deque
from functools import wraps

from flask import jsonify, request

MESSAGE = "Too many requests. Wait a minute, then try again."


def client_key(address):
    """What one visitor is counted under: the IPv4 address, or the /64 network of an IPv6 address (one connection usually
    gets a whole /64, so counting single addresses would let it use a new one for every request)."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return str(address)
    if ip.version == 4:
        return str(ip)
    if ip.ipv4_mapped:
        return str(ip.ipv4_mapped)
    return str(ipaddress.IPv6Address(int(ip) >> 64 << 64))


class RateLimiter:
    """At most `limit` requests per key in any `window` seconds (a sliding window). A limit of 0 or less means none."""

    def __init__(self, limit, window=60.0, clock=time.monotonic):
        self.limit = limit
        self.window = window
        self._clock = clock
        self._lock = threading.Lock()   # gunicorn answers on several threads
        self._hits = {}                 # key -> times of its allowed requests inside the window, oldest first
        self._swept = clock()

    def hit(self, key):
        """Counts one request. Returns 0 when it is allowed, else the whole seconds until the next one would be.
        A refused request is not counted, so asking again does not push the wait further away."""
        if self.limit <= 0:
            return 0
        with self._lock:
            now = self._clock()
            self._sweep(now)
            times = self._hits.setdefault(key, deque())
            while times and times[0] <= now - self.window:
                times.popleft()
            if len(times) >= self.limit:
                return max(1, math.ceil(times[0] + self.window - now))
            times.append(now)
            return 0

    def undo(self, key):
        """Takes back the latest counted request of `key` (a login that turned out right is not a failed try). Counting
        first and taking back after means parallel tries are all counted while they are checked."""
        with self._lock:
            times = self._hits.get(key)
            if times:
                times.pop()

    def count(self, key):
        """How many requests of `key` are inside the window now. Counts nothing and remembers nothing new."""
        with self._lock:
            cutoff = self._clock() - self.window
            return sum(1 for t in self._hits.get(key, ()) if t > cutoff)

    def _sweep(self, now):
        """Once per window, forgets every key with nothing left inside it, so memory holds only recent visitors."""
        if now - self._swept < self.window:
            return
        self._swept = now
        for key in [k for k, times in self._hits.items() if not times or times[-1] <= now - self.window]:   # empty after undo()
            del self._hits[key]

    def reset(self):
        with self._lock:
            self._hits.clear()


def limited(limiter):
    """A view decorator: when the visitor is over `limiter`'s limit, answers 429 with Retry-After instead of running it.
    The visitor is request.remote_addr, which behind Azure's proxy depends on ProxyFix (app/main.py, PROXY_HOPS)."""
    def decorate(view):
        @wraps(view)
        def wrapper(*args, **kwargs):
            wait = limiter.hit(client_key(request.remote_addr))
            if wait:
                response = jsonify({"error": MESSAGE})
                response.status_code = 429
                response.headers["Retry-After"] = str(wait)
                return response
            return view(*args, **kwargs)
        return wrapper
    return decorate
