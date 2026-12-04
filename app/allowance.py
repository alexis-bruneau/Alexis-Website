"""Per-user chat allowance and the usage meter (docs/ACCOUNTS_PLAN.md phase 2, D52).

A signed-in user may spend USER_DAY_USD per Ottawa day and USER_WEEK_USD per Ottawa week (Monday 00:00) on chat model
calls. Spend is kept in the Azure table `userspend`: PartitionKey = user id, RowKey = Ottawa date (YYYY-MM-DD), `usd`.
The week is the sum of that week's days.

- `refusal(user)` is checked before a turn: the week first (the day resetting would not help), then the day.
- `add(user_id, usd)` runs after the turn with everything it was billed, also a call that was billed and then failed.
  One turn may go past a limit; the next is refused.
- `meter(user)` is what the page draws under the chat bar: percent used (capped at 100) and when each limit resets.
- The admin has no allowance (its spend is still recorded); the global cap (CHAT_DAILY_USD, app/chat.py) does not
  apply to it either.

One process (D24/D28): each user's rows are read from the table once, on that user's first turn after a start, and kept
in memory; every add updates memory and writes the day's row, so a restart keeps the spend. A failed write is logged
(type only) and the in-memory count still holds until the next restart. Two turns of one user running at once can both
pass the check (CHAT_CONCURRENCY is 2), which is the same "one turn may go past" overshoot.
"""
import math
import sys
import threading
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

OTTAWA = ZoneInfo("America/Toronto")
SPEND_TABLE = "userspend"
USER_DAY_USD = 0.15
USER_WEEK_USD = 0.35

DAY_USED = "You've used today's chat allowance. It resets at midnight (Ottawa time)."
WEEK_USED = "You've used this week's chat allowance. It resets Monday at midnight (Ottawa time)."
GLOBAL_USED = ("The chat has reached its usage limit for today. We're looking at adding more for tomorrow. "
               "Please check back after midnight (Ottawa time).")


def utcnow():
    return datetime.now(timezone.utc)


# ---------------- Ottawa days and weeks -----------------------------------------------------------------------------
def ottawa_day(now):
    """The Ottawa calendar date at the instant `now` (an aware datetime)."""
    return now.astimezone(OTTAWA).date()


def ottawa_midnight(day):
    """00:00 Ottawa time on `day`, as an aware UTC datetime (DST-correct: zoneinfo picks the offset of that date)."""
    return datetime.combine(day, time(0), tzinfo=OTTAWA).astimezone(timezone.utc)


def week_start(day):
    """The Monday of `day`'s week."""
    return day - timedelta(days=day.weekday())


def day_bounds(now):
    """[start, end) of the Ottawa day containing `now`, in UTC. 23 or 25 hours long on a DST change."""
    day = ottawa_day(now)
    return ottawa_midnight(day), ottawa_midnight(day + timedelta(days=1))


def next_day_reset(now):
    return ottawa_midnight(ottawa_day(now) + timedelta(days=1))


def next_week_reset(now):
    return ottawa_midnight(week_start(ottawa_day(now)) + timedelta(days=7))


def _log_failure(what, exc):
    sys.stderr.write(f"allowance: {what} failed ({type(exc).__name__})\n")


def _percent(spent, limit):
    """Whole percent used, capped at 100. Any spend shows at least 1%, and 100% only once the limit is reached (so the
    bar never says 100% while the next turn would still be allowed)."""
    if spent <= 0:
        return 0
    if spent >= limit:
        return 100
    return min(99, max(1, math.floor(spent / limit * 100)))


class Allowance:
    def __init__(self, store, day_usd=USER_DAY_USD, week_usd=USER_WEEK_USD, clock=utcnow):
        self.store = store              # accounts.Store (Azure Tables, or memory when there is no connection string)
        self.day_usd, self.week_usd = day_usd, week_usd
        self.clock = clock
        self._spend = {}                # user id -> {Ottawa date (iso): usd}
        self._lock = threading.Lock()

    def _days(self, user_id):
        """The user's spend by Ottawa date, read from the table once per process and then kept in memory, or None when
        the read failed (storage down: the turn is allowed and the read is tried again on the next one)."""
        with self._lock:
            days = self._spend.get(user_id)
        if days is not None:
            return days
        try:
            loaded = {row["RowKey"]: float(row.get("usd") or 0.0)
                      for row in self.store.partition(SPEND_TABLE, user_id)}
        except Exception as exc:
            _log_failure("reading a user's spend", exc)
            return None
        with self._lock:
            return self._spend.setdefault(user_id, loaded)

    def spent(self, user_id):
        """(today's usd, this week's usd) in Ottawa time."""
        today = ottawa_day(self.clock())
        monday = week_start(today).isoformat()
        days = self._days(user_id) or {}
        with self._lock:
            day = days.get(today.isoformat(), 0.0)
            week = sum(usd for d, usd in days.items() if monday <= d <= today.isoformat())
        return round(day, 6), round(week, 6)

    def refusal(self, user):
        """The message that refuses this user's next turn, or None."""
        if user is None or user.get("admin"):
            return None
        day, week = self.spent(user["id"])
        if week >= self.week_usd:
            return WEEK_USED
        if day >= self.day_usd:
            return DAY_USED
        return None

    def add(self, user_id, usd):
        """Adds a turn's billed dollars to today's row (Ottawa date) and writes the row."""
        if not usd or usd <= 0:
            return
        today = ottawa_day(self.clock()).isoformat()
        days = self._days(user_id)
        if days is None:               # the stored rows could not be read: writing now would overwrite today's row
            sys.stderr.write("allowance: a turn's spend was not added (the user's rows could not be read)\n")
            return
        with self._lock:
            days[today] = round(days.get(today, 0.0) + float(usd), 6)
            total = days[today]
        try:
            self.store.put(SPEND_TABLE, {"PartitionKey": user_id, "RowKey": today, "usd": total})
        except Exception as exc:
            _log_failure("writing a user's spend", exc)

    def meter(self, user):
        """What the page shows under the chat bar. Admin: {"admin": true} ("Admin: no limit")."""
        if user is None:
            return None
        if user.get("admin"):
            return {"admin": True}
        now = self.clock()
        day, week = self.spent(user["id"])
        return {"admin": False,
                "day": {"percent": _percent(day, self.day_usd), "resets_at": _iso(next_day_reset(now))},
                "week": {"percent": _percent(week, self.week_usd), "resets_at": _iso(next_week_reset(now))}}


def _iso(moment):
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
