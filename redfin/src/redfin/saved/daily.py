"""The daily run of every saved search, after the scrape (.github/workflows/saved_searches.yml):

    python -m redfin.saved.daily [--dry-run] [--max-usd 0.25]

1. Loads the active tables from silver and plans every search: hard filters in code (free), then which candidates of a
   prompt search have no verdict yet.
2. Judges them with Haiku, under its own cap per Ottawa day, SAVED_SEARCH_DAILY_USD (default $0.25; the day's spend is
   kept in table searchspend, so a second run the same day does not get a new budget). Listings that appeared or changed
   since a search was saved go first, then the backlog, one batch per search in turn. Past the cap it stops (one call
   can take the total just over it) and the rest waits for the next day.
3. Writes every search's current matches.

Needs AZURE_STORAGE_CONNECTION_STRING, and ANTHROPIC_API_KEY when there is something to judge. --dry-run reads the same
data and prints what a run would do: no model call, nothing written.

THE LOG MAY BE PUBLIC (GitHub Actions): counts only. No search name, prompt, user id, MLS number or exception message.

Exit code 1 when a search or the run failed; 0 otherwise, including a stop at the cap.
"""
import argparse
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

from redfin import config
from redfin.saved import judge as judges
from redfin.saved import run as runs
from redfin.saved.store import SavedStore, azure_get_table
from redfin.search import llm

CAP_ENV = "SAVED_SEARCH_DAILY_USD"
DEFAULT_CAP_USD = 0.25
ADMIN_ID = "admin"            # app/accounts.py: the admin account has no row in the users table


class DayLedger(llm.Ledger):
    """The ledger of the day: starts at what earlier runs of this Ottawa day spent, and saves the total after each call.
    `LLM.call` refuses once `total()` reaches the cap."""

    def __init__(self, store, day):
        super().__init__(path=None)
        self.store, self.day = store, day
        self.before = store.spent(day)

    @property
    def this_run(self):
        return super().total()

    def total(self):
        return round(self.before + super().total(), 6)

    def add(self, entry):
        super().add(entry)
        self.store.set_spent(self.day, self.total())


def ottawa_day():
    return datetime.now(ZoneInfo("America/Toronto")).date().isoformat()


def daily_cap(value=None):
    """The cap in dollars; ValueError for anything that is not a number >= 0, so a typo never spends."""
    value = value if value is not None else (os.getenv(CAP_ENV) or "").strip() or DEFAULT_CAP_USD
    cap = float(value)
    if not 0 <= cap < float("inf"):
        raise ValueError(f"{CAP_ENV} must be a number of dollars, 0 or more")
    return cap


def load_corpus():
    """The homes for sale only: the sales files the chat also loads are not needed here."""
    from redfin.search import data
    from redfin.storage import azure_store
    return data.build_corpus({key: azure_store.read_parquet(blob) for key, blob in data.BLOBS.items()})


def purge_orphans(store, searches, dry_run=False):
    """Removes the searches of accounts that no longer exist (an account deleted while its search was being written).
    Does nothing when the users table comes back empty: that is a failed read, not an app without users."""
    users = store.user_ids()
    if not users:
        return searches, 0
    orphans = [s for s in searches if s["user_id"] != ADMIN_ID and s["user_id"] not in users]
    if not dry_run:
        for search in orphans:
            store.delete_search(search["user_id"], search["id"])
    gone = {s["id"] for s in orphans}
    return [s for s in searches if s["id"] not in gone], len(orphans)


def _rounds(plans, which):
    """(plan, batch) one batch per search in turn, so one broad search does not take the whole budget."""
    queues = [(p, runs.batches(getattr(p, which))) for p in plans]
    for turn in range(max((len(q) for _, q in queues), default=0)):
        for plan, queue in queues:
            if turn < len(queue):
                yield plan, queue[turn]


def run(store, corpus_loader, model_factory, dry_run=False, log=print):
    """One run over every search. `model_factory()` gives the llm.LLM (only called when there is something to judge).
    Returns the report (counts only)."""
    report = {"searches": 0, "orphans": 0, "as_of": None, "to_judge": 0, "judged": 0, "calls": 0, "bad_answers": 0,
              "budget_stop": False, "pending": 0, "matches": 0, "new": 0, "errors": 0}
    searches = store.all_searches()
    if searches:
        searches, report["orphans"] = purge_orphans(store, searches, dry_run)
    report["searches"] = len(searches)
    if not searches:
        log("saved searches: none")
        return report

    corpus = corpus_loader()
    report["as_of"] = corpus.as_of
    plans = []
    for number, search in enumerate(searches, 1):
        try:
            plans.append(runs.plan(store, corpus, search))
        except Exception as exc:
            report["errors"] += 1
            log(f"saved search {number} of {len(searches)}: could not be planned ({type(exc).__name__})")
    report["to_judge"] = sum(len(p.fresh) + len(p.backlog) for p in plans)
    if dry_run:
        report["calls"] = sum(len(runs.batches(p.fresh)) + len(runs.batches(p.backlog)) for p in plans)
        report["matches"] = sum(len(p.order) for p in plans if p.state is None)
        return report

    model, stopped, broken = None, False, set()
    if report["to_judge"]:
        try:
            model = model_factory()
        except Exception as exc:
            report["errors"] += 1
            log(f"no model client ({type(exc).__name__}): the matches are updated without new verdicts")
    for which in ("fresh", "backlog"):
        if model is None or stopped:
            break
        for plan, batch in _rounds(plans, which):
            if plan.search["id"] in broken:
                continue
            try:
                runs.judge_batch(store, corpus, plan, batch, model)
                report["judged"] += len(batch)
                report["calls"] += 1
            except llm.BudgetExceeded:
                stopped = report["budget_stop"] = True
                log("the day's cap is reached: the rest waits for the next run")
                break
            except llm.ModelOutputError:
                report["calls"] += 1
                report["bad_answers"] += 1
            except Exception as exc:
                broken.add(plan.search["id"])
                report["errors"] += 1
                log(f"a batch of {len(batch)} listings failed ({type(exc).__name__})")

    for plan in plans:
        try:
            current = runs.commit(store, corpus, plan)
        except Exception as exc:
            report["errors"] += 1
            log(f"a search's matches could not be written ({type(exc).__name__})")
            continue
        if current is not None:
            report["matches"] += current["matched"]
            report["new"] += current["new_count"]
            report["pending"] += current["pending"]
    return report


def summary(report, cap, spent_run=0.0, spent_day=0.0, dry_run=False):
    lines = [f"searches            {report['searches']}",
             f"snapshot as of      {report['as_of'] or '-'}",
             f"listings to judge   {report['to_judge']}"]
    if dry_run:
        calls = report["calls"]
        lines += [f"model calls needed  {calls} (batches of up to {judges.BATCH})",
                  "dry run: no model call, nothing written"]
    else:
        lines += [f"listings judged     {report['judged']} in {report['calls']} calls"
                  f" ({report['bad_answers']} unusable answers)",
                  f"cost of this run    ${spent_run:.4f}",
                  f"spent today         ${spent_day:.4f} of ${cap:.2f}" + (" (stopped)" if report["budget_stop"] else ""),
                  f"still to judge      {report['pending']}",
                  f"matches             {report['matches']} ({report['new']} new)",
                  f"orphans removed     {report['orphans']}"]
    lines.append(f"errors              {report['errors']}")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m redfin.saved.daily", description="Run every saved search.")
    parser.add_argument("--dry-run", action="store_true", help="say what would be judged; no model call, no write")
    parser.add_argument("--max-usd", type=float, help=f"the day's cap (default: {CAP_ENV} or {DEFAULT_CAP_USD})")
    args = parser.parse_args(argv)
    try:
        cap = daily_cap(args.max_usd)
        if not config.AZURE_CONN_STR:
            print("AZURE_STORAGE_CONNECTION_STRING is not set")
            return 1
        store = SavedStore(azure_get_table(config.AZURE_CONN_STR))
        ledger = DayLedger(store, ottawa_day())

        def model_factory():
            if not os.getenv("ANTHROPIC_API_KEY"):
                raise RuntimeError("ANTHROPIC_API_KEY is not set")
            return llm.LLM(llm.make_client(), ledger=ledger, budget_usd=cap, run_id="saved-daily")

        report = run(store, load_corpus, model_factory, dry_run=args.dry_run)
        text = summary(report, cap, ledger.this_run, ledger.total(), args.dry_run)
    except Exception as exc:          # no traceback: its message could carry the account's address or a search's text
        print(f"saved searches: the run failed ({type(exc).__name__})")
        return 1
    print(text)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
            handle.write(f"### Saved searches\n```\n{text}\n```\n")
    return 1 if report["errors"] else 0


if __name__ == "__main__":
    sys.exit(main())
