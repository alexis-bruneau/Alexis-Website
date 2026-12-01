"""Applies the listing chat's retention (D44, docs/CHAT_TELEMETRY.md) to the tables of AZURE_STORAGE_CONNECTION_STRING
(environment or .env):
    chatcontent   deleted after 30 days, or 180 days when the turn has feedback
    chatturns     deleted after 365 days
    chatfeedback  deleted after 365 days

    python scripts/chat_purge.py --dry-run     # count only
    python scripts/chat_purge.py               # delete

Meant to run once a day (proposed: a last step of the daily run, see docs/CHAT_TELEMETRY.md).
"""
import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import chat_telemetry as telemetry  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--dry-run", action="store_true", help="only count what would be deleted")
    args = parser.parse_args(argv)
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass
    if not telemetry._conn_str():
        sys.exit("AZURE_STORAGE_CONNECTION_STRING is not set (environment or .env).")

    today = datetime.now(timezone.utc).date()
    # Only rows that could be due are read: content before the 30-day line, turns before the 365-day line.
    content_cut = (today - timedelta(days=telemetry.CONTENT_KEEP_DAYS)).isoformat()
    turn_cut = (today - timedelta(days=telemetry.TURN_KEEP_DAYS)).isoformat()
    plan = telemetry.purge_plan(turn_keys=telemetry.keys_before(telemetry.TURNS_TABLE, turn_cut),
                                content_keys=telemetry.keys_before(telemetry.CONTENT_TABLE, content_cut),
                                feedback_keys=telemetry.all_keys(telemetry.FEEDBACK_TABLE), today=today)
    for table, keys in plan.items():
        print(f"{table}: {len(keys)} rows due")
    if args.dry_run:
        print("Dry run: nothing deleted.")
        return
    for table, keys in plan.items():
        if keys:
            print(f"{table}: deleted {telemetry.delete_keys(table, keys)}")


if __name__ == "__main__":
    main()
