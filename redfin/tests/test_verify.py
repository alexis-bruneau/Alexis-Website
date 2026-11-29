"""Tests for redfin.run.verify (is silver as new as bronze and the census?) and the pending-page helper it shares with
transform.sold. Pure functions only: no Azure. Run:  python -m pytest redfin"""
import unittest

import pandas as pd

from redfin.run import verify
from redfin.transform import sold


def page(day, name):
    return (day, name, f"bronze/{day}/{name}.html.gz")


class PendingEntriesTest(unittest.TestCase):
    def test_done_keys_and_pending_entries_match_on_the_listing_name(self):
        existing = {"2026-10": pd.DataFrame({"property_id": ["1", "2"], "MLS": ["X1", None]})}
        done = sold.done_keys(existing)
        self.assertEqual(done, {("1", "X1"), ("2", None)})
        entries = [page("2026-11-21", "X1"), page("2026-11-21", "P2"), page("2026-11-21", "X3")]
        self.assertEqual([e[1] for e in sold.pending_entries(entries, done)], ["X3"])

    def test_nothing_done_everything_pending(self):
        entries = [page("2026-11-21", "X1")]
        self.assertEqual(sold.pending_entries(entries, set()), entries)


class SoldReportTest(unittest.TestCase):
    def test_fresh_when_the_newest_day_is_in_silver(self):
        entries = [page("2026-11-20", "A"), page("2026-11-21", "B"), page("2026-11-21", "C")]
        r = verify.sold_report(entries, pending=[])
        self.assertEqual((r["newest_day"], r["pages"], r["pending_newest"], r["fresh"]), ("2026-11-21", 2, 0, True))

    def test_stale_when_a_fetch_was_not_transformed(self):
        entries = [page("2026-11-21", f"X{i}") for i in range(150)]
        r = verify.sold_report(entries, pending=entries)
        self.assertEqual((r["pending_newest"], r["fresh"]), (150, False))

    def test_a_few_unreadable_pages_are_tolerated(self):
        entries = [page("2026-11-21", f"X{i}") for i in range(150)]
        self.assertTrue(verify.sold_report(entries, pending=entries[:7])["fresh"])    # 5% of 150 = 8
        self.assertFalse(verify.sold_report(entries, pending=entries[:9])["fresh"])
        small = entries[:20]
        self.assertTrue(verify.sold_report(small, pending=small[:3])["fresh"])        # at least 3 pages
        self.assertFalse(verify.sold_report(small, pending=small[:4])["fresh"])

    def test_old_leftovers_do_not_make_it_stale(self):
        entries = [page("2026-03-01", "OLD"), page("2026-11-21", "NEW")]
        r = verify.sold_report(entries, pending=[entries[0]])
        self.assertEqual((r["pending_total"], r["pending_newest"], r["fresh"]), (1, 0, True))

    def test_empty_bronze(self):
        self.assertTrue(verify.sold_report([], [])["fresh"])


class ActiveReportTest(unittest.TestCase):
    def test_fresh_when_the_snapshot_is_as_of_the_latest_census(self):
        self.assertTrue(verify.active_report("2026-11-21", "2026-11-21", 200)["fresh"])

    def test_stale_when_the_snapshot_is_older_than_the_census(self):
        r = verify.active_report("2026-11-21", "2026-10-18", 50)
        self.assertFalse(r["fresh"])
        self.assertEqual(r["as_of"], "2026-10-18")

    def test_stale_when_there_is_no_snapshot_or_no_census_or_no_rows(self):
        self.assertFalse(verify.active_report("2026-11-21", None, 0)["fresh"])
        self.assertFalse(verify.active_report(None, "2026-11-21", 10)["fresh"])
        self.assertFalse(verify.active_report("2026-11-21", "2026-11-21", 0)["fresh"])


class LocationReportTest(unittest.TestCase):
    """Every active listing should have a row in silver/property_location.parquet (transform.details --incremental)."""

    @staticmethod
    def location(ids, walk=50.0, transit=40.0):
        return pd.DataFrame({"property_id": ids, "walk_score": [walk] * len(ids), "transit_score": [transit] * len(ids)})

    def test_fresh_when_almost_every_active_listing_has_a_row(self):
        active = [str(i) for i in range(100)]
        r = verify.location_report(active, self.location(active[:96] + ["999"]))
        self.assertEqual((r["active"], r["covered"], r["share"], r["fresh"]), (100, 96, 96.0, True))

    def test_stale_when_new_homes_got_no_row(self):
        active = [str(i) for i in range(100)]
        r = verify.location_report(active, self.location(active[:90]))
        self.assertEqual((r["covered"], r["fresh"]), (90, False))

    def test_ids_match_whether_stored_as_text_or_numbers(self):
        r = verify.location_report([1, 2, 3], self.location(["1", "2", "3"]))
        self.assertEqual((r["covered"], r["fresh"]), (3, True))

    def test_stale_when_the_scores_vanish(self):
        active = [str(i) for i in range(100)]
        r = verify.location_report(active, self.location(active, walk=None))
        self.assertFalse(r["fresh"])
        self.assertEqual(r["low"], {"walk_score": 0.0})

    def test_stale_when_the_table_is_missing_or_empty(self):
        self.assertFalse(verify.location_report(["1"], None)["fresh"])
        self.assertFalse(verify.location_report(["1"], pd.DataFrame())["fresh"])

    def test_no_active_listings_is_left_to_the_active_check(self):
        r = verify.location_report([], None)
        self.assertEqual((r["active"], r["fresh"]), (0, True))


class CheckDetailsTest(unittest.TestCase):
    """A missing detail table: both are written by the daily run (D32), so both are stale, each with its own fix."""

    def run_check(self, kind):
        import contextlib
        import io
        from unittest import mock
        out = io.StringIO()
        with mock.patch.object(verify, "_exists", return_value=False), mock.patch.object(verify.runstats, "report"), \
                contextlib.redirect_stdout(out):
            fresh = verify.check_details(kind, f"silver/{kind}.parquet", required=True)
        return fresh, out.getvalue()

    def test_a_missing_sold_table_is_stale_and_points_to_transform_details(self):
        fresh, out = self.run_check("sold")
        self.assertFalse(fresh)
        self.assertIn("python -m redfin.transform.details --out-prefix silver", out)

    def test_a_missing_active_table_points_to_transform_active(self):
        fresh, out = self.run_check("active")
        self.assertFalse(fresh)
        self.assertIn("python -m redfin.transform.active", out)


if __name__ == "__main__":
    unittest.main()
