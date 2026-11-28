"""Tests for redfin.transform.details (D32) and the detail tables of transform.active. Offline: no Azure, no network.

The page below is SYNTHETIC: hand-made values and a fake address, built with the same embedded structure as a real
redfin.ca detail page (`root.__reactServerState.InitialContext = {...}`, whose dataCache maps an API path with its query
string to a response text prefixed with `{}&&`). No real listing content is in this repo. Run:  python -m pytest redfin"""
import io
import json
import unittest
from unittest import mock

import pandas as pd

from redfin.run import verify
from redfin.storage import azure_store as store
from redfin.transform import active, details

BTF = "/stingray/api/v1/home/details/belowTheFold"


def entry(ref, values, label=None):
    e = {"referenceName": ref, "accessLevel": 1, "displayLevel": 1, "amenityValues": values}
    if label:
        e["amenityName"] = label
    return e


AMENITIES = {"superGroups": [
    {"titleString": "Parking", "amenityGroups": [{"groupTitle": "Parking/Garage Information", "amenityEntries": [
        entry("PARKING_TOTAL", ["2"], "# of Parking Spaces Total"),
        entry("COVERED_SPACES", ["1"], "# of Covered Spaces"),
        entry("GARAGE_YN", ["Has Garage"]),
        entry("PARKING_FEATURES", ["Attached", "Garage Door Opener"], "Parking Features")]}]},
    {"titleString": "Interior", "amenityGroups": [
        {"groupTitle": "Virtual Tour", "amenityEntries": [
            entry("VIRTUAL_TOUR_URLBRANDED", ["<a href='https://tour.example.test/1'>Branded Virtual Tour</a>"])]},
        {"groupTitle": "Heating & Cooling", "amenityEntries": [
            entry("HEATING", ["Natural Gas", "Forced Air"], "Heating"), entry("COOLING", ["Central Air"], "Cooling")]},
        {"groupTitle": "Room Information", "amenityEntries": [
            entry("BASEMENT_YN", ["Has Basement"]), entry("BASEMENT", ["Full", "Finished"], "Basement Details"),
            entry("FIREPLACE_YN", ["Has Fireplace"])]}]},
    {"titleString": "Exterior", "amenityGroups": [
        {"groupTitle": "Building Information", "amenityEntries": [
            entry("STORIES_TOTAL", ["2"], "# of Stories Total"),
            entry("CONSTRUCTION_MATERIALS", ["Brick", "Vinyl Siding"], "Construction Materials"),
            entry("DIRECTION_FACES", ["South"], "Direction Faces")]},
        {"groupTitle": "Lot Information", "amenityEntries": [
            entry("LOT_SIZE_DIMENSIONS", ["40.0 x 100.0"], "Lot Size Dimensions"),
            entry("POOL_FEATURES", ["None"], "Pool Features")]},
        {"groupTitle": "Property Information", "amenityEntries": [
            entry("RAW_MLS_PROPERTY_SUB_TYPE", ["Detached"], "Raw Mls Property Sub Type"),
            entry("BUILDER_NAME", ["Example &amp; Sons"], "Builder Name")]}]},
    {"titleString": "Financial", "amenityGroups": [{"groupTitle": "Tax Information", "amenityEntries": [
        entry("TAX_ANNUAL_AMOUNT", ["$4,321.50"], "Tax Annual Amount")]}]},
    {"titleString": "Other", "amenityGroups": [{"groupTitle": "Listing Information", "amenityEntries": [
        entry("LIST_AGENT_FULL_NAME", ["Pat Example"], "Listing Agent"),
        entry("MORE_INFORMATION_LINK", ["https://listing.example.test/1"], "MoreInformationLink")]}]},
    {"titleString": "Public facts", "amenityGroups": [{"amenityEntries": [
        {"amenityName": "Year Built", "amenityValues": ["�"]}]}]},
]}

PAYLOADS = {
    BTF: {"amenitiesInfo": AMENITIES,
          "publicRecordsInfo": {"latestListingInfo": {"beds": 3, "baths": 2.0, "numStories": 2.0, "lotSqFt": 4000}}},
    "/stingray/api/home/details/initialInfo": {"propertyId": 999001, "latLong": {"latitude": 45.0, "longitude": -75.0}},
    "/stingray/api/home/details/mainHouseInfoPanelInfo": {"mainHouseInfo": {
        "marketingRemarks": [{"marketingRemark": "A synthetic   home with a sunny yard.", "displayLevel": 1}]}},
    "/stingray/api/home/details/aroundThisHomeSectionInfo": {
        "walkScoreData": {"walkScore": {"value": 70.0}, "transitScore": {"value": 50.0}},   # no bikeScore
        "transitData": {"stops": [
            {"latitude": 45.0, "longitude": -75.005, "stopName": "EXAMPLE / FIRST",
             "routes": [{"routeCategory": "Bus", "shortName": "9"}]},
            {"latitude": 45.008, "longitude": -75.0, "stopName": "EXAMPLE STATION",
             "routes": [{"routeCategory": "Rail", "shortName": "1"}]},
            {"latitude": 45.05, "longitude": -75.0, "stopName": "FAR AWAY", "routes": [{"routeCategory": "Bus"}]}]},
        "pointOfInterestList": [
            {"name": "Grocer A", "distance": 0.5, "categories": [{"redfinCategory": 7}]},
            {"name": "Grocer B", "distance": 0.25, "categories": [{"redfinCategory": 7}, {"redfinCategory": 2}]},
            {"name": "Cafe", "distance": 0.1, "categories": [{"redfinCategory": 2}]}]},
    "/stingray/api/v1/home/details/belowTheFold/schoolsAndDistrictsInfo": {"servingThisHomeSchools": [
        {"name": "Example Public School", "gradeRanges": "JK-6", "distanceInMiles": "1.0", "elementary": True,
         "institutionType": "Public"}]},
    "/stingray/api/v1/home/details/belowTheFold/homeHighlightTagsInfo": ["PRIVATE BACKYARD", "CLOSE TO PARKS"],
    "/stingray/api/home/details/aiSummary": {"aiSummary": "Machine summary."},
    "/stingray/api/v1/home/details/belowTheFold/aiPropertyDetailsInfo": {"content": "{\"Interior\": {}}"},
    "/stingray/corvair/v2/userData": {"userId": "should-never-be-read"},
}


def page(payloads=PAYLOADS, prefix=True, extra_cache=None):
    """A synthetic detail page around the given payloads."""
    cache = {}
    for i, (path, payload) in enumerate(payloads.items()):
        text = json.dumps({"version": 1, "errorMessage": "Success", "resultCode": 0, "payload": payload})
        cache[f"{path}?propertyId=999001&n={i}"] = {"url": path, "loaded": True, "res": {"text": ("{}&&" if prefix else "") + text}}
    cache.update(extra_cache or {})
    ctx = {"ReactServerAgent.cache": {"dataCache": cache}, "deviceType": "desktop"}
    return ("<html><head><title>12 Example Lane</title></head><body><script>root.__reactServerState.InitialContext = "
            + json.dumps(ctx) + ";\nroot.__reactServerState.Config = {\"env\": \"test\"};</script></body></html>")


CENSUS_HOME = {"propertyId": 999001, "mlsId": {"value": "Z0000001"}, "listingRemarks": "A synthetic home with a su",
               "keyFacts": [{"description": "Large deck", "rank": 1}, {"description": "Garage", "rank": 0}],
               "listingTags": ["LARGE DECK"], "skParkingSpaces": 5, "stories": 3.0,
               "openHouseStart": 1795978800000, "openHouseEnd": 1795986000000, "openHouseEventName": "Open House",
               "hasVirtualTour": True, "hasVideoTour": False, "has3DTour": False}


class PayloadTest(unittest.TestCase):
    def test_paths_lose_their_query_string_and_the_prefix_is_stripped(self):
        p = details.page_payloads(page())
        self.assertIn(BTF, p)
        self.assertEqual(p["/stingray/api/home/details/initialInfo"]["propertyId"], 999001)

    def test_text_without_the_prefix_also_decodes(self):
        self.assertIn(BTF, details.page_payloads(page(prefix=False)))

    def test_bad_entries_are_skipped_and_the_first_of_a_path_wins(self):
        extra = {"/broken?x=1": {"res": {"text": "{}&&{not json"}}, "/empty?x=1": {"res": {}},
                 f"{BTF}?again=1": {"res": {"text": "{}&&" + json.dumps({"payload": {"amenitiesInfo": {}}})}}}
        p = details.page_payloads(page(extra_cache=extra))
        self.assertNotIn("/broken", p)
        self.assertNotIn("/empty", p)
        self.assertTrue(p[BTF]["amenitiesInfo"]["superGroups"])   # the first entry, not the later empty one

    def test_page_without_the_embedded_cache(self):
        self.assertEqual(details.page_payloads("<html>nothing</html>"), {})
        self.assertEqual(details.page_payloads("root.__reactServerState.InitialContext = {broken"), {})

    def test_missing_payloads_give_empty_sections(self):
        s = details.extract(page(payloads={}))
        self.assertEqual(s["amenities"], [])
        self.assertIsNone(s["remarks"])
        self.assertEqual(s["scores"], {"walk": None, "transit": None, "bike": None})
        row = details.features_row(s)
        self.assertTrue(all(v is None for v in row.values()), row)
        self.assertTrue(all(v is None for k, v in details.location_row(s).items() if k != "schools"))

    def test_old_pages_keep_amenities_and_schools_in_the_unversioned_below_the_fold(self):
        old = {"/stingray/api/home/details/belowTheFold": {
            "amenitiesInfo": AMENITIES, "schoolsAndDistrictsInfo": PAYLOADS[
                "/stingray/api/v1/home/details/belowTheFold/schoolsAndDistrictsInfo"]}}
        s = details.extract(page(payloads=old))
        self.assertEqual(details.features_row(s)["sub_type"], "Detached")
        self.assertEqual(s["schools"][0]["name"], "Example Public School")


class ExtractTest(unittest.TestCase):
    def setUp(self):
        self.s = details.extract(page())

    def test_never_stored_entries_are_dropped(self):
        refs = {a["ref"] for a in self.s["amenities"]}
        self.assertFalse({"VIRTUAL_TOUR_URLBRANDED", "LIST_AGENT_FULL_NAME", "MORE_INFORMATION_LINK"} & refs)
        self.assertNotIn("Year Built", {a["label"] for a in self.s["amenities"]})   # public facts block (masked)
        flat = json.dumps(details.attribute_rows(self.s))
        for word in ("http", "<a", "Pat Example", "should-never-be-read"):
            self.assertNotIn(word, flat)

    def test_html_entities_are_decoded_and_flags_keep_their_code_as_label(self):
        by_ref = {a["ref"]: a for a in self.s["amenities"]}
        self.assertEqual(by_ref["BUILDER_NAME"]["values"], ["Example & Sons"])
        self.assertEqual(by_ref["GARAGE_YN"]["label"], "GARAGE_YN")

    def test_text_and_machine_written_fields(self):
        self.assertEqual(self.s["remarks"], "A synthetic home with a sunny yard.")
        self.assertEqual(self.s["highlight_tags"], ["PRIVATE BACKYARD", "CLOSE TO PARKS"])
        self.assertEqual(self.s["ai_summary"], "Machine summary.")
        self.assertEqual(json.loads(self.s["ai_details"]), {"Interior": {}})
        self.assertEqual(details.MACHINE_WRITTEN, ("ai_summary", "ai_details"))

    def test_features(self):
        f = details.features_row(self.s)
        self.assertEqual((f["tax_annual"], f["tax_annual_raw"]), (4321.5, "$4,321.50"))
        self.assertEqual((f["parking_total"], f["covered_spaces"], f["has_garage"]), (2.0, 1.0, True))
        self.assertEqual((f["basement_raw"], f["basement_finished"], f["has_basement"]), ("Full; Finished", True, True))
        self.assertEqual((f["heating"], f["cooling"]), ("Natural Gas; Forced Air", "Central Air"))
        self.assertEqual((f["has_fireplace"], f["fireplaces"]), (True, None))   # a flag is not a count
        self.assertIs(f["pool"], False)
        self.assertEqual((f["lot_width_ft"], f["lot_depth_ft"], f["lot_area_sqft"], f["lot_area_source"]),
                         (40.0, 100.0, 4000.0, "dimensions"))
        self.assertIsNone(f["assoc_fee"])
        self.assertEqual((f["stories"], f["stories_source"]), (2.0, "page"))

    def test_location(self):
        loc = details.location_row(self.s)
        self.assertEqual((loc["walk_score"], loc["transit_score"], loc["bike_score"]), (70.0, 50.0, None))
        self.assertAlmostEqual(loc["nearest_rail_km"], 0.890, delta=0.002)       # 0.008 degrees of latitude
        self.assertAlmostEqual(loc["nearest_grocery_km"], 0.25 * 1.609344, places=3)   # miles -> km
        self.assertIsNone(loc["nearest_park_km"])                                # not in the capped list
        self.assertEqual(loc["transit_stop_count_1km"], 2)                       # the far stop is 5.6 km away
        self.assertEqual(loc["schools"], [{"name": "Example Public School", "grades": "JK-6", "km": 1.609,
                                           "level": "elementary", "type": "Public"}])


class ParsingTest(unittest.TestCase):
    def test_numbers_and_money(self):
        self.assertEqual(details.parse_number("$3,918.05"), 3918.05)
        self.assertEqual(details.parse_number("2"), 2.0)
        self.assertEqual(details.parse_number("0.248"), 0.248)
        for raw in (None, "", "Yes", "2 spaces", "1-2"):
            self.assertIsNone(details.parse_number(raw), raw)

    def test_dimensions(self):
        self.assertEqual(details.parse_dims("50.0 x 100.0"), (50.0, 100.0))
        self.assertEqual(details.parse_dims("50 X 100"), (50.0, 100.0))
        for raw in (None, "29.2 x 0.0", "irregular", "50 x 100 x 20"):
            self.assertIsNone(details.parse_dims(raw), raw)

    def test_basement(self):
        cases = {("Finished",): True, ("Full", "Finished"): True, ("Fully Finished",): True,
                 ("Unfinished",): False, ("Full", "Unfinished"): False, ("None",): False,
                 ("Partially Finished",): None, ("Full",): None, ("Partial",): None, (): None}
        for values, want in cases.items():
            self.assertIs(details.basement_finished(list(values)), want, values)

    def test_lot_units(self):
        area = details.lot_area
        self.assertEqual(area("Square Feet", "5,780", None, None, None), (5780.0, "area"))
        self.assertEqual(area("Acres", "0.5", None, None, None), (21780.0, "area"))
        self.assertEqual(area("Square Meters", "100", None, None, None), (1076.4, "area"))
        self.assertEqual(area(None, "100", None, None, None), (None, None))            # no unit: not guessed
        self.assertEqual(area(None, None, "0.25", None, None), (10890.0, "acres"))
        self.assertEqual(area(None, None, None, None, 3000), (3000.0, "listing_info"))
        self.assertEqual(area("Square Meters", None, None, None, 3000), (None, None))  # lotSqFt ignores the unit
        self.assertEqual(details.lot_dims_ft("40 x 100", None), (40.0, 100.0))
        self.assertEqual(details.lot_dims_ft("40 x 100", "Acres"), (40.0, 100.0))
        self.assertEqual(details.lot_dims_ft("40 x 100", "Square Meters"), (None, None))
        self.assertEqual(details.lot_dims_ft("40 x 100", "Hectares"), (None, None))

    def test_pool(self):
        self.assertIs(details.pool_flag(["None"]), False)
        self.assertIs(details.pool_flag(["In Ground"]), True)
        self.assertIsNone(details.pool_flag(["Community"]))
        self.assertIsNone(details.pool_flag([]))


class CensusAndPrecedenceTest(unittest.TestCase):
    def test_census_extras(self):
        row = details.census_extras_row(CENSUS_HOME)
        self.assertEqual(row["key_facts"], ["Garage", "Large deck"])   # by rank
        self.assertEqual((row["parking_spaces"], row["stories"]), (5.0, 3.0))
        self.assertEqual(row["open_house_start"], "2026-11-29T19:00:00+00:00")
        self.assertEqual((row["has_virtual_tour"], row["has_video_tour"], row["has_3d_tour"]), (True, False, False))
        empty = details.census_extras_row({})
        self.assertEqual((empty["key_facts"], empty["parking_spaces"], empty["open_house_start"]), ([], None, None))

    def test_detail_page_beats_census(self):
        f = details.features_row(details.extract(page()), CENSUS_HOME)
        self.assertEqual((f["parking_total"], f["parking_total_source"]), (2.0, "page"))
        self.assertEqual((f["stories"], f["stories_source"]), (2.0, "page"))
        t = details.text_row(details.extract(page()), CENSUS_HOME)
        self.assertEqual((t["description"], t["is_preview"]), ("A synthetic home with a sunny yard.", False))

    def test_census_fills_what_the_page_lacks(self):
        f = details.features_row(details.extract(page(payloads={})), CENSUS_HOME)
        self.assertEqual((f["parking_total"], f["parking_total_source"]), (5.0, "census"))
        self.assertEqual((f["stories"], f["stories_source"]), (3.0, "census"))
        t = details.text_row(details.extract(page(payloads={})), CENSUS_HOME)
        self.assertEqual((t["description"], t["is_preview"]), ("A synthetic home with a su", True))
        self.assertEqual(t["key_facts"], ["Garage", "Large deck"])


def active_inputs():
    listings = pd.DataFrame([{"mls": "Z0000001", "property_id": "999001", "page_day": "2026-11-27"}])
    sections = {"Z0000001": details.extract(page()), "Z0000002": details.extract(page())}   # Z2 was removed as sold
    homes = {"Z0000001": CENSUS_HOME, "Z0000003": {"propertyId": 999003, "listingRemarks": "Census only."}}
    return listings, sections, homes


class ActiveTablesTest(unittest.TestCase):
    def test_tables_and_names(self):
        tables = active.detail_tables(*active_inputs(), "2026-11-28")
        self.assertEqual(set(tables), set(active.DETAIL_BLOBS))
        for name in tables:
            self.assertTrue(name.startswith("active/"), name)
            self.assertFalse(name.endswith("listed_properties.parquet"), name)
        self.assertEqual(list(tables[active.FEATURES_BLOB]["mls"]), ["Z0000001"])   # removed rows get no details
        self.assertEqual(list(tables[active.CENSUS_EXTRAS_BLOB]["mls"]), ["Z0000001", "Z0000003"])   # every census home
        self.assertEqual(set(tables[active.FEATURES_BLOB]["as_of"]), {"2026-11-28"})
        attrs = tables[active.ATTRIBUTES_BLOB]
        self.assertEqual(attrs.loc[attrs["ref"] == "TAX_ANNUAL_AMOUNT", "value_num"].tolist(), [4321.5])
        self.assertEqual(attrs.loc[attrs["ref"] == "HEATING", "value_raw"].tolist(), ["Natural Gas", "Forced Air"])

    def test_same_rows_on_re_run_and_parquet_round_trip(self):
        first, second = (active.detail_tables(*active_inputs(), "2026-11-28") for _ in range(2))
        for name in first:
            buf = io.BytesIO()
            first[name].to_parquet(buf, index=False)
            again = pd.read_parquet(io.BytesIO(buf.getvalue()))
            self.assertEqual(len(again), len(first[name]))
            pd.testing.assert_frame_equal(first[name], second[name])


class SoldCommandTest(unittest.TestCase):
    """details.main against a fake store: what it writes, and that nothing goes to the images container."""

    def run_main(self, *argv):
        sold_html = page().replace("<title>", '<link rel="canonical" href="https://www.redfin.ca/on/ottawa/12-Example-Lane-K0A-0A0/home/999001"><title>')
        written = {}
        fakes = {
            "list_bronze": lambda: [("2026-11-27", "Z0000009", "bronze/2026-11-27/Z0000009.html.gz")],
            "list_active_pages_all": lambda: [("2026-11-28", "Z0000001", "bronze/active/2026-11-28/Z0000001.html.gz")],
            "read_bronze": lambda blob: sold_html,
            "bronze_url_metadata": lambda blob: "https://www.redfin.ca/on/ottawa/12-Example-Lane-K0A-0A0/home/999001",
            "write_parquet": lambda df, blob: written.__setitem__(blob, df.copy()),
            "images_container": mock.Mock(side_effect=AssertionError("images container touched")),
            "upload_image": mock.Mock(side_effect=AssertionError("image upload")),
        }
        with mock.patch.multiple(store, **fakes), mock.patch.object(details, "_exists", return_value=False):
            details.main(list(argv))
        return written

    def test_writes_only_the_two_tables_under_the_prefix(self):
        written = self.run_main("--out-prefix", "silver_v2", "--workers", "1")
        self.assertEqual(set(written), {"silver_v2/listing_features.parquet", "silver_v2/property_location.parquet"})
        for blob in written:
            self.assertFalse(blob.endswith("listed_properties.parquet"))
        feats = written["silver_v2/listing_features.parquet"]
        self.assertEqual(feats[["property_id", "bronze_day", "source"]].values.tolist(), [["999001", "2026-11-27", "sold_page"]])
        loc = written["silver_v2/property_location.parquet"]
        self.assertEqual(loc[["property_id", "page_kind", "page_day"]].values.tolist(), [["999001", "active", "2026-11-28"]])

    def test_same_rows_on_re_run(self):
        a, b = self.run_main("--workers", "1"), self.run_main("--workers", "1")
        for blob in a:
            pd.testing.assert_frame_equal(a[blob], b[blob])

    def test_refuses_an_images_prefix(self):
        with self.assertRaises(SystemExit):
            self.run_main("--out-prefix", "images")


class VerifyFillTest(unittest.TestCase):
    def frame(self, n, filled):
        return pd.DataFrame({c: [1.0] * filled + [None] * (n - filled) for c in verify.FILL_MIN["active"]})

    def test_healthy_fill_passes(self):
        self.assertTrue(verify.fill_report(self.frame(100, 80), verify.FILL_MIN["active"])["fresh"])

    def test_a_renamed_label_fails(self):
        df = self.frame(100, 80)
        df["tax_annual"] = None
        r = verify.fill_report(df, verify.FILL_MIN["active"])
        self.assertFalse(r["fresh"])
        self.assertEqual(r["low"], {"tax_annual": 0.0})

    def test_sold_is_judged_on_its_newest_month(self):
        df = pd.DataFrame({"bronze_day": ["2026-02-20"] * 3 + ["2026-11-27", "2026-11-28"], "tax_annual": [None] * 3 + [1.0, 2.0]})
        self.assertEqual(verify.newest_month(df)["tax_annual"].tolist(), [1.0, 2.0])

    def test_missing_column_fails_and_small_tables_are_not_judged(self):
        self.assertFalse(verify.fill_report(self.frame(100, 80).drop(columns="sub_type"), verify.FILL_MIN["active"])["fresh"])
        self.assertTrue(verify.fill_report(self.frame(10, 0), verify.FILL_MIN["active"])["fresh"])


if __name__ == "__main__":
    unittest.main()
