"""Offline D01 regression tests. Run from the repository root with requirements-dashboard.txt."""
from dataclasses import replace
from datetime import date
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "dashboard")]
from grr.serving.reader import FixtureReader, Selection, episodes, rank, status
from charts import heatmap


class FixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.reader = FixtureReader()
        cls.query = Selection(cls.reader.metadata["release"], date(2024, 3, 1),
                              date(2024, 3, 31), "fixture_core")
        cls.data = cls.reader.read(cls.query)

    def test_release_and_bounds(self):
        for changes in (dict(release="other"), dict(variant="gkg"), dict(start=date(2025, 1, 1))):
            with self.assertRaises(ValueError):
                self.reader.read(replace(self.query, **changes))
        self.assertEqual(self.reader.metadata["mode"], "fixture")

    def test_march_and_match(self):
        port, choke = self.data["ranking"]
        self.assertEqual((port["rank"], choke["rank"], choke["score"]), (1, None, None))
        self.assertEqual((port["observed_cells"], choke["observed_cells"]), (41, 1))
        self.assertEqual(choke["state"], "Low support")
        rows = self.data["series"]["fixture:port"]
        self.assertAlmostEqual(rows[14]["score"], 95)
        self.assertEqual(rows[24]["traffic"], 0)
        self.assertEqual(rows[26]["label"]["qualifying"], True)
        alert, = self.data["alerts"]
        self.assertEqual(alert["alert_available_at"][:16], "2024-03-16T00:15")
        self.assertEqual(alert["match"]["lead_days"], 11)
        self.assertEqual(self.data["disruptions"][0]["confirmation"], "2024-03-29")
        day = date(2024, 3, 15)
        before = self.reader.read(replace(self.query, start=day, end=day))
        self.assertEqual(before["alerts"], [])
        self.assertAlmostEqual(before["ranking"][0]["delta"], 75)

    def test_year_window(self):
        data = self.reader.read(replace(self.query, start=date(2024, 1, 1), end=date(2024, 12, 31)))
        self.assertEqual(len(data["series"]["fixture:port"]), 366)
        self.assertEqual(len(data["alerts"]), 1)
        self.assertEqual(len(data["disruptions"]), 1)

    def test_episode_across_ticks(self):
        alert, = self.data["alerts"]
        first = dict(alert, closed=None)
        self.assertEqual(episodes([first, first, alert]), [alert])

    def test_empty_and_missing_traffic(self):
        self.assertFalse(self.reader.read(replace(self.query, kind="chokepoint", eligible_only=True))["assets"])
        day = date(2024, 7, 3)
        data = self.reader.read(replace(self.query, start=day, end=day))
        self.assertIsNone(data["series"]["fixture:port"][0]["traffic"])

    def test_equal_and_unknown(self):
        rows = [dict(asset_id=k, score=s) for k, s in (("c", None), ("b", 0), ("a", 0))]
        self.assertEqual([(x["asset_id"], x["rank"]) for x in rank(rows)],
                         [("a", 1), ("b", 2), ("c", None)])

    def test_stale_missing_provisional(self):
        row = self.data["ranking"][0]
        self.assertEqual(status(dict(row, source_available_at="2024-03-30T22:00:00Z"), self.query.end), "Stale")
        self.assertEqual(status(dict(row, score=None), self.query.end), "Missing")
        self.assertEqual(status(dict(row, grain="intraday"), self.query.end), "Provisional")

    def test_geometry_and_fallback(self):
        aid = "fixture:choke"
        asset, cells = self.data["assets"][aid], self.data["maps"][aid]
        self.assertEqual(heatmap(asset, cells).count("<polygon"), 53)
        self.assertEqual(sum(c["score"] is None for c in cells), 52)
        self.assertIsNone(heatmap(asset, [dict(cells[0], boundary=None)]))

    def test_independent_b08_examples(self):
        rows = self.reader.drivers(self.query.release, "gkg")
        self.assertEqual(len(rows), 4)
        for r in rows:
            self.assertFalse(r["alerts_enabled"])
            self.assertEqual(len(r["drivers"]), 5)
            if r["region_id"] == "DE":
                self.assertIsNone(r["score"])
            else:
                self.assertAlmostEqual(r["u"], sum(d["contribution_to_u"] for d in r["drivers"]))


class DashboardTests(unittest.TestCase):
    def test_views_and_interactions(self):
        app = AppTest.from_file(str(ROOT / "dashboard/app.py"), default_timeout=60).run()

        def check(text):
            self.assertFalse(app.exception)
            body = " ".join(e.proto.body for e in app.get("html"))
            self.assertIn("SYNTHETIC FIXTURE", body)
            self.assertIn(text, body)

        def view(name):
            app.get("segmented_control")[0].select(name).run()

        check("11 days")
        view("H3 heatmap")
        check("Local H3 cell scores")
        with patch("charts.heatmap", return_value=None):
            app.run()
            self.assertIn("Geometry unavailable", app.warning[0].value)
            self.assertEqual(len(app.dataframe[0].value), 41)
        view("Asset ranking")
        check("Unranked")
        app.button(key="go_fixture:choke").click().run()
        check("Pacific dateline · Daily trend")
        self.assertTrue(app.warning)
        view("Drivers")
        check("Pre-sigmoid contributions")
        app.selectbox[1].select("gkg").run()
        self.assertEqual(len(app.dataframe[0].value), 5)
        app.selectbox[0].select("DE").run()
        self.assertIn("Missing P", app.warning[0].value)
        view("Alert feed")
        check("11 days before")
        app.button[0].click().run()
        check("Baltimore area · Daily trend")
        app.date_input[0].set_value((date(2024, 7, 3), date(2024, 7, 3))).run()
        self.assertTrue(app.warning)
        view("Alert feed")
        self.assertIn("No alerts", app.info[0].value)
        app.selectbox[0].select("chokepoint").run()
        app.toggle[0].set_value(True).run()
        self.assertIn("No assets", app.info[0].value)
        self.assertFalse(app.exception)
