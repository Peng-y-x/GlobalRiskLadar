"""No database required for the release validation checks."""
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from grr.serving import publication as pub


class PublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as work:
            bundle = pub.export(work, "unit-test")
            manifest, tables = pub.verify(bundle)
            cls.meta = manifest["source"]
            cls.rows = {k: list(v.values()) for k, v in tables.items()}

    def test_duplicate(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            pub.checked(dict(self.rows, assets=self.rows["assets"] * 2), self.meta)

    def test_missing_day(self):
        exposures = [x for x in self.rows["exposure"] if x["day"] != "2024-03-25"]
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            pub.checked(dict(self.rows, exposure=exposures), self.meta)

    def test_unknown_asset(self):
        with self.assertRaisesRegex(ValueError, "Unknown asset"):
            pub.checked(dict(self.rows, traffic=[dict(self.rows["traffic"][0], asset_id="other")]), self.meta)

    def test_unknown_onset(self):
        with self.assertRaisesRegex(ValueError, "Orphan match"):
            pub.checked(dict(self.rows, disruptions=[]), self.meta)

    def test_invalid_score(self):
        with self.assertRaisesRegex(ValueError, "Score outside"):
            pub.checked(dict(self.rows, scores=[dict(self.rows["scores"][0], score=101)]), self.meta)
