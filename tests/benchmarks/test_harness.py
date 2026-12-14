"""Offline checks for D04. No Docker or database required."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks"))
import run
import workload
import verify


class BenchmarkChecks(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.path = self.folder / "config.json"
        self.cfg = json.loads((ROOT / "benchmarks/w2.json").read_bytes())
        self.cfg.update(run_id="check", input_manifest=str(ROOT / "benchmarks/b06.json"))
        self.spec = json.loads(Path(self.cfg["input_manifest"]).read_bytes())
        _, self.gold = workload.parse(workload.read_inputs(self.spec), self.spec)

    def launch(self, **changes):
        self.path.write_text(json.dumps(dict(self.cfg, **changes)))
        return run.run(self.path, self.folder)

    def results(self):
        folder = self.folder / "check"
        return (json.loads((folder / "summary.json").read_bytes()),
                list(map(json.loads, (folder / "results.jsonl").read_text().splitlines())))

    def test_reproducibility_and_no_overwrite(self):
        self.assertTrue(self.launch())
        verify.verify(self.folder / "check")
        summary, rows = self.results()
        self.assertEqual(len(rows), 4)
        self.assertEqual([r["warmup"] for r in rows], [True, False, False, False])
        self.assertEqual(len({r["output_sha256"] for r in rows}), 1)
        self.assertEqual(summary["timed_attempts"], 3)
        self.assertGreater(summary["compute_s"]["median"], 0)
        self.assertTrue(all(r["peak_rss_bytes"] > 0 and r["output_rows"] == 2 for r in rows))
        with self.assertRaises(FileExistsError):
            self.launch()

    def test_corruption_and_unsupported_settings(self):
        with self.assertRaises(ValueError):
            self.launch(input_sha256="0" * 64)
        self.spec["files"]["tests/fixtures/b06/handbook/events.jsonl"] = "bad"
        with self.assertRaises(ValueError):
            workload.read_inputs(self.spec)
        for changes in (dict(engine="spark"), dict(workers=2), dict(run_id="../bad"),
                        dict(repetitions=0), dict(cache="cold")):
            with self.assertRaises(ValueError):
                self.launch(**changes)

    def test_wrong_keys_counts_and_nulls(self):
        a, b = self.gold
        for rows in ([a], [a, a], [dict(a, region_key="other"), b],
                     [dict(a, document_count=3.0), b], [dict(a, tone_raw=None), b],
                     [dict(a, severity_raw=2.0001), b], [dict(a, tone_sum=float("nan")), b]):
            with self.assertRaises(ValueError):
                workload.validate(rows, self.gold, 1e-9)
        workload.validate([b, dict(a, tone_raw=2+1e-10)], self.gold, 1e-9)

    def test_timeout_censored(self):
        self.assertFalse(self.launch(timeout_s=0.0001))
        summary, rows = self.results()
        self.assertEqual(summary["timeouts"], 1)
        self.assertTrue(rows[0]["censored"])
        self.assertIsNone(summary["wall_s"])
        self.assertEqual(summary["timed_attempts"], 0)

    def test_validation_failure_logged(self):
        self.spec["keys"][0][1] = "country:US"
        altered = self.folder / "mismatch.json"
        altered.write_text(json.dumps(self.spec))
        self.assertFalse(self.launch(input_manifest=str(altered), input_sha256=workload.sha(altered.read_bytes())))
        summary, rows = self.results()
        self.assertEqual(summary["failed"], 1)
        self.assertIn("key set mismatch", rows[0]["reason"])
        self.assertIsNone(summary["compute_s"])
