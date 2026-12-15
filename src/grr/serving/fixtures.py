"""Generate a compact offline snapshot from the team's existing fixtures."""
import gzip
import json
import os
import subprocess
import sys
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import h3
import pyarrow as pa
import pyarrow.parquet as pq

from grr.transform.risk import build_reference, load_resources

ROOT = Path(__file__).resolve().parents[3]


def driver_examples():
    folder = ROOT / "tests/fixtures/b08"
    spec = json.loads((folder / "expected.json").read_text())
    with gzip.open(folder / "history.jsonl.gz", "rt") as f:
        packet = build_reference(
            [json.loads(line) for line in f], start=spec["query_start"],
            end=spec["query_end"], cutoff=spec["cutoff"], data_mode="fixture",
            resources=load_resources(),
        )
    if packet["counts"]["score_rows"] != spec["score_rows"]:
        raise ValueError("Unexpected B08 fixture")
    return [{k: row[k] for k in (
        "region_id", "feature_day", "variant", "drivers", "score", "model_version",
        "u", "threshold", "threshold_valid_days", "support", "as_of_cutoff",
        "missing_components", "alerts_enabled",
    )} for row in packet["scores"]]


def build():
    # Keep the upstream CLI boundaries intact. Neither module downloads data.
    def run(module, *args):
        subprocess.run([sys.executable, "-B", "-m", "grr.validation." + module, *args],
                       cwd=ROOT, env=dict(os.environ, PYTHONPATH=str(ROOT / "src")), check=True)

    with TemporaryDirectory(prefix="grr-d01-") as work:
        src, out = Path(work) / "inputs", Path(work) / "outputs"
        run("fixture", src)
        run("run", "--assets", src / "assets.jsonl", "--traffic", src / "traffic.jsonl",
            "--scores", src / "scores.jsonl", "--output", out, "--mode", "fixture")
        manifest = json.loads((out / "manifest.json").read_text())
        if manifest["mode"] != "fixture":
            raise ValueError("Expected fixture mode")
        tables = {}
        for name in ("assets", "scores", "traffic", "asset_cells", "exposure", "labels_daily",
                     "disruptions", "alerts", "matches", "alert_match_states"):
            folder = src if name in ("assets", "scores", "traffic") else out
            with (folder / (name + ".jsonl")).open() as f:
                tables[name] = [json.loads(line) for line in f]
    tables["drivers"] = driver_examples()
    for cell in tables["asset_cells"]:
        cell["boundary"] = h3.cell_to_boundary(cell["cell_id"])
    # Release identity covers logical rows, including the independent country examples.
    digest = sha256(json.dumps(tables, sort_keys=True, allow_nan=False).encode()).hexdigest()
    buffers = {}
    for name, rows in tables.items():
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows), sink)
        buffers[name] = sink.getvalue()
    start, stop = manifest["evaluation_window"]
    return dict(release="d01-fixture-v1-" + digest[:10], start=start, stop=stop,
                variants=manifest["score_variants"], mode="fixture",
                hashes=manifest["outputs"]), buffers
