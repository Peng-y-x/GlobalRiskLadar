"""Independently check a successful D04 run against the frozen B06 examples."""
import json
from pathlib import Path
import sys
from jsonschema import Draft202012Validator

from workload import parse, read_inputs, sha, validate

HERE = Path(__file__).resolve().parent


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify(folder):
    schema = json.loads((HERE / "schema.json").read_bytes())
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    manifest = json.loads((folder / "manifest.json").read_bytes())
    summary = json.loads((folder / "summary.json").read_bytes())
    rows = [json.loads(line) for line in (folder / "results.jsonl").read_text().splitlines()]
    for obj in [manifest, *rows, summary]:
        validator.validate(obj)
        require(obj["run_id"] == manifest["run_id"], "Inconsistent run ID")
    config = (folder / "config.json").read_bytes()
    cfg = manifest["config"]
    require(sha(config) == manifest["config_sha256"] and json.loads(config) == cfg, "Configuration changed")
    spec = manifest["input"]
    pinned = (HERE / "b06.json").read_bytes()
    require(sha(pinned) == cfg["input_sha256"] and json.loads(pinned) == spec, "Unexpected input manifest")
    _, expected = parse(read_inputs(spec), spec)
    require(summary["valid"] and len(rows) == cfg["repetitions"] + 1, "Incomplete or failed run")
    require(len({r["output_sha256"] for r in rows}) == 1, "Inconsistent output digests")
    for i, row in enumerate(rows):
        require(row["iteration"] == i and row["warmup"] == (i == 0) and row["status"] == "ok",
                "Invalid iteration sequence")
        raw = (folder / f"iteration-{i:03d}/output.json").read_bytes()
        require(sha(raw) == row["output_sha256"], "Output digest mismatch")
        keys = validate(json.loads(raw), expected, cfg["absolute_tolerance"])
        require([list(k) for k in keys] == row["output_keys"] and len(keys) == row["output_rows"],
                "Unexpected keys or count")
    import statistics
    for field, values in [("compute_s", [r["phase_s"]["compute"] for r in rows[1:]]),
                          ("wall_s", [r["observed_wall_s"] for r in rows[1:]])]:
        require(summary[field] == dict(min=min(values), median=statistics.median(values), max=max(values)),
                "Invalid summary statistics")
    print("EVIDENCE_OK", manifest["run_id"], len(rows), "iterations")


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
