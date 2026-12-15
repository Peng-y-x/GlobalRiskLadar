"""One fresh-process W2 experiment. Inputs are the team's parsed B06 fixtures."""
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import resource
import sys
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
KEY = ("case", "region_key", "feature_day")
FIELDS = ("event_count", "conflict_event_count", "event_document_count", "document_count",
          "severity_numerator", "severity_denominator", "tone_sum", "tone_document_count",
          "volume_raw", "severity_raw", "tone_raw")


def sha(data):
    return sha256(data).hexdigest()


def read_inputs(spec):
    files = {}
    for name, expected in spec["files"].items():
        raw = (ROOT / name).read_bytes()
        if sha(raw) != expected:
            raise ValueError(f"Input digest mismatch for {name}")
        files[name] = raw
    return files


def parse(files, spec):
    cases, expected = {}, []
    for case, region, day in spec["keys"]:
        prefix = f"tests/fixtures/b06/{case}/"
        events, mentions = ([json.loads(x) for x in files[prefix + feed + ".jsonl"].splitlines()]
                            for feed in ("events", "mentions"))
        cases[case] = (events, mentions, json.loads(files[prefix + "coverage.json"]))
        expected.append(dict(case=case, region_key=region, feature_day=day,
                             **json.loads(files[prefix + "expected.json"])))
    return cases, expected


def reference(cases, spec, resources):
    from grr.transform.daily_features import build_reference
    rows = []
    for case, (events, mentions, coverage) in cases.items():
        packet = build_reference(events, mentions, start=spec["start"], end=spec["end"],
                                 cutoff=spec["cutoff"], data_mode="fixture",
                                 resources=resources, coverage=coverage)
        for row in packet["features"]:
            rows.append(dict(case=case, **{k: row[k] for k in (*KEY[1:], *FIELDS)}))
    return rows


def validate(rows, expected, tolerance):
    def index(items):
        result = {tuple(r[k] for k in KEY): r for r in items}
        if len(result) != len(items):
            raise ValueError("Duplicate output key")
        return result

    actual, gold = index(rows), index(expected)
    if actual.keys() != gold.keys():
        raise ValueError("Output key set mismatch")
    for key, row in actual.items():
        if row.keys() != gold[key].keys():
            raise ValueError("Output field mismatch")
        for field in FIELDS:
            x, y = row[field], gold[key][field]
            if x is None or y is None:
                valid = x is y
            elif field.endswith("_count") or field == "severity_denominator":
                valid = type(x) is int and x == y
            else:
                valid = type(x) in (float, int) and math.isfinite(x) and math.isclose(
                    x, y, rel_tol=0, abs_tol=tolerance)
            if not valid:
                raise ValueError(f"{key} {field}: got {x!r}, expected {y!r}")
    return sorted(actual)


def execute(folder):
    start = perf_counter()
    from grr.transform.daily_features import load_resources
    manifest = json.loads((folder.parent / "manifest.json").read_bytes())
    cfg, spec = manifest["config"], manifest["input"]
    resources = load_resources()
    setup = perf_counter()
    files = read_inputs(spec)
    staged = perf_counter()
    cases, expected = parse(files, spec)
    parsed = perf_counter()
    rows = reference(cases, spec, resources)
    computed = perf_counter()
    keys = validate(rows, expected, cfg["absolute_tolerance"])
    validated = perf_counter()
    raw = (json.dumps(rows, sort_keys=True, allow_nan=False) + "\n").encode()
    temp = folder / "output.tmp"
    with temp.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    exported = perf_counter()
    temp.rename(folder / "output.json")
    committed = perf_counter()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    phases = dict(setup=setup-start, staging=staged-setup, parse=parsed-staged,
                  compute=computed-parsed, validation=validated-computed,
                  export=exported-validated, commit=committed-exported, network=None)
    return dict(status="ok", phase_s=phases, cpu_user_s=usage.ru_utime,
                cpu_system_s=usage.ru_stime, peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
                output_rows=len(rows), output_keys=keys, output_sha256=sha(raw),
                output_bytes=len(raw), validated=True)


if __name__ == "__main__":
    print(json.dumps(execute(Path(sys.argv[1]))))
