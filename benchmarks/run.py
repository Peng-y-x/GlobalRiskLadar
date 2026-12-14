"""D04 benchmark coordinator for the local W2 reference workload."""
import argparse
from datetime import datetime, timezone
from importlib.metadata import version
import json
from pathlib import Path
import platform
import re
import shutil
import statistics
import subprocess
import sys
from time import perf_counter
from uuid import uuid4

import psutil
from workload import ROOT, read_inputs, sha

HERE = Path(__file__).resolve().parent
WORKER = HERE / "workload.py"


def utc():
    return datetime.now(timezone.utc).isoformat()


def save(path, data):
    with path.open("x") as f:
        json.dump(data, f, sort_keys=True, indent=2, allow_nan=False)
        f.write("\n")


def git(*args):
    cmd = subprocess.run(["git", *args], cwd=ROOT, text=True, capture_output=True)
    return cmd.stdout.strip() if cmd.returncode == 0 else None


def configuration(path):
    raw = path.read_bytes()
    cfg = json.loads(raw)
    if (cfg["workload"], cfg["engine"]) != ("W2", "python-reference"):
        raise ValueError("Unimplemented workload or engine")
    if (cfg["workers"], cfg["threads"], cfg["memory_limit_mib"], cfg["cache"]) != (1, 1, None, "uncontrolled"):
        raise ValueError("Reference requires one serial worker, uncapped memory and uncontrolled cache")
    if type(cfg["repetitions"]) is not int or not 1 <= cfg["repetitions"] <= 100:
        raise ValueError("Expected 1–100 repetitions")
    if not 0 < cfg["timeout_s"] <= 3600 or not 0 <= cfg["absolute_tolerance"] <= 1e-9:
        raise ValueError("Invalid timeout or numeric tolerance")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,80}", cfg["run_id"]):
        raise ValueError("Invalid run ID")
    data = (path.parent / cfg["input_manifest"]).read_bytes()
    if sha(data) != cfg["input_sha256"]:
        raise ValueError("Input manifest digest mismatch")
    spec = json.loads(data)
    if spec["dataset"] != "b06-daily-v1" or spec["mode"] != "fixture":
        raise ValueError("Only B06 fixtures supported")
    return cfg, raw, spec


def environment(folder):
    files = [Path(__file__).resolve(), WORKER, HERE / "verify.py", HERE / "schema.json", ROOT / "requirements-benchmarks.txt",
             ROOT / "requirements-geo.txt", *(ROOT / "src/grr/transform").glob("*.py"),
             *(ROOT / "configs/model").glob("*.json"), *(ROOT / "configs/geo").rglob("*")]
    hashes = {str(f.relative_to(ROOT)): sha(f.read_bytes()) for f in files if f.is_file()}
    status = git("status", "--porcelain")
    return dict(system=platform.system(), os_version=platform.release(), arch=platform.machine(),
                processor=platform.processor() or None, logical_cpus=psutil.cpu_count(),
                physical_cpus=psutil.cpu_count(logical=False), ram_bytes=psutil.virtual_memory().total,
                disk_total_bytes=shutil.disk_usage(folder).total, disk_free_bytes=shutil.disk_usage(folder).free,
                python=platform.python_version(), packages={p: version(p) for p in ("h3", "psutil", "jsonschema")},
                git_head=git("rev-parse", "HEAD"), dirty=None if status is None else bool(status),
                code_sha256=sha(json.dumps(hashes, sort_keys=True).encode()), file_hashes=hashes,
                cluster=None, network=None, storage_type=None)


def iteration(folder, manifest, number):
    work = folder / f"iteration-{number:03d}"
    work.mkdir()
    cfg = manifest["config"]
    row = dict(run_id=folder.name, iteration=number, warmup=number == 0, started_utc=utc(),
               workload=cfg["workload"], engine=cfg["engine"], status="failed", reason=None,
               validated=False, censored=False, cpu_user_s=None, cpu_system_s=None, peak_rss_bytes=None,
               spill_bytes=None, shuffle_bytes=None, gc_s=None, skew=None, temp_peak_bytes=None,
               output_rows=None, output_sha256=None, output_keys=None, output_bytes=None,
               phase_s=None, compute_rows_per_s=None, compute_bytes_per_s=None)
    start = perf_counter()
    try:
        result = subprocess.run([sys.executable, "-B", str(WORKER), str(work)],
                                capture_output=True, timeout=cfg["timeout_s"], cwd=ROOT)
        duration = perf_counter() - start
        (work / "stderr.log").write_bytes(result.stderr)
        if result.returncode:
            lines = result.stderr.decode(errors="replace").splitlines()
            row["reason"] = lines[-1] if lines else f"Worker exit {result.returncode}"
        else:
            report = json.loads(result.stdout)
            output = (work / "output.json").read_bytes()
            if sha(output) != report["output_sha256"] or not report["validated"]:
                raise ValueError("Invalid worker output")
            row.update(report)
            seconds = row["phase_s"]["compute"]
            row["compute_rows_per_s"] = manifest["input_rows"] / seconds
            row["compute_bytes_per_s"] = manifest["input_bytes"] / seconds
    except subprocess.TimeoutExpired as exc:
        duration = perf_counter() - start
        (work / "stderr.log").write_bytes(exc.stderr or b"")
        row.update(status="timeout", censored=True, reason="Exceeded configured wall timeout")
    except (OSError, ValueError, KeyError, ZeroDivisionError) as exc:
        duration = perf_counter() - start
        row.update(status="failed", validated=False, reason=str(exc))
    row["observed_wall_s"] = duration
    row["finished_utc"] = utc()
    return row


def run(path, output):
    cfg, config_bytes, spec = configuration(path)
    inputs = read_inputs(spec)
    data = [raw for name, raw in inputs.items() if name.endswith(".jsonl")]
    name = cfg["run_id"] if cfg["run_id"] != "auto" else "w2-" + uuid4().hex
    folder = (output / name).resolve()
    folder.mkdir(parents=True, exist_ok=False)
    manifest = dict(schema="grr.benchmark.v1", run_id=name, created_utc=utc(), config=cfg,
                    config_sha256=sha(config_bytes), input=spec, input_bytes=sum(map(len, data)),
                    input_rows=sum(len(x.splitlines()) for x in data), compression="none",
                    environment=environment(folder), purpose="synthetic correctness only",
                    cost=dict(currency="USD", instance_hours=None, hourly_rate=None,
                              transfer=None, storage=None, service_fees=None, total=None))
    (folder / "config.json").write_bytes(config_bytes)
    save(folder / "manifest.json", manifest)
    rows = []
    with (folder / "results.jsonl").open("x") as log:
        for i in range(cfg["repetitions"] + 1):
            row = iteration(folder, manifest, i)
            log.write(json.dumps(row, sort_keys=True, allow_nan=False) + "\n")
            log.flush()
            rows.append(row)
            if not row["validated"]:
                print(row["reason"], file=sys.stderr)
                if i == 0:
                    break
    valid = all(row["validated"] for row in rows) and len({r["output_sha256"] for r in rows}) == 1
    summary = dict(run_id=name, valid=valid, timed_attempts=len(rows)-1,
                   failed=sum(r["status"] == "failed" for r in rows),
                   timeouts=sum(r["censored"] for r in rows), compute_s=None, wall_s=None)
    if valid:
        for key, values in [("compute_s", [r["phase_s"]["compute"] for r in rows[1:]]),
                            ("wall_s", [r["observed_wall_s"] for r in rows[1:]])]:
            summary[key] = dict(min=min(values), median=statistics.median(values), max=max(values))
    save(folder / "summary.json", summary)
    print("BENCHMARK_OK" if valid else "BENCHMARK_INVALID", folder)
    return valid


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--config", type=Path, default=HERE / "w2.json")
    cli.add_argument("--output", type=Path, default=ROOT / "outputs/benchmarks")
    args = cli.parse_args()
    sys.exit(0 if run(args.config, args.output) else 1)
