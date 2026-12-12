"""Check the frozen 2024 metadata locally or audit the complete downloaded HDFS bundle."""
import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVIDENCE = HERE / "formal" / "closeout"
ROOT = "/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g"
TEAM_SHA = "81af9a7aafb5752729794cfc6b702214c168e9d4559e22390ab9dd38cf171238"


def check(ok, message):
    if not ok:
        raise ValueError(message)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_files(root, manifest, skip=()):
    for line in manifest.read_text().splitlines():
        expected, name = line.split(None, 1)
        if name in skip:
            continue
        target = (root / name).resolve()
        check(target.is_relative_to(root.resolve()), "unsafe path")
        actual = digest(target)
        # The GitHub text editor normalizes CSV line endings and adds a final LF.
        # Reconstruct only these two known text encodings for the Git copy.
        # HDFS and all bundle checks always require the original bytes.
        if root == EVIDENCE and actual != expected and name in {"excluded.csv", "scope.json"}:
            data = target.read_bytes()
            if name == "excluded.csv" and b"\r" not in data:
                data = data.replace(b"\n", b"\r\n")
            elif name == "scope.json":
                data = data.removesuffix(b"\n")
            actual = hashlib.sha256(data).hexdigest()
        check(actual == expected, f"checksum mismatch: {name}")


def verify_summary():
    verify_files(EVIDENCE, EVIDENCE / "SHA256SUMS", {"releases.csv", "http_failures.csv"})
    s = json.loads((EVIDENCE / "summary.json").read_text())
    check(s["scope"] == json.loads((EVIDENCE / "scope.json").read_text()), "scope")
    check(ROOT.endswith("/" + s["run"]) and s["status"] == "CLOSED_WITH_EXCLUSIONS", "run")
    totals = sum(map(Counter, s["phases"].values()), Counter())
    check(totals["rows"] == sum(s["feed_rows"].values()) == s["total_rows"] == 452939604, "rows")
    check(totals["days"] == s["release_count"] == 1189 and totals["zips"] == 201743, "inventory")
    check(totals["parts"] == 9116 and s["rejected_rows"] == 0, "files and rejects")
    for kind in ("core", "gkg"):
        gaps = (EVIDENCE / f"{kind}-gaps.tsv").read_text().splitlines()
        check(len(gaps) == s["scope"][kind]["missing"], kind + " gaps")
    with (EVIDENCE / "excluded.csv").open(newline="") as fp:
        excluded = {r["date_utc"]: int(r["failed"]) for r in csv.DictReader(fp)}
    check(excluded == s["excluded_warmup_days"] and sum(excluded.values()) == 180, "exclusions")
    print("SUMMARY_OK", totals["days"], totals["rows"], totals["zips"], totals["parts"])
    return s


def verify_bundle(bundle, summary):
    manifest = bundle / "SHA256SUMS"
    check(digest(manifest) == TEAM_SHA, "wrong team bundle")
    verify_files(bundle, manifest)
    verify_files(bundle / "closeout", EVIDENCE / "SHA256SUMS")
    counts = {k: Counter() for k in summary["phases"]}
    seen = set()
    with (bundle / "closeout/releases.csv").open(newline="") as fp:
        for r in csv.DictReader(fp):
            kind, day, phase = r["kind"], r["date_utc"], r["phase"]
            check((kind, day) not in seen and r["delta_version"] == "0", "duplicate or wrong version")
            seen.add((kind, day))
            check(r["release_json"] == f"{ROOT}/{kind}/{day}/release.json", "unexpected manifest")
            check(kind == ("gkg" if phase == "case" else "core"), "wrong feed")
            counts[phase].update(days=1, rows=int(r["rows"]), zips=int(r["zip_count"]),
                                 parts=int(r["parquet_parts"]), parquet_bytes=int(r["parquet_bytes"]),
                                 source_gaps_on_released_days=int(r["upstream_gaps"]))
    check(counts == summary["phases"], "phase totals")
    check(not any(("core", d) in seen for d in summary["excluded_warmup_days"]), "excluded day")
    check(json.loads((bundle / "audit.json").read_text()) ==
          json.loads((HERE / "dataproc-evidence.json").read_text())["stream_portable_audit"], "replay")
    print("BUNDLE_OK", len(seen), "releases")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, help="local copy of team-2024-v1")
    args = parser.parse_args()
    summary = verify_summary()
    if args.bundle:
        verify_bundle(args.bundle, summary)
