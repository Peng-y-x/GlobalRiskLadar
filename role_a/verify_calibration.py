"""Verify the December 2026 Bronze calibration index and an optional HDFS day."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

RUN = "calibration-20261214-v1"
INDEX = "035f357a3339a29641f74d42813b259a6b4a972d3cc0e3872cff718ae4ef0c17"
START = datetime(2026, 6, 8, tzinfo=timezone.utc)
END = datetime(2026, 12, 14, tzinfo=timezone.utc)


def check(ok, message):
    if not ok:
        raise ValueError(message)


def digest(data):
    return sha256(data).hexdigest()


def records(folder, name):
    with (folder / name).open(encoding="utf-8", newline="") as f:
        yield from csv.DictReader(f)


def verify(folder):
    folder = Path(folder)
    sums = (folder / "SHA256SUMS").read_bytes()
    check(digest(sums) == INDEX == (folder / "_SUCCESS").read_text().strip(), "Wrong release or incomplete copy")
    names = set()
    for line in sums.decode().splitlines():
        expected, name = line.split("  ")
        check(re.fullmatch(r"[a-z_]+[.](csv|json)", name) and name not in names, name)
        names.add(name)
        check(digest((folder / name).read_bytes()) == expected, "Checksum mismatch for " + name)
    check({"summary.json", "coverage.json", "sources.csv", "releases.csv",
           "live_tail.csv", "coverage_with_live.json"} <= names, "Missing index")
    summary = json.loads((folder / "summary.json").read_bytes())
    check(summary["run"] == RUN and summary["status"] == "VERIFIED_CORE_BRONZE", "Unexpected run")
    daily = list(records(folder, "releases.csv"))
    check(len(daily) == summary["days"] == (END - START).days, "Calendar length")
    files = iter(records(folder, "sources.csv"))
    seen = set()
    total = 0
    for i, item in enumerate(daily):
        day = START + timedelta(days=i)
        date = day.strftime("%Y%m%d")
        check(item["date_utc"] == date and item["release_json"] == f"core/{date}/release.json", date)
        check(item["release_id"] == f"gdelt-{date}-core-v1" and item["delta_version"] == "0", date)
        check((item["zip_count"], item["paired_slots"], item["upstream_gaps"]) == ("192", "96", "0"), date)
        counts = dict(events=0, mentions=0)
        for slot in range(96):
            instant = day + timedelta(minutes=15 * slot)
            pair = [next(files), next(files)]
            check({x["feed"] for x in pair} == set(counts), "Missing pair on " + date)
            for row in pair:
                fid = row["file_id"]
                check(fid not in seen and row["available_utc"] == instant.isoformat(), row["filename"])
                seen.add(fid)
                counts[row["feed"]] += int(row["rows"])
        check(all(counts[k] == int(item[k]) for k in counts) and sum(counts.values()) == int(item["rows"]), date)
        total += sum(counts.values())
    check(next(files, None) is None and len(seen) == summary["zip_count"] == 36288, "Source count")
    check(total == summary["rows"] and summary["upstream_gaps"] == 0, "Totals")
    cursor = END
    live = list(records(folder, "live_tail.csv"))
    for row in live:
        stamp = cursor.strftime("%Y%m%d%H%M%S")
        check(row["stamp"] == stamp and row["release_id"] == "live-" + stamp, "Live tail gap")
        cursor += timedelta(minutes=15)
    check(len(live) == summary["live_tail_slots"] and cursor.isoformat() == summary["live_tail_end_exclusive"], "Tail length")
    for name, stop in [("coverage.json", END), ("coverage_with_live.json", cursor)]:
        c = json.loads((folder / name).read_bytes())
        check(c["complete_claim_allowed"] is True and c["evidence"].startswith(RUN + " "), name)
        check(c["intervals"] == [dict(start=START.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                       end=stop.strftime("%Y-%m-%dT%H:%M:%SZ"))], name)
    return summary, daily


def verify_day(root, item):
    root = root.rstrip("/")
    check(root.startswith("/") and root.endswith("/formal/" + RUN), "Use the absolute HDFS run directory")
    path = root + "/" + item["release_json"]
    raw = subprocess.check_output(["hdfs", "dfs", "-cat", path])
    check(digest(raw) == item["release_sha256"], "Changed HDFS manifest")
    release = json.loads(raw)
    check(release["bronze_path"] == path.rsplit("/", 1)[0] + "/bronze_records", "Path mismatch")
    check(release["ingest_run_id"] == RUN and release["release_id"] == item["release_id"], "Release mismatch")
    check(release["rows_accepted"] == int(item["rows"]) and release["delta_version"] == 0, "Count or version")
    return release


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("closeout", type=Path, help="Local copy of the HDFS closeout directory")
    parser.add_argument("--root", help="Absolute HDFS run directory")
    parser.add_argument("--day", help="UTC YYYYMMDD to check against HDFS")
    args = parser.parse_args()
    summary, daily = verify(args.closeout)
    print("BRONZE_INDEX_OK", RUN, summary["days"], summary["rows"], summary["paired_slots"])
    if args.day or args.root:
        if not (args.root and args.day):
            parser.error("Use --root and --day together")
        selected = {x["date_utc"]: x for x in daily}
        if args.day not in selected:
            parser.error("Day outside the complete calendar")
        m = verify_day(args.root, selected[args.day])
        print("RELEASE_OK", m["release_id"], m["rows_accepted"], "Delta", m["delta_version"], m["bronze_path"])
