"""Load the frozen Person 3 Core retrospective without extracting its archive."""
from hashlib import sha256
import json
from pathlib import Path
from zipfile import ZipFile

REPORT = Path(__file__).resolve().parents[3] / "reports/person3"
START = "2024-01-01"
STOP = "2025-01-01"


def sha(raw):
    return sha256(raw).hexdigest()


def rows(raw):
    return (json.loads(line) for line in raw.splitlines() if line.strip())


def load_handoff(path):
    report = REPORT / "retrospective-evaluation"
    trusted_manifest = (report / "manifest.json").read_bytes()
    manifest = json.loads(trusted_manifest)
    hashes = {key.split("/evidence/", 1)[1]: value for key, value in manifest["input_hashes"].items()
              if "/evidence/" in key}
    names = {"traffic": "history/traffic.jsonl", "labels": "real-labels/labels_daily.jsonl",
             "disruptions": "real-labels/disruptions.jsonl"}
    outputs = {"exposure": "exposure.jsonl", "alerts": "reference_alerts.jsonl", "matches": "matches.jsonl"}
    with ZipFile(path) as archive:
        if archive.read("retrospective/manifest.json") != trusted_manifest:
            raise ValueError("Handoff manifest differs from the repository's frozen Core run")

        def read(name, expected):
            raw = archive.read(name)
            if sha(raw) != expected:
                raise ValueError(f"Checksum mismatch in {name}")
            return list(rows(raw))

        cohort_raw = (REPORT / "cohort/cohort.jsonl").read_bytes()
        if sha(cohort_raw) != hashes["cohort/cohort.jsonl"]:
            raise ValueError("Cohort checksum mismatch")
        mapping_raw = (REPORT / "cohort/asset_cells.jsonl").read_bytes()
        if sha(mapping_raw) != hashes["cohort/asset_cells.jsonl"]:
            raise ValueError("Mapping checksum mismatch")
        primary = {r["asset_id"] for r in rows(cohort_raw) if r["selected"]}
        assets = {r["asset_id"]: r for r in rows((REPORT / "cohort/assets.jsonl").read_bytes())
                  if r["asset_id"] in primary}
        data = {key: read("evidence/" + name, hashes[name]) for key, name in names.items()}
        data.update({key: read("retrospective/" + name, manifest["outputs"][name])
                     for key, name in outputs.items()})
    raw = (report / "summary.json").read_bytes()
    if sha(raw) != manifest["outputs"]["summary.json"]:
        raise ValueError("Retrospective summary checksum mismatch")
    summary = json.loads(raw)
    if set(assets) != primary or len(primary) != summary["cohort_assets"]:
        raise ValueError("Missing primary asset metadata")

    def index(records):
        selected = {}
        for row in records:
            key = row["asset_id"], row["day"]
            if key[0] not in primary or not START <= key[1] < STOP:
                continue
            if key in selected:
                raise ValueError("Duplicate asset-day")
            selected[key] = row
        return selected

    exposure = index(data["exposure"])
    episodes = [row for row in data["disruptions"]
                if row["asset_id"] in primary and START <= row["onset"] < STOP]
    if (len(exposure) != summary["primary_asset_days"]
            or sum(row["score"] is not None for row in exposure.values()) != summary["primary_exposure_eligible_days"]
            or sum(row["threshold"] is not None for row in exposure.values()) != summary["primary_threshold_eligible_days"]
            or len(episodes) != summary["disruptions_2024"]
            or len(data["alerts"]) != summary["reference_alerts"]
            or len(data["matches"]) != summary["matches"]
            or any(r["variant"] != "core" or r["formal_alerts_enabled"] for r in exposure.values())):
        raise ValueError("Handoff counts or score contract differ from the published Core run")
    return dict(assets=assets, exposure=exposure, traffic=index(data["traffic"]),
                labels=index(data["labels"]), disruptions=episodes, summary=summary,
                manifest_sha=sha(trusted_manifest))
