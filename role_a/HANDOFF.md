# Team handoff · 2024 Bronze on NYU Dataproc

Use **formal-2024-22yH5g** for historical analysis. Use **team-2024-v1** for the frozen release index, reader dependencies and recorded recovery exercise. All three teammates have named read access. Each teammate still needs to report their own test result. Use full paths because the parent directories allow traversal only.

## 1. Verify the team bundle

Run from the repository root on the Dataproc master with your own account. Keep the shell variables for the following steps. The download is about 8 MiB. It includes an index of the daily tables and a small replay sample. The 2024 data stays in HDFS.

```bash
P=/user/yp2933_nyu_edu/global-risk-radar
R="$P/formal/formal-2024-22yH5g"
S="$P/team-2024-v1"
D=$(mktemp -d)
B="$D/team"
hdfs dfs -get "$S" "$B"
python3 role_a/verify_handoff.py --bundle "$B"
hdfs dfs -cat "$R/closeout/releases.csv" | sha256sum
```

Expect `SUMMARY_OK 1189 452939604 201743 9116` and `BUNDLE_OK 1189 releases`. The live inventory must hash to `3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680`. Stop on a mismatch. If read access fails, report the failing path and your course username privately to Person 1. Never send credentials.

## 2. Person 2 · Read Bronze and build Silver

Run these two checks before processing large batches. Each check submits a small Spark job to YARN. Use the repository reader with the verified JARs below. It handles zero-row files in the manifest. The frozen reader in the original bundle stays unchanged for provenance.

```bash
export GRR_DELTA_JARS="$B/tools/delta-spark_2.12-3.3.3.jar,$B/tools/delta-storage-3.3.3.jar"
bash role_a/read_release.sh "$R/core/20240325/release.json"
bash role_a/read_release.sh "$R/gkg/20240325/release.json"
```

| 25 March 2024 UTC | Raw records | First-row TSV fields |
|---|---:|---:|
| Events | 137,364 | 61 |
| Mentions | 371,418 | 16 |
| GKG | 151,247 | 27 |

Return both `CONSUMER_OK` lines with application IDs and the three feed counts. For the historical job, select rows in `$B/closeout/releases.csv` by `kind`, `phase` and `date_utc` (YYYYMMDD). Follow the `release_json` column. Each row represents one daily Delta table and its source metadata. Batch the work by date range. Keep Silver, quarantine and score outputs in your own workspace. Avoid mixing historical counts with pilot data or replay deliveries.

In a Delta-enabled PySpark session, read one approved manifest as follows.

```python
import json
import subprocess
path = "/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g/core/20240325/release.json"
m = json.loads(subprocess.check_output(["hdfs", "dfs", "-cat", path]))
assert m["ingest_run_id"] == "formal-2024-22yH5g" and m["delta_version"] == 0
bronze = spark.read.format("delta").option("versionAsOf", m["delta_version"]).load(m["bronze_path"])
sources = spark.read.parquet(m["source_files_path"])
bronze.groupBy("feed").count().show()
```

## 3. Person 3 · Establish validation coverage

Use [the release summary](formal/closeout/summary.json), [exclusions](formal/closeout/excluded.csv) and [coverage notes](COVERAGE.md). Start the PortWatch alignment check on March 25–26 UTC. The formal release covers all of March 27 too. For scoring, use the eligible dates and cutoffs reported by Person 2. Record the reduced evaluation scope in P01 before making comparative claims. Baltimore is the only GKG case in this release. Return the agreed evaluation dates, missing-day policy and any affected case studies.

## 4. Persons 2 and 4 · Inspect the recorded A09 run

```bash
python3 "$B/tools/audit_stream_snapshot.py" "$B/replay" "$B/reference" "$D/audit.json"
cmp "$D/audit.json" "$B/audit.json"
```

Use Python 3.11 with PyArrow 16.1.0 and assertions enabled. Expect `PORTABLE_STREAM_OK`, 110 deliveries, 100 unique IDs, 10 duplicates, zero quarantined rows and committed batch 0. The original broker ran privately on a YARN executor. This snapshot supports reproducible inspection without Kafka. Its timestamps cannot establish end-to-end dashboard latency.

| HDFS path relative to `$S` | Purpose |
|---|---|
| `replay/bronze_records` | Deduplicated Delta output for a Spark read |
| `replay/deliveries` | Delta audit of topic, partition, offset and raw envelope |
| `replay/checkpoint` | Read-only restart evidence. Never reuse this copy for a running query. |
| `reference/manifest.txt` and `archives/` | Ten verified ZIPs from five slots, 00:00–01:15 UTC on March 25, end exclusive |
| `reference/expected.json` | Expected IDs and hashes for the first ten records per file |
| `reference/example-envelope.json` | Example with illustrative send times |
| `owner-reader.txt` | Owner's independent core read. Peer verification is tracked separately. |

Person 4 can use this as a recorded demo and should report the audit result and environment. The SQL schema is in [001_namespaces.sql](001_namespaces.sql). Use the [team Kafka guide](KAFKA.md) for the replicated Kafka service and YARN reader. The [PostgreSQL catalog and individual checks](../docs/handoffs/person1-2026-12-13.md) use the second migration in [002_team.sql](002_team.sql). For recovery evidence, use [the integration runbook](RECOVERY.md). Keep a separate release ID for each scoring and serving run.

## Bronze v1 fields

| Field | Type | Meaning |
|---|---|---|
| `record_id` | string | SHA-256 of the UTF-8 compact JSON array `[file_id, archive_member, line_no]`. |
| `file_id` | string | Same hashing rule applied to `[feed, canonical_url, manifest_md5]`. The URL uses HTTPS and the manifest MD5 is lowercase. |
| `archive_member`, `line_no` | string, long | Exact ZIP member name and one-based source line. Preserve empty and trailing fields when parsing. |
| `raw_payload`, `payload_sha256` | binary, string | Exact source line, including its original line ending, and its SHA-256. Remove a line ending only in the parser. |
| `feed`, `canonical_url`, `manifest_md5` | string | Source family (`events`, `mentions`, `gkg`), original archive location and provider checksum. |
| `available_utc` | string | ISO 8601 UTC timestamp derived from the GDELT release filename. It is the nominal provider release slot. For historical analysis it is a proxy for availability. |
| `ingested_utc`, `ingest_run_id` | string | UTC ingestion-run timestamp and identifier. Retries of the frozen input reuse its metadata. |
| `schema_version`, `release_id` | string | Record layout (`grr.bronze.v1`) and dataset release. |

The manifest records the input cutoff, file coverage, exact counts, per-file content digests, quarantine counts and committed Delta version. A file digest concatenates the 32-byte record ID and 32-byte payload hash of each row in source-line order, then applies SHA-256 once. Read source occurrence times from the typed Silver fields. Kafka send time, replay schedule, and observation time have separate meanings. The live probe records the actual time the source was observed. A release slot by itself cannot establish a historical first-seen wall time.
