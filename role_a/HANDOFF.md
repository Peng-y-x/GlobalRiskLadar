# Read the first Global Risk Radar Bronze release

The 2026-11-28 23:00 UTC GDELT release is available on the NYU HDFS cluster. The release ID is `gdelt-20261128T2300Z-v1`. Use Delta version **0**. The table contains 236 Events, 906 Mentions and 424 GKG rows. All 1,566 inputs have original bytes and passed the per-file checks.

## Run from your own Dataproc terminal

```bash
BASE=/user/yp2933_nyu_edu/global-risk-radar/releases/role-a-gPJry5
hdfs dfs -cat "$BASE/clean/release.json"
D=$(mktemp -d)
hdfs dfs -get "$BASE/handoff" "$D/handoff"
export GRR_DELTA_JARS="$D/handoff/delta-spark_2.12-3.3.3.jar,$D/handoff/delta-storage-3.3.3.jar"
bash "$D/handoff/read_release.sh" "$BASE/clean/release.json"
```

The independent reader must print the three counts above. The first rows split into 61 Events fields, 16 Mentions fields, and 27 GKG fields. Report any permission error with the exact path and the course principal you used. Person 2 has already confirmed the original TSV counts using their own account. The release owner has checked the new Delta version from another Spark application. A teammate can perform the same check when convenient.

## Use from a Spark session with the Delta connector loaded

```python
import json
import subprocess
from pyspark.sql import functions as F

base = "/user/yp2933_nyu_edu/global-risk-radar/releases/role-a-gPJry5"
manifest = json.loads(subprocess.check_output(["hdfs", "dfs", "-cat", base + "/clean/release.json"]))
bronze = (spark.read.format("delta")
          .option("versionAsOf", manifest["delta_version"])
          .load(manifest["bronze_path"]))
bronze.groupBy("feed").count().show()
sources = spark.read.parquet(manifest["source_files_path"])
sources.select("file_id", "filename", "rows", "content_digest").show(truncate=False)
```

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

## Additional bounded historical release

The same base contains `20240327-first-hour/release.json`. Coverage is **2024-03-27 00:00 to 01:00 UTC**, end exclusive, for Events and Mentions. Eight verified archives contributed 26,458 rows. The earlier March 25–26 receipt set remains under the original pilot. Consult the coverage manifest before choosing evaluation dates.
