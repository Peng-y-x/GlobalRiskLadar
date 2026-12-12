# Live Events and Mentions on NYU Dataproc

Person 1 runs one producer and one writer. Persons 2–4 read the Delta table and JSON manifests on HDFS. The live table uses the existing Bronze v1 contract. The frozen [2024 releases](HANDOFF.md), historical GKG case and replay fixtures remain separate. Do not use live rows in the frozen evaluation.

For direct access to Kafka messages before Bronze publication, see the [team Kafka guide](KAFKA.md). Kafka v2 is the live input for the YARN writer. It has a new checkpoint and delivery log and continues the existing canonical table. Use one input for each Silver run to avoid double counting.

## Read a published slot

From the repository root on the Dataproc master, use the verified Delta JARs in the [team bundle](HANDOFF.md#1-verify-the-team-bundle). Run step 1 of the handoff in the same shell to set `B` to the downloaded team directory. The live root allows traversal only. Use the two exact paths below.

```bash
L=/user/yp2933_nyu_edu/global-risk-radar/live-core-v1
export GRR_DELTA_JARS="$B/tools/delta-spark_2.12-3.3.3.jar,$B/tools/delta-storage-3.3.3.jar"
hdfs dfs -ls "$L/manifests"
bash role_a/read_live.sh "$L/manifests/20261212020000.json"
```

Return the LIVE_CONSUMER_OK line with the YARN application ID to Person 1. The reader verifies each file's line sequence, payload hashes and source digest. Never write to the shared table or use the writer's checkpoint.

For an incremental Silver job, track successfully processed manifest names in your own storage. List again on each poll, including older dates since missing slots can arrive late. Use a stable record_id merge for retries. Save consumer progress only after Silver commits. Reuse a Spark session across slots.

```python
import json, subprocess
from pyspark.sql import functions as F

root = "/user/yp2933_nyu_edu/global-risk-radar/live-core-v1"
path = root + "/manifests/20261212020000.json"
m = json.loads(subprocess.check_output(["hdfs", "dfs", "-cat", path]))
assert m["bronze_path"] == root + "/bronze_records"
batch = (spark.read.format("delta").option("versionAsOf", m["delta_version"])
         .load(m["bronze_path"]).filter(F.col("release_id") == m["release_id"]))
batch.groupBy("feed").count().show()
```

A table version includes previous releases. The filter selects one pair. The latest table can be inspected with a normal Delta read, but only a published manifest indicates that source reconciliation finished. Never glob Parquet files. Keep all TSV fields and original bytes until parsing.

## Data contract

| Object | Contents |
|---|---|
| bronze_records | One row per source line. The 14 [Bronze fields](HANDOFF.md#bronze-v1-fields) include binary raw_payload, SHA-256, file provenance, one-based line_no and record_id. The writer only inserts previously unseen IDs. |
| manifests/YYYYMMDDHHMMSS.json | One verified UTC pair. Contains release_id, delta_version, bronze_path, source_files with URL, provider MD5, byte size, row count and content digest, application_id and per-partition offset counts. Offset first and last are inclusive. |
| shared-v2/live/events-mentions/bronze-v1/deliveries | Owner-only Delta transport log under the project HDFS root. Stores Kafka topic, partition, offset, envelope, decoded columns and quarantine reason. Repeated delivery is identified separately from a repeated source record. |
| shared-v2/live/events-mentions/bronze-v1/checkpoint | Owner-only HDFS progress for this query and broker generation. A replay uses a different root. |

The provider slot is available_utc. It may lead or lag the time of discovery. ingested_utc is the producer run anchor. Use producer sent_utc and actual observation times for operational latency. published_utc records when the writer constructed the receipt. HDFS visibility follows its upload. A live release_id is live- followed by the 14-digit slot. Missing pairs are held for retry. An absent file never becomes a zero score.

## Operation and recovery

The [shared Kafka guide](KAFKA.md) documents the active service. The original local writer and the master-only broker have stopped. Keep their journals, checkpoints and receipts for audit. Never restart the original publisher while the v2 publisher owns the live writer lock.

The producer discovers quarter-hour pairs and reconciles skipped slots against the official inventory. Its acknowledgment ledger advances after successful sends. Deferred slots remain eligible for later publication. The writer reads from the earliest retained offsets on a fresh checkpoint, then resumes the same query. It checks record identity, merges by record_id and compares every ready pair with verified source archives before creating its HDFS manifest. A crash can leave a committed table ahead of the manifests. Rerun the same publisher and use only the validated releases. Keep the release filter even when multiple slots share one Delta version.

The original [two-release verification](live-verification.json) describes the earlier local implementation. The v2 evidence in the Kafka guide supersedes its deployment settings.
