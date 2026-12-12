# Live Events and Mentions on NYU Dataproc

Person 1 runs one producer and one writer. Persons 2–4 read the Delta table and JSON manifests on HDFS. The live table uses the existing Bronze v1 contract. The frozen [2024 releases](HANDOFF.md), historical GKG case and replay fixtures remain separate. Do not use live rows in the frozen evaluation.

For direct access to Kafka messages before Bronze publication, see the [team Kafka guide](KAFKA.md). The mirror copies the original records on a second broker on the same host. It has independent access rules and no Bronze writer. Use one input for each Silver run to avoid double counting.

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
| deliveries | Owner-only Delta transport log. Stores Kafka topic, partition, offset, envelope, decoded columns and quarantine reason. Repeated delivery is identified separately from a repeated source record. |
| checkpoint | Owner-only HDFS progress for this query and broker generation. A replay uses a different root. |

The provider slot is available_utc. It may lead or lag the time of discovery. ingested_utc is the producer run anchor. Use producer sent_utc and actual observation times for operational latency. published_utc records when the writer constructed the receipt. HDFS visibility follows its upload. A live release_id is live- followed by the 14-digit slot. Missing pairs are held for retry. An absent file never becomes a zero score.

## Operation and recovery

On the NYU master the service runs in the owner's private directory `$HOME/global-risk-radar/live-core-v1`. The supplied Kafka 3.1 distribution runs on authenticated loopback with a local persistent log, one partition per topic and seven-day retention. Topics are grr-live-core-v1-events and grr-live-core-v1-mentions. Each poll checks the current GDELT release, reconciles skipped slots against the master list, verifies both ZIPs and sends all source lines. A single local Spark worker drains the pair via Structured Streaming AvailableNow. It uses earliest on first start and resumes the same HDFS checkpoint with failOnDataLoss enabled. The supervisor polls again 60 seconds after processing the queue. Source timestamps are normally 15 minutes apart.

This is a single-host course deployment. The loopback endpoint cannot serve other machines. It does not provide high availability or a shared Kafka recovery test. No auto-start is installed on host reboot. The process requires the master, HDFS, the private working directory and Kafka state to remain available. No cluster-wide services or firewall changes are required.

For a **fresh** installation only, use an unused live root and a private working directory outside Git. Bootstrap from the repository root. Verify parent HDFS traversal first. Do not repeat setup on the current deployment.

```bash
umask 077
W="$HOME/global-risk-radar/live-core-v1"
mkdir -m 700 "$W" && cp role_a/{live.py,live_broker.py,live_setup.sh,stream.py,producer.py,bronze.py} "$W/" || exit 1
cd "$W" || exit 1
bash live_setup.sh "$READER2" "$READER3" "$READER4"
```

Set GRR_PILOT to the prepared dependency directory containing deps/kafka_client.zip (kafka-python 2.2.15), both Delta 3.3.3 JARs in deps and the Spark 3.5.3 / Scala 2.12 Kafka connector and dependencies in stream-deps. On an existing deployment, stop at a batch boundary with `touch STOP` in the working directory. Wait for the recorded PID and broker to exit. Preserve the stop marker under a different name before intentionally resuming.

```bash
cd "$HOME/global-risk-radar/live-core-v1" || exit 1
export GRR_PILOT="$HOME/global-risk-radar/pilot/run-gg2dpjlc"
export PYTHONPATH="$GRR_PILOT/deps/kafka_client.zip"
umask 077
nohup nice -n 10 python3 -u live.py serve >>live.log 2>&1 </dev/null &
echo $! > live.pid
```

Check `ps -p "$(cat live.pid)"`, heartbeat, gaps.json, live.log and the latest spark.log. Investigate incomplete sends in sent.sqlite. Failed sends are retried with the same identity. After bounded attempts, sink conflicts, missing checkpoints, or low quota, the job stops for inspection. Existing thresholds reserve 55 GiB and 15,000 HDFS names plus 20 GiB on local disk. Monitor growth. Do not delete local state, change the broker identity or reset the checkpoint in place. Keep all client settings, generated broker files, logs, ZIPs and databases outside Git. If Kafka offsets become unavailable, preserve the evidence and rebuild from verified sources in a separate namespace.

Run local checks with `cd role_a && python3 -B -m unittest test_live test_read_release && python3 -B producer_checks.py`.
