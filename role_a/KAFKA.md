# Shared Kafka for live GDELT

## Quick start for Persons 2–4

SSH to the **same NYU Dataproc master** as Person 1 (`nyu-dataproc-m`) with your own NYU account. From the [repository](https://github.com/Peng-y-x/GlobalRiskLadar) root on `main`, run the following.

```bash
hostname -s
git pull --ff-only origin main
python3 role_a/team_reader.py --spark
```

Expect `TEAM_PROFILE_OK` with your role, then `TEAM_SPARK_OK` with a local Spark application ID and both topic counts. Send Person 1 those two lines and the UTC time. **Never send your private key or credential files.** The check reads retained messages with a temporary checkpoint, verifies the SHA-256 of every decoded payload and exits. Counts change as the feed advances. Run one test at a time on this shared host.

| Team member | Allowed group prefix | Access |
|---|---|---|
| Person 1 | `grr-p1-` | Reader for testing, separate operator identity |
| Person 2 | `grr-p2-` | Read both topics |
| Person 3 | `grr-p3-` | Read both topics |
| Person 4 | `grr-p4-` | Read both topics |

The bootstrap address is **`127.0.0.1:46923`** on this master. Mutual TLS is required. A local socket checks the Linux UID of the issuer and the reader. Each permitted user generates a private key locally and obtains a 24-hour certificate. Run `python3 role_a/team_reader.py` to enroll or renew. Restart long-running clients with their original checkpoint after renewal. Keep `~/.grr-team-v1/` private. For permission errors, report your hostname, account and the error text to Person 1.

## Person 2 · A07 / A09

The mirror follows live GDELT Events and Mentions from Person 1's source broker. Each topic has partition 0 and seven-day retention configured. It carries the same key, JSON value, timestamp and offsets as the source. The topics are `grr-live-core-v1-events` and `grr-live-core-v1-mentions`. GKG is historical only. Readers cannot produce, create topics or access another role's group.

For a one-message console check after enrollment, Person 2 can run the following.

```bash
/usr/lib/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:46923 \
  --consumer.config "$HOME/.grr-team-v1/consumer.properties" \
  --group grr-p2-console --topic grr-live-core-v1-events --from-beginning --max-messages 1
```

For a Spark application use the same `local[1]` master and the four verified connector JARs downloaded by the check. Start with the generated options so the group prefix and TLS identity match your login.

```python
import json
from pathlib import Path
from pyspark.sql import functions as F

opts = json.loads((Path.home() / ".grr-team-v1/spark.json").read_text())
messages = spark.readStream.format("kafka").options(**opts).load()
raw = messages.select(
    "topic", "partition", "offset", "timestamp",
    F.col("key").cast("string").alias("message_key"),
    F.col("value").cast("string").alias("envelope"),
).withColumn("raw_payload", F.unbase64(F.get_json_object("envelope", "$.raw_b64")))
```

Use your own persistent checkpoint per query. The initial offset is earliest retained. Spark resumes from the checkpoint on restart. Validate hashes and deduplicate by record_id before scoring. Never write to the owner's checkpoint or Bronze table. Kafka can lead [published Bronze](LIVE.md). Use the verified manifests for reconciled releases and choose a single input per run. For YARN executors or other hosts use HDFS. For duplicate injection or crash drills use [separate replay topics](RECOVERY.md).

## Owner operations

This is a single-host, single-replica course service with no automatic start after a master reboot. The [live writer](LIVE.md) still owns the source and Bronze checkpoint. The second broker uses Kafka 3.9.2 with KRaft, mTLS and default-deny ACLs. It exposes two loopback data listeners. TEAM uses [smaller TLS records](TeamSslEngineFactory.java) for Java consumers. INGEST uses the standard TLS engine for the operator so that it can accept full producer batches. The two listeners enforce the same ACLs. [team_kafka.py](team_kafka.py) copies records independently of the Bronze writer. It starts at each destination end offset and checks the source range and returned offsets. If a gap occurs, preserve both logs and investigate before resuming. Never reset offsets or reformat the data directory to clear an error.

The existing runtime is private. Keep its configuration, logs, keys, data and issuer outside Git. For a fresh installation start alongside the prepared source before it loses its earliest messages. Use Python 3.11 with cryptography, kafka-python 2.2.15 and JDK 11. Extract the official Kafka 2.13-3.9.2 binary distribution from the [Apache archive](https://archive.apache.org/dist/kafka/3.9.2/) into the private directory after checking its SHA-512. The first run selects a free loopback port. Update the instructions if it differs. Preserve the roster in P2, P3, P4 order. Set READER2, READER3 and READER4 to their respective Linux logins.

```bash
# Initial preparation only, from the repository root
umask 077
K="$HOME/global-risk-radar/team-kafka-v1"
mkdir -m 700 "$K" || exit 1
cp role_a/{team_kafka.py,team_reader.py,team_audit.py,TeamSslEngineFactory.java} "$K/"
cd "$K" || exit 1
# Extract the verified distribution here before compiling
mkdir -p team-classes
javac --release 11 -cp 'kafka_2.13-3.9.2/libs/*' -d team-classes TeamSslEngineFactory.java
```

The team connector directory on HDFS is `/user/yp2933_nyu_edu/global-risk-radar/team-kafka-deps-v2`. Its four files are kafka-clients 3.9.2, commons-pool2 2.11.1 and the Spark Kafka SQL and token provider JARs for 3.5.3 / Scala 2.12. The reader verifies the pinned bundle hash. Grant only the three teammates read access to files and traversal on the necessary directories.

For a planned stop, run `touch STOP` in the **team** directory and wait for the supervisor and broker to exit. Before resuming, inspect the logs, move the marker aside and keep the existing directory. Confirm the source is running and no other team process owns the directory. The CA and service certificates last 60 days. Plan a coordinated rotation before expiration.

```bash
cd "$HOME/global-risk-radar/team-kafka-v1" || exit 1
umask 077
export PYTHONPATH="$HOME/global-risk-radar/pilot/run-gg2dpjlc/deps/kafka_client.zip"
: "${READER2:?}" "${READER3:?}" "${READER4:?}"
nohup nice -n 10 python3 -u team_kafka.py "$READER2" "$READER3" "$READER4" >>owner.log 2>&1 </dev/null &
echo $! > owner.pid
# After BROKER_READY and MIRRORED in owner.log
python3 -u team_audit.py
```

Inspect `owner.log`, `broker.log` and `health.json`. The heartbeat alone cannot prove the mirror is current. Check lag against the source with [team_audit.py](team_audit.py). The audit compares the overlapping retained range at a point in time and checks group isolation. For a failed connection check the host, service and certificate first. Never disable TLS verification.

## Deployment evidence · 2026-12-12 UTC

These are observations on the Dataproc master under the Person 1 reader identity. Independent checks by Persons 2–4 are [pending](access-matrix.csv).

| Topic | Before new slot | Added | Audited interval | Lag |
|---|---:|---:|---:|---:|
| Events | 6,347 | 913 | [0, 7260) | 0 |
| Mentions | 14,001 | 1,879 | [0, 15880) | 0 |

At 03:37:13 UTC the audit verified all 12 reader rules and confirmed that the P1 reader was denied the P2 group. There were no reader write grants. The SHA-256 digests matched on both brokers over length-prefixed offsets, timestamps, keys and values. At 03:37:37 UTC Spark validated all 23,140 payload hashes with zero buffer overflow errors in the final reader log.

```text
MIRROR_OK grr-live-core-v1-events 0 7260 lag 0 sha256 510c0d86eec634f79c011f91f189545ba39a0fb260cb4802bb19cdf93f468023
MIRROR_OK grr-live-core-v1-mentions 0 15880 lag 0 sha256 9535a148a21cce75de53ee617c68afc7e5c997faf594c103fd3b3df7be289421
GROUP_ISOLATION_OK P1 denied access to P2 group
TEAM_SPARK_OK local-1797046636207 {'grr-live-core-v1-events': 7260, 'grr-live-core-v1-mentions': 15880}
```

During commissioning, the Java reader retried full-sized TLS records. Applying the smaller TLS record limit to the producer connection also interrupted mirroring. After separating the listeners, the mirror resumed from its existing offsets and caught up all 2,792 new messages. This validates recovery for that interruption. A multi-account drill and an end-to-end dashboard latency measurement remain open.

The source Bronze Spark process for slot 20261212033000 received SIGKILL after writing its receipt. The cause was undetermined. Restarting the owner service with its original state published that receipt with zero new sends. The next slot 20261212034500 published successfully under application `local-1797046537810`. Both slots have completion markers after HDFS manifest verification.
