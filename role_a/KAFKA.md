# Shared Kafka v2 on NYU Dataproc

## Team quick start

Use your own NYU login on `nyu-dataproc-m`. Update the repository on `main`. Choose one of the commands below. The first is the bounded cross-account check for Persons 2–4.

```bash
git pull --ff-only origin main
python3 role_a/shared_yarn.py --source replay-a09
```

Expect `TEAM_PROFILE_OK`, a YARN application ID and `SHARED_YARN_OK` with your personal output path. Report the ID, role, path and UTC time to Person 1. Never share PEM files. This exercise is limited by Kafka retention. Ask P1 for a fresh replay ID after expiry.

| Use case | Command from the repository root |
|---|---|
| Drain live Events and Mentions into your own HDFS area | `python3 role_a/shared_yarn.py` |
| Read a new owner-launched replay | `python3 role_a/shared_yarn.py --source replay-<run-id>` |
| Isolated reread of retained records | Add `--query check-02` to select a new output and checkpoint |
| Enroll for a direct Kafka client | `python3 role_a/team_reader.py` |
| Use a verified canonical release for Silver | Follow [LIVE.md](LIVE.md) and filter on release_id |

Each YARN command runs Spark Structured Streaming AvailableNow. Reuse its query name to resume from the last durable checkpoint. The first offset is earliest retained. Unavailable offsets fail the job. The HDFS directory is `/user/<linux-login>/global-risk-radar/shared-v2/<source>/<sorted-feeds>/<query>`. It contains the user's deliveries, Bronze table and checkpoint. The canonical publisher is a separate owner-only mode. Never combine Kafka and published Delta records in the same scoring run.

### Kafka clients

The private bootstrap list for this installation is `192.168.1.70:43491,192.168.1.70:33849,192.168.1.70:39651`. Use the endpoint in the generated profile after a rebuild. Both master clients and YARN workers can reach the broker listeners on the private network. The old `127.0.0.1:46923` mirror is retired.

The issuer and the client check each other's local Linux UID over a Unix socket. The client generates its own key and sends only its public key. The certificate lasts 24 hours. Run enrollment again to renew before a new direct client session. The YARN wrapper creates a private temporary profile per submission and localizes that job's short-lived credentials with Spark files. The standard master profile is `~/.grr-team-v2/consumer.properties` for Kafka and `~/.grr-team-v2/spark.json` for local Spark. Absolute master paths in that JSON do not exist on worker hosts. Use the YARN wrapper there.

| Principal | Topic access | Consumer group prefix |
|---|---|---|
| P1 reader | Read grr-v2-* | grr-p1- |
| P2 reader | Read grr-v2-* | grr-p2- |
| P3 reader | Read grr-v2-* | grr-p3- |
| P4 reader | Read grr-v2-* | grr-p4- |
| Producer | Write and describe project topics | None |

Person 2 can read a message directly after enrollment. Other readers must use their own group prefix.

```bash
cfg="$HOME/.grr-team-v2/consumer.properties"
/usr/lib/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$(sed -n 's/^bootstrap.servers=//p' "$cfg")" \
  --consumer.config "$cfg" --group grr-p2-console \
  --topic grr-v2-live-events --from-beginning --max-messages 1
```

## Topic contract

| Topic | Partitions | Contents |
|---|---:|---|
| grr-v2-live-events | 8 | GDELT Events keyed by event ID |
| grr-v2-live-mentions | 8 | Mentions keyed by event ID |
| grr-v2-live-gkg | 4 | Reserved. GKG remains in historical scope |
| grr-v2-replay-{id}-events / mentions / gkg | 8 / 8 / 4 | Separate topics per run and enabled feed. GKG uses the provider's GKG record ID |
| grr-v2-dlq | 3 | Safe incident metadata keyed by slot or run. Test records carry an explicit marker |

Values follow [Bronze v1](HANDOFF.md#bronze-v1-fields). Decode `raw_b64` to the original TSV bytes including line endings and verify `payload_sha256`. Use `record_id` for stable identity and topic, partition and offset for delivery identity. Preserve available_utc, ingested_utc, sent_utc, producer_run_id and the separate simulated scheduled_utc. Keep original event time from the raw fields for scoring. Ordering is per key within a partition. Transport is at least once. The Delta writer records malformed envelopes with a reason and fails on conflicting hashes. For missing source pairs and failed sends, inspect the owner's deferred.json, gaps.json, SQLite ledger and associated DLQ records. Retry the original verified slot and inspect its receipt before treating the gap as resolved.

Three Kafka 3.9.2 KRaft processes run on one master under the owner account. Each has an independent log. Private TEAM listeners require mutual TLS and use a smaller TLS packet size for Spark. Controller and inter-broker connections use separate loopback TLS listeners. Automatic topic creation and unclean leader elections are disabled. Replication factor is 3, minimum ISR is 2 and sends use acks=all. Retention is seven days. Plan shorter replay and recovery windows. This configuration tolerates a single broker process outage. It shares a host, disk and account quota, so it cannot tolerate loss of that master. There is no system-wide startup service or public endpoint.

## Owner operations

The active private runtime is `$HOME/global-risk-radar/kafka-v2`. Do not reinitialize it, change the roster order, remove data or copy secret material into Git. Preserve the old v1 broker and checkpoint for audit. The owner live publisher holds the same lock as the previous writer.

```bash
cd "$HOME/global-risk-radar/kafka-v2" || exit 1
umask 077
export PYTHONPATH="$HOME/global-risk-radar/pilot/run-gg2dpjlc/deps/kafka_client.zip"
python3 shared_check.py
tail -n 5 feed.log
grep -E '^LIVE_YARN_COMMIT|^PUBLISHED_V2' publish.log | tail
```

Monitor the cluster heartbeat, broker membership, end offsets, live heartbeat, deferred slots, available disk and HDFS quota. The supervisor restarts an exited broker. Investigate a missing issuer, repeated writer failure or stale source before resuming. The operator and CA certificates last 60 days. Rotate them in a coordinated maintenance window. Use `shared_check.py --failover` only for a scheduled drill with all replicas synchronized. It intentionally stops one owned broker and writes a tagged test message to the DLQ.

For a controlled stop, create `live/STOP` to stop the producer at a slot boundary and `STOP_PUBLISH` to drain the current writer. Wait for both recorded PIDs to exit. Then create `STOP` to shut down the three brokers. For a restart inspect logs, move stop markers aside and confirm no previous process is running. Set READER2, READER3, READER4 to the approved Linux logins in order. Run only the commands needed for the stopped services.

```bash
: "${READER2:?}" "${READER3:?}" "${READER4:?}"
nohup nice -n 10 python3 -u shared_cluster.py "$READER2" "$READER3" "$READER4" >>cluster.log 2>&1 </dev/null &
echo $! >cluster.pid
# Wait for a new TEAM_READY line and verify with shared_check.py
nohup nice -n 10 python3 -u shared_feed.py live >>feed.log 2>&1 </dev/null &
echo $! >feed.pid
nohup nice -n 10 python3 -u shared_publish.py serve >>publish.log 2>&1 </dev/null &
echo $! >publish.pid
```

Fresh installations require an unused mode-0700 working directory, the original live start anchor, an existing Bronze v1 Delta table and its named HDFS read permissions. Copy the shared Python modules, shared_drill.sh, team_kafka.py, team_reader.py, TeamSslEngineFactory.java, live.py, live_broker.py, producer.py, stream.py, bronze.py and verify_stream.py. Use JDK 11, Python 3.11, cryptography with UTC certificate fields, kafka-python 2.2.15, Spark 3.5.3 / Scala 2.12 and Delta 3.3.3. Verify the [Apache archive](https://archive.apache.org/dist/kafka/3.9.2/) SHA-512 before extracting kafka_2.13-3.9.2. Compile with `javac --release 11 -cp 'kafka_2.13-3.9.2/libs/*' -d team-classes TeamSslEngineFactory.java`. The pinned reader bundles are under the owner HDFS project root in team-kafka-deps-v2 and team-2024-v1. Fresh installations select new internal ports. A lost broker data directory requires recovery, never an automatic reformat.

## Replay for Persons 1, 2 and 4

Person 1 runs the producer in the private runtime. Other users consume with their own credentials. Use a fresh ID per attempt. The default sample comprises the first ten lines from each of ten verified source ZIPs in five paired slots from March 25, 2024, 00:00 to 01:15 UTC, end exclusive. To reconstruct `sample/`, copy the [verified bundle](HANDOFF.md#1-verify-the-team-bundle) reference/manifest.txt and archives into it, keeping the original ZIP names.

```bash
python3 shared_feed.py replay test-02 --speed 100 --rate 200 --drill
bash shared_drill.sh test-02 recovery-v1
```

For normal replay omit `--drill`. Set `--manifest`, `--archives`, `--start`, `--end`, `--feeds` and `--limit 0` for a complete verified range. Use 1x, 10x and 100x for D07, with stress toward 1000x only after checking capacity. A run directory contains READY.json, trace.jsonl and the ledger. READY is written after confirmations and flush. The drill also records expected.json and adds ten duplicate deliveries. Its verifier checks payload hashes, all offsets and checkpoint completion. Feed counts exclude deliberate duplicate injections. Separate actual send and acknowledgment times from provider and simulated clocks. Measure consumer backlog and score and dashboard commit times separately before making throughput or freshness claims.

## Observed on December 12, 2026 UTC

All checks below ran under Person 1. The issuer has a four-login allowlist. [P2 independently verified two cycles](../docs/parsing-scoring/SHARED_KAFKA_V2.md) and [the bounded replay](../docs/parsing-scoring/B10_A09_INTEGRATION.md). P3 and P4 still need to return Kafka results. No one else's login was used. See the [access matrix](access-matrix.csv).

| Check | Observed evidence |
|---|---|
| A07 live | From slot 02:00 through 14:30 inclusive, 51 paired releases, 102 source ZIPs verified, 36,537 Events and 86,830 Mentions. All 123,367 rows matched the send ledger and HDFS manifest counts, with no duplicate offsets or unresolved source failures in this window. |
| A08 replay | Runs a09 and repeat2 matched the frozen reference for all 100 IDs, their order and hashes. Configured 100x, capped at 200 messages/s. The five-slot sends took 36.429 s and 36.454 s, averaging 2.745 and 2.743 acknowledged records/s. A09 deliberately added ten duplicates after the measured portion. |
| A09 interrupted application | `application_1788279331828_16427` raised DRILL_POST_MERGE_PRE_CHECKPOINT after the Delta merge. |
| A09 recovery | `application_1788279331828_16428` reused the same checkpoint. `application_1788279331828_16429` independently confirmed 110 matching delivery offsets, 100 canonical rows, 10 duplicates, zero quarantined, correct raw hashes and committed batch 0. |
| Live writer | Application `application_1788279331828_16431` published 12 slots at Delta version 17. Application `application_1788279331828_16432` published the next 24 at version 18. Application `application_1788279331828_16433` automatically published another 2,868 rows for the 14:45 slot at version 19. Earlier manifests remain pinned to their original versions. |
| Broker outage | Node 3 was gracefully stopped. With exactly two replicas in sync, the producer wrote a marked test record to grr-v2-dlq partition 1, offset 0. After automatic restart at 14:34 UTC the reader verified the same record and the check saw three replicas in sync for all 43 base partitions. |
| Authorization | The operator checked the exact ten ACLs, including no reader write grants. P1's reader succeeded in its own group and was denied access to the P2 group. |

The next observed 14:45 release brought the total to 52 paired slots and 126,235 records (37,301 Events and 88,934 Mentions). GDELT slot labels can lead the observed wall clock. Use sent_utc and the actual receipt times for operational timing.

The A09 checkpoint is `/user/yp2933_nyu_edu/global-risk-radar/shared-v2/replay-a09/events-mentions/recovery-v3/checkpoint`. The live checkpoint is `/user/yp2933_nyu_edu/global-risk-radar/shared-v2/live/events-mentions/bronze-v1/checkpoint`. Each has a sibling deliveries table. The replay Bronze output is private to that run. Live writes merge into `/user/yp2933_nyu_edu/global-risk-radar/live-core-v1/bronze_records`. The publisher verifies both source digests and reads each manifest back from HDFS after atomic rename.

The frozen manifest SHA-256 is `e951434cbe22bf8a0926a547769728c38b8195ba041cef88bf3503622c32e925`. Compare the reference file and expected_id_hash_pairs in the team bundle. Local producer traces record per-message timing. D07 still requires scoring, serving and dashboard observations to establish end-to-end latency or sustainable load.

The former source paused when the 05:30 Events archive returned HTTP 404. It later passed its original size and MD5 checks. The old Spark process received SIGKILL while catching up. The owner retired the old local service and moved ingestion to YARN. The first v2 live submission lacked executor credential localization. After correction the same checkpoint resumed and all 51 releases above reconciled. The personal reader certificate lifetime remains 24 hours. Service certificates are bounded by the CA expiry.
