# Role A ingestion, recovery and operations

For the 2024 historical analysis use [the team handoff](HANDOFF.md), [coverage and exclusions](COVERAGE.md), [formal pipeline](formal/README.md) and [owner verification](evidence/team-verification.json). Run `python3 role_a/verify_handoff.py` to check the summary without the cluster. [Recovery instructions](RECOVERY.md) separate recorded results from the joint integration test. [December 2 evidence](dataproc-evidence.json) describes the earlier pilot and private broker.

For current GDELT Events and Mentions, start with [the live reader and operations guide](LIVE.md). The [initial run evidence](live-verification.json) records the first two Delta versions, a clean restart, the owner’s YARN read and historical regression checks. The live writer uses a private broker. Teammates can consume the [read-only Kafka mirror](KAFKA.md) on the master or read the published HDFS output.

## Reproduce the checked-in fixture

Use 64-bit CPython 3.11 and the pinned NumPy and PyArrow wheels for your platform. From the repository root:

```bash
python -m pip install -r role_a/requirements-fixture.txt
python role_a/doctor.py fixture
python role_a/fixture.py . /tmp/grr-fixture.parquet
python role_a/producer_checks.py
```

On Windows supply a writable local path in place of `/tmp/grr-fixture.parquet`. The producer checks use only the standard library. They create temporary deterministic ZIPs, test five-slot catch-up, missing-feed repair, send retry, interruption, replay ordering, speed validation and rate limiting. PyArrow round-trip checks expect 15 rows. When the doctor reports an incompatible interpreter, use a 3.11 virtual environment. Apple Silicon requires arm64 Python and matching wheels. Cluster JARs use Scala 2.12. Local Spark needs memory for Java as well as Python. The Parquet fixture can run without Java.

## Earlier pilot jobs · owner reproduction only

In the examples, `SRC` is the absolute path to the role_a folder from this checkout, on the Dataproc master. The original prepared pilot provides the verified archives, inventory, receipts and the exact JAR versions. A different account needs its own readable copies or approved read access. Use a new work directory for a fresh release. One coordinator on the master owns the release path and its SQLite ledger. The OS lock fences concurrent processes using the same ledger. Do not point different ledgers at one output namespace.

```bash
export SRC="$PWD/role_a"
export PILOT="$HOME/global-risk-radar/pilot/run-gg2dpjlc"
export WORK=$(mktemp -d "$HOME/global-risk-radar/role-a-XXXXXX")
python3 "$SRC/doctor.py" cluster --pilot "$PILOT" --evidence "$PILOT"
bash "$SRC/run_bronze.sh"
bash "$SRC/run_archive.sh"
python3 "$SRC/producer_checks.py" --pilot "$PILOT" --output "$WORK/producer-check.json"
```

The first command checks Python, architecture, disk, Java, Spark, connector versions and the six approved JAR hashes. The batch script verifies all ZIPs, stages Parquet, publishes a clean immutable Delta release, then runs fresh Spark processes in two fault namespaces. The pre-commit drill requires an empty ledger version and no Delta transaction. The post-commit drill requires an actual Delta log version and an unfinished ledger. Both recover against the same staged bytes. Readers use only a completed release manifest. A retry of the same frozen data reconciles the table, or fails on content conflict. Running two publishers from different hosts requires a shared coordinator and fencing before sharing their output namespace.

The archive script defaults to the hour immediately after the two completed March 25–26 pilot days. Change `GRR_ARCHIVE_NAME`, `GRR_RELEASE_ID`, `GRR_ARCHIVE_START`, `GRR_ARCHIVE_END` and `GRR_MAX_ZIP_BYTES` together for a different approved window. `GRR_ARCHIVE_FEEDS='gkg'` selects a GKG window. The compressed-byte budget, transient space and HDFS quota gate are checked before publication. The archive script preserves verified source files, supports retries, and reopens a backup containing the Delta log, its active Parquet files, frozen manifest, code, hashes, counts, source table and coverage. The backup verifier checks each payload hash, key, per-file count and ordered digest. Whole-archive retention also requires a file-count budget. Historical source availability and ingested coverage are different columns in the project census.

## Producer and streaming consumer · operator examples

The producer sends the exact bytes in `raw_b64`, with a SHA-256, stable record ID, UTC release slot, send timestamp, source identity, and replay/run metadata. Events and Mentions use the GDELT event ID as Kafka key. GKG uses its source record ID when included. The live demo scope covers Events and Mentions. Each producer owns its SQLite state file on persistent disk. Acknowledgements store topic, partition, offset and attempts. A gap or failed send holds back the discovery cursor. Later known slots can still be sent. Re-reading an acknowledged record skips it. A failure after Kafka acknowledgement but before recording it can redeliver a record. The streaming sink reconciles that case using the record ID. Use a distinct topic prefix, state database, query version and output namespace per live or replay scenario.

For an actual shared endpoint, set `GRR_KAFKA_BOOTSTRAP`, optional private Kafka client config locations from `.env.example`, the Delta and Spark Kafka JAR paths, and distinct HDFS data and checkpoint roots. Obtain the course-approved TLS and authentication configuration from the endpoint owner. Spark and kafka-python need their respective client property formats. The terminal examples below expect a shell with the pilot's kafka-python 2.2.15 package on the Python import path. Set `PYTHONPATH="$PILOT/deps/kafka_client.zip"` on the prepared master.

```bash
python3 "$SRC/producer.py" replay --manifest "$WORK/frozen-replay.txt" --archives "$PILOT/backfill-input/20240325" \
  --state "$WORK/replay.sqlite" --start 2024-03-25T00:00:00Z --end 2024-03-25T01:15:00Z \
  --run-id replay-01 --release 20240325-first-5 --topic-prefix grr-replay-01 \
  --speed 60 --max-rate 200 --broker "$GRR_KAFKA_BOOTSTRAP"
bash "$SRC/run_stream.sh" replay-01 grr-replay-01-events,grr-replay-01-mentions
```

Create `frozen-replay.txt` using `cp "$PILOT/backfill-20240325.txt" "$WORK/frozen-replay.txt"`. The producer selects the requested half-open time interval. The preceding command sends every row in that interval. To reproduce the 100-row drill, use the manifest under the HDFS handoff directory in `replay-reference/manifest.txt` and add `--limit-per-file 10`. The team bundle provides these same reference files under `reference/` and the required ZIP files under `archives/`. Reuse a replay run ID only with the same manifest and parameters. For live mode, use `live --discover --fetch`, a fixed `--start`, an advancing `--end`, a dedicated writable `--manifest` and `--archives` directory, and a live topic prefix. Each invocation reconciles up to the latest observed release. A frozen `--inventory` can populate old slots. Refresh the inventory for new missing intervals. The command is one bounded poll, suitable for repeated invocation. It exits 2 on unresolved inputs or deliveries.

The available-now streaming job starts at earliest on a new query and resumes an existing checkpoint thereafter. Its deliveries Delta table retains raw Kafka envelopes, offsets, and quarantine reasons. Exact repeated deliveries merge to one canonical row. A conflicting payload for a stable ID stops the batch. Investigate the retained audit before retrying. Keep the same query root and checkpoint on restart. Never reset a checkpoint while reusing its delivery-table transaction namespace.

## Isolated recovery and publication drills

```bash
export PYTHONPATH="$PILOT:$PILOT/deps/kafka_client.zip"
python3 "$SRC/live_probe.py" "$WORK"
bash "$SRC/run_stream_drill.sh" > "$WORK/stream-drill.log" 2>&1
bash "$SRC/db_drill.sh" > "$WORK/postgres.log" 2>&1
```

The YARN drill packages the course Kafka distribution for heterogeneous workers, starts a loopback-only KRaft broker on one executor, sends 100 verified historical rows plus 10 duplicates, and launches separate Spark processes. One stops after the Delta merge. Its successor uses the same HDFS checkpoint. A third process reads the Delta tables and reconciles the precise partition offsets and payload hashes. If a one-slot live capture exists, the same broker also receives it on separate topics. This exercise validates persistent HDFS state while the broker remains private to the drill.

The SQL migration defines group roles, four development schemas, versioned release metadata and a transactional publication function. The PostgreSQL test creates a disposable socket-only instance, reapplies the migration, tests four role-based reversible writes, refuses a reader write, interrupts a publisher transaction, checks the previous active release from another connection, then publishes the validated release. Its roles simulate account classes. A shared deployment needs a team-approved PostgreSQL endpoint, TLS CA/hostname, a migrator authorized to create the named objects and memberships assigned to real course principals. Never put credentials in the repository. Keep `sslmode=verify-full` for shared TLS connections.

## Outstanding team acceptance

- Collect peer application IDs and results in [the access matrix](access-matrix.csv). Permissions were checked from the owner account.
- Confirm service access, a clean-machine setup and a joint restart and publication test. The recorded snapshot can be evaluated independently.
- Preserve the exclusions and document any scope amendments. A full restore of the formal archive remains unverified.
