# B10 isolated Kafka / Spark bridge

This bridge adds actual Kafka ingestion and Spark Structured Streaming with distributed Delta state. It uses Person 1's unchanged Bronze decoder and immutable merge logic behind `scripts/run_bronze_cdf.py`, then reads Bronze inserts through Delta change data feed. Parsing/geography execute on Spark partitions; rolling aggregation and scoring use native Spark expressions.

The private NYU verification uses a loopback-only test broker and separate `spark-submit --master local[2]` processes on the Dataproc master. It does not establish a shared team broker, YARN execution, a continuously operated deployment, peer-account acceptance or calibrated alerts. Source-clock replay is explicitly labelled `replay`.

## Components and publication boundary

- `run_bronze_cdf.py`: creates a fresh owner-private Bronze table with CDF enabled before its first write, then runs the existing Kafka-to-Bronze stream. Existing Person 1 tables are untouched.
- `run_stream_bridge.py`: consumes insert-only Bronze CDF with a dedicated checkpoint; writes parse audit, immutable typed observations and native rolling scores into Delta.
- `verify_stream_bridge.py`: separate Spark consumer checks exact committed versions, replay/status/support parity, Kafka offsets, duplicate reconciliation and six snapshot/numeric golden cases.
- `verify_stream_raw.py`: supplemental separate Spark consumer compares raw V/S/T with the frozen reference and exports a small readable score sample.
- `run_private_stream_drill.py`: owns the isolated test broker, connector hashes and test process cleanup. It performs ingestion, deliberate post-score/pre-receipt failure, checkpoint restart, duplicate resend, no-op restart and independent consumer readback.

One active coordinator owns each root. `query_contract.json` pins source/clock/endpoints, coverage, mode, policy and deployed code digest. Each epoch first writes an immutable plan with cutoff/endpoints and snapshot-registry Delta version. `state_receipts` pin the typed-state version used for a retry. Audit and score appends use stable `txnAppId`/epoch `txnVersion`, so a retry cannot append a second copy of that batch. Durable work checkpoints cut the query graph between rolling features, scoring and the endpoint union.

The tables are separate Delta transactions. **A score batch becomes readable only when its create-only `commits/<epoch>.json` receipt exists.** Consumers open the exact Delta versions named there and filter by epoch. Do not serve the latest physical table directly: it can contain the intentionally uncommitted write from a failed batch. Keep the root, query contract, checkpoint and transaction namespace together. A new checkpoint requires a new root/query namespace.

Delta CDF must be enabled at the source before relevant commits; it is not retrospective. The bridge stops on updates/deletes and directs historical source corrections to B11. Retain source log/CDF history until all consumers are beyond it. This implementation makes no source-retention or shared-service configuration changes.

## Running a bounded verification

Prerequisites: NYU Spark 3.5.3, Java, installed `/usr/lib/kafka/bin`, access to the validated private A09 snapshot, Delta 3.3.3 JARs with the pinned hashes, H3/jsonschema dependencies and `kafka-python==2.2.15` in the task environment. The controller downloads hash-pinned Spark Kafka JARs from Maven Central into its own task directory. It installs no global packages.

Use a fresh work directory and fresh owner-private HDFS root for every drill. Do not point the controller at an existing production table. Preserve all logs after failure.

```bash
PYTHONPATH="$WORK/deps" python3 scripts/run_private_stream_drill.py \
  --work "$WORK" --snapshot "$A09_LOCAL_SNAPSHOT" \
  --root "$NEW_PRIVATE_HDFS_ROOT" --code-sha256 "$DEPLOYED_ARCHIVE_SHA256" \
  --delta-jars "$PINNED_DELTA_JAR_DIRECTORY" \
  --expected-scores "$FROZEN_REFERENCE_JSONL" --endpoints "$FROZEN_ENDPOINTS_JSON"
```

This command is the implemented interface; prerequisites and exact executed values are recorded in `B10_STREAM_ACCEPTANCE.json` and the local evidence archive. It is not a turnkey shared-cluster installation command.

## Operational clock and snapshot registry

Without `--endpoints`, `run_stream_bridge.py` accepts only `--data-mode real`. A rate-source tick drives processing-time batches (15 minutes by default) even when Bronze has no new inserts. The epoch plan pins the current UTC quarter-hour endpoint and actual cutoff before any output writes. This long-running clock path requires operational acceptance; the bounded drill verifies source-clock replay.

Supply `--coverage` only with verified complete intervals; absence means incomplete coverage. Supply `--snapshot-uri` for a Delta registry with `snapshot_json string` rows containing immutable validated B10 snapshots. The epoch pins the registry version; each region/slot selects only a snapshot available by its cutoff. A missing or stale target suppresses numeric scoring. Snapshot generation and real historical coverage remain necessary before this can yield real calibrated scores.

Outputs retain `rolling_24h`, UTC slot, cutoff, support counts, raw V/S/T, standardized drivers, contributions, model, baseline identity, state version and reasons. Intraday thresholds/crossings stay null and formal alerts stay disabled. The distributed row is a versioned Delta bridge contract with flat support/driver columns; the earlier bounded JSON B10 contract remains retrievable and unchanged. Internal IDs differ by implementation; parity compares logical region/endpoints and values.

The existing `intraday.v1.proposed.json` is preserved because its digest identifies earlier releases. Its historical adapter-status note is superseded by this report; no mathematical parameter was changed.

## API references

The checkpoint and foreachBatch behavior follows the [Spark 3.5.3 Structured Streaming guide](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html). See Delta's [change data feed](https://docs.delta.io/delta-change-data-feed/), [streaming](https://docs.delta.io/delta-streaming/) and [idempotent transaction options](https://docs.delta.io/delta-batch/) documentation. The executed fixture and pinned versions remain the evidence for this project's behavior.

## Verified December 8 result

All six NYU stages passed their expected exits. After the deliberate exit-1 post-write failure, restart produced one committed batch with 113 score-status rows. Kafka had 120 deliveries, 100 canonical records, 20 duplicates and zero quarantine. No-op restart added no duplicate scores. The separate consumer passed six native snapshot/numeric cases. A supplemental consumer matched all 339 raw V/S/T values within 1e-9; maximum absolute error was 4.440892098500626e-16. A downloaded-copy Arrow reader reconstructed the pinned Delta logs and matched all counts/keys and values.

The test broker stopped cleanly. Source rows cover five short March 2024 slots and yield null provisional real-data scores because complete coverage/baseline history is absent. Numeric fixture cases remain separate. The first attempt was killed with exit -9 before the intended fault. A 3-GiB NYU user-slice limit was confirmed, although the kill cause was not conclusively diagnosed. A 1-GiB driver plus distributed intermediate checkpoints passed the full rerun. Original and rerun logs are retained.

See [acceptance](B10_STREAM_ACCEPTANCE.json) and [copied Delta schemas/readback](B10_STREAM_READBACK.json). The executed code archive digest is `89a70197cfa781aa2bf4b4f5e2f2b359cd1806d64e1347b3d2a52165e6e19882`; the downloaded results archive digest is `b00f8c1e3bff61f63abe3180f526ae56793a41a9d596b7d09c603e717bf9006a`.
