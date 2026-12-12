# Recovery evidence and joint test plan

## Recorded evidence

The [December 2 evidence](dataproc-evidence.json) covers the isolated component tests. The [December 9 closeout](formal/closeout/summary.json) covers the larger historical release. The two runs have separate scopes.

| Test | Observed result | Boundary |
|---|---|---|
| A05 commit interruption | Clean, pre-commit restart and post-commit restart each produced 1,566 rows at Delta v0 | Small canonical release |
| A07 live capture | 1,156 Events and 4,435 Mentions acknowledged | Private YARN broker, one observed slot |
| A08 replay | Five slots, 100 stable IDs, equal ordering, retry and restart checks | First ten lines of each verified source ZIP |
| A09 post-merge interruption | 110 deliveries, 100 unique IDs, 10 duplicates, 0 quarantined, batch 0 committed | Application `application_1788279331828_13773`, private broker and persistent HDFS checkpoint |
| PostgreSQL | Migration reapplied, reader write denied, interrupted publication retained previous pointer | Disposable instance and simulated roles |

Use [the read-only replay audit](HANDOFF.md) for the saved output. Events offsets are [0,50) and Mentions offsets are [0,60), both on partition 0. Payload hashes match the reference. Real-time service availability and end-to-end performance remain unmeasured in a shared environment.

## Joint replay · requires separate writable topics

The [shared live broker](KAFKA.md) lets teammates consume A07. Use those records for the A09 reader check with a separate checkpoint. For fault injection and replay, get separate writable topics and client settings from the service owner. Keep all replay records out of both live brokers. Shared PostgreSQL is still pending. Use ignored local configuration following [.env.example](.env.example). A07 covers Events and Mentions. GKG is scoped to the historical case. Person 1 owns the sink and checkpoint. Give readers access to the published output after validation.

From the repository root, reuse the downloaded `B` from the handoff. Set `GRR_DATA_ROOT` and `GRR_CHECKPOINT_ROOT` to distinct writable HDFS roots outside all releases. Use a fresh scenario and empty, authorized topics. Have the Delta and Spark Kafka JAR lists available and install kafka-python 2.2.15 for the producer. This example sends 100 messages once. It does not inject the ten duplicates.

```bash
scenario=replay-team-01
python3 role_a/producer.py replay --manifest "$B/reference/manifest.txt" \
  --archives "$B/archives" --state "$HOME/$scenario.sqlite" \
  --start 2024-03-25T00:00:00Z --end 2024-03-25T01:15:00Z \
  --run-id "$scenario" --release 20240325-first-5 --topic-prefix "grr-$scenario" \
  --limit-per-file 10 --speed 60 --max-rate 200 --broker "$GRR_KAFKA_BOOTSTRAP"
topics="grr-$scenario-events,grr-$scenario-mentions"
bash role_a/run_stream.sh "$scenario" "$topics"
```

The consumer drains available messages and stops. Inspect `$GRR_DATA_ROOT/$scenario/v1/bronze_records` and `deliveries` under the same version directory. The checkpoint is `$GRR_CHECKPOINT_ROOT/$scenario/v1`. For a controlled post-merge test, start a fresh scenario and run the consumer first with `--fail-after-merge`. Restart without that flag using identical roots and topics. Re-deliver the first ten reference records explicitly to reproduce the 110-delivery test. Retrying a producer that already recorded acknowledgements skips them. Reconcile IDs, contents, offsets, committed batch and quarantine before publication.

Person 2 compares batch and replay at identical availability cutoffs. Person 4 records offered and consumed rates, backlog, stage timings and release-pointer behavior. For I03, interrupt publication in a disposable schema and verify that readers keep seeing the previous complete version until the next validation passes. Record the owner, command, UTC times, application IDs, expected and observed results, and any unresolved gap.
