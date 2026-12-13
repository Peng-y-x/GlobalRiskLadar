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

## Shared A09 recovery on YARN

The [current Kafka guide](KAFKA.md) covers the shared endpoint, isolated replay topics, checkpoints, startup and incident evidence. Published 2024 releases and the earlier private fixtures remain unchanged. The [December 13 review](../docs/handoffs/person1-2026-12-13.md) covers the shared PostgreSQL catalog and the isolated interruption test.

Person 1 uses a fresh run ID with the owner scripts. Person 2 reads the named replay and compares batch and replay results at identical availability cutoffs. Person 4 records rates, backlog, stage times and publication behavior. Only the owner can inject duplicate messages, and the deliberate post-merge failure is limited to replay. The read-only validation command for everyone is `python3 role_a/shared_yarn.py --source replay-a09` from the repository root. Use a different user-owned query name for an independent reread while the records remain available.

For I03, rerun `bash role_a/db_acceptance.sh drill` in a disposable instance to verify stable reads and recovery. Record the owner, command, UTC times, application IDs, expected and observed results, and any unresolved gap.
