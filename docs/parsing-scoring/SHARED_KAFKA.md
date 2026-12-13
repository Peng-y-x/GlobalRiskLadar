> Superseded transport status: shared-v2 migration is verified; see [current v2 proof](SHARED_KAFKA_V2.md). Earlier v1 endpoint failures and stale-slot counts below remain dated evidence. Current live-calibration and scientific approval gates are still open.

> Follow-up, December 12 at 07:27 UTC: three independent polls passed; upstream slots remain stale. The live query contains only December 12 records, zero prior baseline dates and no coverage/snapshot registry. Certificate has about 23 hours left. See [verified live scoring prerequisites](LIVE_SCORING_READINESS.md).

# Shared Kafka parser integration â€” December 12, 2026

**Person 2 shared Kafka access and private parser integration are verified. Fresh quarter-hour source updates are currently blocked upstream.** Observed at 02:05 AM EST / `2026-12-12T07:05:23.872282+00:00`.

The independent team reader enrolled `hk4469_nyu_edu` as `grr-p2` on `nyu-dataproc-m` and verified both real retained topics with mTLS and payload SHA-256 checks:

```text
TEAM_PROFILE_OK grr-p2 127.0.0.1:46923 group prefix grr-p2-
TEAM_SPARK_OK local-1797056700772 {'grr-live-core-v1-events': 11452, 'grr-live-core-v1-mentions': 27228}
```

The separate private pipeline consumed **11,452 Events + 27,228 Mentions = 38,680 records**, with **zero transport quarantine and zero parser quarantine**. It persisted **38,680 unique typed observations**. All original payload hashes and parser source lineage matched in independent Spark readbacks. It produced **962 provisional regional score/status rows**. Numeric live scores remain null because complete live coverage and an approved intraday snapshot registry have not been supplied. Formal alerts and live thresholds remain disabled.

| Poll | Unique typed inputs | Independent consumer | Result |
|---|---:|---|---|
| 1 | 38,680 | `local-1797058059393` | PASS |
| 2 | 38,680 | `local-1797058845836` | PASS |

The second poll reused the Kafka and parser checkpoints and added no duplicate observations or scores. No new topic offsets arrived between these polls. This verifies checkpoint reuse with an unchanged source; it does not establish fresh-slot delivery or multi-account recovery.

## Source freshness requires Person 1

Freshness checked again at `2026-12-12T07:06:01.141637+00:00`:

| Kafka topic | Latest retained provider slot UTC | End offset, exclusive |
|---|---|---:|
| grr-live-core-v1-events | 2026-12-12T05:15:00+00:00 | 11,452 |
| grr-live-core-v1-mentions | 2026-12-12T05:30:00+00:00 | 27,228 |

Latest published Bronze slot: **`2026-12-12T05:15:00+00:00`**. Its manifest is `/user/yp2933_nyu_edu/global-risk-radar/live-core-v1/manifests/20261212051500.json`. Kafka can lead reconciled Bronze, so these are separate boundaries. The supervisor heartbeat is not proof that the upstream source is current. A new 15-minute release reaching this parser has not yet been observed.

Person 1 needs to inspect the source producer/writer and mirror health and restore new slot delivery using the existing state. This integration has read-only shared Kafka permissions. It does not alter the owner service, checkpoint, broker identity or source Bronze table. Do not combine these Kafka rows with published Bronze as a second input to the same parser run.

Copyable handoff (not sent):

> P2 shared Kafka and parser passed: 11,452 Events / 27,228 Mentions, all hashes matched; two polls kept 38,680 unique typed rows with no quarantine or duplicates. Reader Spark ID: local-1797056700772. At 07:06 UTC Dec 12, Kafka Events was still at 05:15 UTC, Mentions at 05:30 UTC, and published Bronze at 05:15 UTC. Could you check the live producer/writer and mirror for fresh 15-minute slots?

## Private runtime and restart boundary

Work: `/home/hk4469_nyu_edu/grr-shared-kafka.kzutvw2_r3`.

HDFS root: `/user/hk4469_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.kzutvw2_r3`.

Kafka checkpoint: `/user/hk4469_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.kzutvw2_r3/checkpoint`.

Parser checkpoint: `/user/hk4469_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.kzutvw2_r3/silver/checkpoint`.

The coordinator was running with status `WAITING_FOR_NEXT_15_MINUTE_POLL` when checked. It targets **900-second poll starts**, executes one local Spark stage at a time and reuses persistent checkpoints. Processing time can delay the next poll; this is not an end-to-end latency guarantee. It checks account storage and stops on stage failure instead of blindly retrying. It is a private single-host client, with no reboot auto-start.

Certificate expiry: **December 13, 2026 at 01:24:50 AM EST** (`2026-12-13T06:24:50+00:00`). The coordinator checks certificate lifetime before each cycle and pauses when less than 15 minutes remain. Renewal must occur under your own account using the upstream reader; restart with the same work/root/checkpoints and new controller log filenames. No automatic credential renewal was configured. Keep `~/.grr-team-v1/` private; keys and client profiles are not copied into this project.

Outputs are visible only through committed receipts and the exact Delta versions they name. Use `/user/hk4469_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.kzutvw2_r3/silver/commits/` and the corresponding `typed_observations`, `parse_audit` and `risk_scores` versions. Do not serve the latest physical table during an unfinished batch.

Code archive SHA-256: `c12d5ead0459a2ad7389cef0ef9636b782a774ca3fe0db3e19d337138b6c3d7e`. The native archive and all **111 source files** were checked. Upstream Kafka reader and guide commit: `d668254ef693912dc9287540666146638e95418a`. Kafka connector bundle and both Delta JAR hashes are pinned by the coordinator.

The initial missing dependency and subsequent Spark temp-view session error were fixed before this successful run. Their failed private namespaces and logs were preserved and are excluded from these results. No upstream data or completed historical outputs were replaced. The new wrapper uses the foreachBatch DataFrame's own Spark session for its temporary view, matching the upstream ingestion behavior.

Proof is saved in `artifacts/shared-kafka-20261212/`. No commit, push, pull request, teammate message or canonical serving publication was performed. Git publishing remains on hold; methodology and team acceptance remain pending. Historical processing remains independently complete.

## Local regression closeout

All **254 tests passed in 49.820 seconds**, exit 0. The installed source files match the native integration candidate. Final observed runtime was `INDEPENDENT_CONSUMER_RUNNING` at `2026-12-12T07:17:48.151341+00:00`, with no error and at least two independently verified cycles. Exact validation and runtime records are in `artifacts/shared-kafka-20261212/`.
