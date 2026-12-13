# Shared Kafka v2 migration — December 12, 2026

The private Person 2 pipeline is connected to **shared-v2** and has passed two complete Kafka → private Bronze CDF → typed Silver → independent-consumer cycles. New records were added through the same new v2 checkpoints, with no duplicates or quarantine. The migration itself did not stage, commit or push code, merge changes or publish a canonical serving release. The separate review-branch publication is authorized.

## Independent verification

| Cycle | Events | Mentions | Unique typed rows | Parser batches | Independent Spark consumer |
|---|---:|---:|---:|---:|---|
| 1 | 50,160 | 126,791 | 176,951 | 1 | `local-1797102912733` |
| 2 | 50,810 | 129,190 | 180,000 | 2 | `local-1797103668033` |

The incremental poll added **3,049 unique records**. All payload SHA-256 values matched; accepted/audit/source/transport counts reconcile. All 16 topic/partition ranges are contiguous, with eight partitions for each topic. Exact versions, offsets and immutable batch counts are in [the sanitized execution proof](evidence/shared-v2-integration.json).

The latest canonical source slot verified in the private parser is **`live-20261212193000`**: **650 Events + 2,399 Mentions**. The additional source check sorts each file's line numbers, verifies complete line sequences and reconstructs its SHA-256 content digest from record IDs and payload hashes. These match the published canonical manifest; the independent Spark consumer separately verified every private raw-payload hash. This establishes fresh source delivery and parsing for the recorded slots.

## Deployment and checkpoints

- Upstream reader/decoder commit: `9b504c2b1e2b69b0cb1bbf8fd208ff4e409f85fe`.
- Frozen deployed code ZIP SHA-256: `4bbe009617b88cf309409502fe22c4b12e27e53a729314a512feaf1819130968`.
- Private work directory: `/home/hk4469_nyu_edu/grr-shared-kafka.v2_5zo2WHcb`.
- Private HDFS root: `/user/hk4469_nyu_edu/global-risk-radar/streaming/grr-shared-kafka.v2_5zo2WHcb`.
- Kafka checkpoint: `<root>/checkpoint`; parser checkpoint: `<root>/silver/checkpoint`.
- Kafka topics: `grr-v2-live-events`, `grr-v2-live-mentions`; the profile uses three approved private brokers and the Person 2 read-only group prefix.
- Runtime at `2026-12-12T19:33:38.054959+00:00`: `WAITING_FOR_NEXT_15_MINUTE_POLL`, error `None`. Polling continues in the private supervisor, targeting 15-minute cycle starts; processing can extend that interval.

The migration uses Spark Structured Streaming on the Dataproc master with `local[1]`; it does not claim a new cross-node YARN test. The old retired-endpoint pipeline, its 31 verified cycles and its failed checkpoint remain preserved and are not merged into this new query. The source digest check compares canonical manifests as validation references; it does not add canonical rows as a second parser input.

## Health and remaining calibration gate

The v2 health command sampled the latest retained message in every partition, checked payload hashes and reported `feed_fresh=true` at `2026-12-12T19:31:00.546233+00:00`. `LIVE_INPUTS_BLOCKED` / exit 2 remains expected while calibration is missing; it does not indicate a broker failure when `feed_fresh` is true. Run:

```bash
python3 scripts/check_shared_v2_health.py --output "$HOME/v2-health-$(date -u +%Y%m%dT%H%M%SZ).json"
```

By default, the health command makes no calibration claim. Supply `--readiness` only with current independently validated coverage and registry evidence. It never generates credentials or enables alerts. The older `check_shared_live_health.py` default topic set is for the retired v1 service.

Live numeric scores remain null, outputs provisional, thresholds/crossings null and formal alerts disabled until complete current coverage and approved calibration inputs are supplied. This migration fixes the transport/adapter problem; it does not substitute 2022–2024 history for current 2026 same-slot baselines or approve methodology/GKG themes.

## Identity and local checks

The user explicitly approved v2 enrollment. Its private key stayed under `~/.grr-team-v2/`; no PEM/profile files were exported or added to Git. The reader certificate expires **`2026-12-13T19:02:35+00:00`**. The supervisor checks expiry and stops before it becomes unusable; renewal requires a separate approved action. The old v1 identity was preserved.

All **273 local tests passed in 66.658 seconds**, including v2 profile rejection and multi-partition health checks. Existing TLS/hostname validation, role restrictions, strict offsets, immutable query contracts, source hashes and checkpoint guards remain enabled. Publishing is on hold pending user approval.
