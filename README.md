# Global Risk Radar

**[2026 calibration data and team handoff](docs/handoffs/calibration-2026-12-14.md)** · Read the verified 189-day Events and Mentions history on Dataproc, then use the separate December 14 live index. Person 2 owns the scoring snapshots. The frozen 2024 evaluation and benchmark replays stay separate.

Use `main` for the 2024 evaluation and live GDELT ingestion. This repository contains the code, data contracts, verification results and team instructions. The Bronze tables, full release index and Spark dependencies are on **NYU Dataproc HDFS**. Sign in with your own course account to read them.

**Shared Kafka v2** · Sign in to the NYU Dataproc master and run `python3 role_a/shared_yarn.py --source replay-a09` for a bounded read on YARN. Use `python3 role_a/shared_yarn.py` for live Events and Mentions. See the [Kafka guide](role_a/KAFKA.md) for personal certificates, client settings, checkpoint paths, replay runs and recovery evidence. The old loopback mirror has been retired.

**Shared PostgreSQL and delivery checks** · From the Dataproc master use `bash role_a/team_db.sh check 2` with your own person number. The [December 13 handoff](docs/handoffs/person1-2026-12-13.md) explains the catalog, private development areas, snapshot verification and recovery evidence. The frozen data files remain in HDFS.

## Start with your role

| Owner | First step | What to share |
|---|---|---|
| Person 2 · Parsing and scoring | [Read historical Bronze](role_a/HANDOFF.md). For live input choose [Kafka](role_a/KAFKA.md) or [published Delta](role_a/LIVE.md). Use the [Bronze field definitions](role_a/HANDOFF.md#bronze-v1-fields) for both. | Two `CONSUMER_OK` lines, `LIVE_CONSUMER_OK` with YARN IDs, and `SHARED_YARN_OK` with your own output path. Then share Silver paths and eligible scoring dates. |
| Person 3 · PortWatch validation | Check [coverage and gaps](role_a/COVERAGE.md) and [excluded dates](role_a/formal/closeout/excluded.csv). Start with March 25–26, 2024 UTC. | Agreed evaluation dates, missing-data policy and Baltimore case window. |
| Person 4 · Dashboard and benchmarks | [Run the local D01 fixture dashboard](dashboard/README.md). Follow the [recorded replay audit](role_a/HANDOFF.md) and review [live run evidence](role_a/live-verification.json) and the [SQL schema](role_a/001_namespaces.sql). | `PORTABLE_STREAM_OK`, environment versions and which results came from live tests. |
| Person 1 · Ingestion and recovery | Maintain the [historical pipeline](role_a/formal/README.md), [live writer](role_a/LIVE.md) and [recovery tests](role_a/RECOVERY.md). | Published manifests, read checks and [access status](role_a/access-matrix.csv). |

## First read on Dataproc

For a new checkout, run the following on the Dataproc master. If you already have the repository, update your local `main` and start at the [team bundle check](role_a/HANDOFF.md#1-verify-the-team-bundle).

```bash
git clone https://github.com/Peng-y-x/GlobalRiskLadar.git
cd GlobalRiskLadar
python3 role_a/verify_handoff.py
```

1. Expect `SUMMARY_OK 1189 452939604 201743 9116`. This checks the Git copy of the historical summary.
2. [Download and verify the team bundle](role_a/HANDOFF.md#1-verify-the-team-bundle). Keep the same shell open. The commands set `B` and `R` for the readers.
3. Choose the [historical reader](role_a/HANDOFF.md) or [live reader](role_a/LIVE.md). Use the scripts in this checkout and the verified JARs from the bundle. Write downstream outputs and checkpoints in your own workspace.

## Shared data

Use full paths. Parent directories allow traversal. Person 1 runs the three brokers, live producer and canonical writer. Teammates have read access and separate consumer groups. The HDFS readers work independently of Kafka client enrollment.

| Dataset | HDFS path | How to use it |
|---|---|---|
| Team bundle | `/user/yp2933_nyu_edu/global-risk-radar/team-2024-v1` | Verified JARs, frozen index and recorded replay |
| Historical index | `/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g/closeout/releases.csv` | Select dates and follow each daily `release_json` at Delta version 0 |
| Live manifests | `/user/yp2933_nyu_edu/global-risk-radar/live-core-v1/manifests` | Process each verified JSON once, including late arrivals |
| Live Delta table | `/user/yp2933_nyu_edu/global-risk-radar/live-core-v1/bronze_records` | Pin the manifest's Delta version and filter by `release_id` to isolate one batch |

**Keep the evaluation frozen.** The [historical release](role_a/formal/closeout/summary.json) contains 452,939,604 rows across warm-up, 2024 Events and Mentions, and the Baltimore GKG case. All 366 evaluation dates were released. July 3 and September 1 each lack one paired time slot. Keep missing days distinct from zero counts. Exclude live rows and [pilot data](Role_A_Project_Files/README_en.md) from the evaluation.

## Verification

The [owner's historical checks](role_a/evidence/team-verification.json) and [two live batches](role_a/live-verification.json) document successful reads and a clean restart. The [team Kafka audit](role_a/KAFKA.md) records the shared YARN restart test and group isolation. P2 verified the [historical inputs](docs/parsing-scoring/HISTORICAL_COMPLETION.md) and [two streaming cycles](docs/parsing-scoring/SHARED_KAFKA_V2.md). See P3’s [retrospective results](reports/person3/c08-comparisons/README.md) for support limits. The [delivery record](docs/handoffs/person1-2026-12-13.md) tracks remaining peer checks and the backup seal. For older experiments and environment setup, see the [ingestion guide](role_a/README.md).

Run the offline checks from the repository root with Python 3.11.

```bash
python3 role_a/verify_handoff.py
python3 -B -m unittest discover -s role_a
python3 -B role_a/producer_checks.py
```
