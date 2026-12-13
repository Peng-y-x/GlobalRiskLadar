> Latest live update, December 12: shared-v2 migration and two fresh-data checkpoint cycles passed. See [current v2 verification](docs/parsing-scoring/SHARED_KAFKA_V2.md). The stale-v1 observations below are historical; current calibration and team approvals remain separate gates. The review branch and draft pull request are authorized; merging and canonical serving publication remain subject to team approval.

# Global Risk Radar — parsing and scoring

This work is on **`parsing-scoring`**, based on `9b504c2b1e2b69b0cb1bbf8fd208ff4e409f85fe` in [Peng-y-x/GlobalRiskLadar](https://github.com/Peng-y-x/GlobalRiskLadar). It implements typed GDELT parsing, data quality, geography, private Silver datasets, daily features, baselines, risk scoring, streaming and late-data repair.

This branch is prepared for a draft pull request and teammate review. A branch push does not merge the code or publish a canonical serving release.

## Current results and limits

- **Historical processing is complete:** 31 core months and 9 GKG months, reconciling 452,939,604 inputs across 1,189 frozen releases. See [historical completion](docs/parsing-scoring/HISTORICAL_COMPLETION.md) and [the independent completion proof](docs/parsing-scoring/LIVE_COMPLETION_PROOF.md).
- **Parser and scoring tests pass.** The latest pre-push validation is recorded in [push readiness](docs/parsing-scoring/PUSH_READINESS.md). Earlier ticket documents retain their dated test counts.
- **Shared-v2 Kafka and private parsing are verified:** 2 complete cycles, 180,000 unique records, no quarantine or duplicates. See [current v2 execution](docs/parsing-scoring/SHARED_KAFKA_V2.md).
- **Fresh live delivery has resumed:** the private parser matched canonical source digests through `live-20261212193000`. The old v1 endpoint is retired.
- **Live calibration remains missing:** no complete current coverage or current same-slot baseline registry was supplied. Historical 2022–2024 data does not fill the required 2026 window. Scores remain provisional and formal alerts disabled.
- **Team review remains open:** methodology/geography decisions, GKG theme approval and teammate acceptance are not established by passing implementation tests.

## Set up and review

1. Follow [local setup](docs/parsing-scoring/SETUP.md) and use `requirements-local.txt` in an isolated Python 3.12 environment.
2. Read the [contracts](contracts/parsing-scoring/README.md) and [methodology review](docs/parsing-scoring/METHODOLOGY_REVIEW.md).
3. Use the [checklist](docs/parsing-scoring/CHECKLIST.md) for implementation and outstanding acceptance items.
4. Read [launcher prerequisites](docs/parsing-scoring/LAUNCHERS.md) before any cluster command. Historical jobs require a separate pinned upstream handoff checkout; deployment-specific recovery scripts are not generic setup commands.

The original five-row source samples remain in `Role_A_Project_Files/B-fixtures/`. Deliberate synthetic fixtures are in `tests/fixtures/`; the large B08 fixture is losslessly compressed and read directly by its consumers. Generated tables, environments, logs, credentials and local artifacts are excluded from Git.
