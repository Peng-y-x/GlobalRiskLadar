# D02 · Serving release handoff

## Repeat the local drill

Use Python 3.11 and Docker Desktop. From the repo root, use the [dashboard environment](../dashboard/README.md) and run

```bash
.venv/bin/python -m pip install -r requirements-serving.txt
.venv/bin/python -B -m unittest discover -s tests/serving -v
.venv/bin/python tests/serving/drill.py
```

The drill starts its own temporary postgres:16 container on a random loopback port and stops it on exit. It ignores GRR_DASHBOARD_DSN. Two immutable synthetic bundles stay under ignored outputs/d02. The two test labels identify separate publication attempts with identical data. No shared credentials are required. Use Docker's local postgres:16 image or allow the first pull.

## Local evidence · December 13, 2026

Mac, Python 3.11, Docker PostgreSQL 16.16, D01 fixture d01-fixture-v1-928425a106. Captured from the disposable database drill.

```text
PARQUET_OK 11 tables 43056 rows
POSTGRES 16.16 (Debian 16.16-1.pgdg13+1)
ROLE_AND_MIGRATION_OK
STAGE_AND_SWITCH_FAILURE_OK
PARITY_REPLAY_ROLLBACK_OK d02-bdda907f91465d64d97d458346810ffaf4f8e89bd849320a8371fd8a448b2326 d02-abdbc86958a90931d30c02360b8cf122667823b261d87bea89c20cf56d52fbba
D02_OK
```

The test applied 003 twice, rejected a corrupted Parquet file and unknown activation, denied Person 4 direct updates and function execution, and injected failure after COPY. A reader on a second connection saw A during an uncommitted switch to B and after rollback. Both releases matched their logical hashes after publishing B. Replaying B left 86,112 total rows across two releases. Republishing A restored the previous pointer. The Bronze pointer stayed empty in this disposable database.

## Person 1 review and publication boundary

This is a proposed migration for review. No shared schema was changed. Do not publish these synthetic bundles on the course database.

1. A database administrator applies role_a/001_namespaces.sql and role_a/002_team.sql only during initial setup. Apply role_a/003_dashboard.sql after both with psql -X -v ON_ERROR_STOP=1. The session must be able to assume grr_migrator.
2. The dashboard uses serving.dashboard_current, separate from serving.active_release. Each dashboard SQL partition holds one Parquet dataset with a release ID, natural key and JSONB payload. Geometry is in asset_cells. The manifest contains file and logical SHA-256 checksums, row counts, model IDs, source hashes, window and code version.
3. The existing CLI export builds only the D01 fixture. For a local export and integrity check, use the commands below. The optional code suffix identifies local uncommitted development.
4. On an isolated test database with the migrations installed, configure GRR_DASHBOARD_DSN privately for the migrator and run the stage command. Keep the bundle path durable on the staging host. The registry records a file URI. The migrator verifies all SQL rows before committing validated status. No pointer moves during staging.
5. The designated publisher uses its own authorized connection for activation. Capture the current ID before switching. Rollback uses the same activation command with the previous validated ID. Only the publisher has the function grant. The migrator owns the objects. No additional rights are needed by grr_p4.
6. Readers select the pointer once per request, then pass that release ID to every query on serving.dashboard_rows. Keep prior releases. See the [D03 launch instructions](../dashboard/README.md#d03--published-snapshots) for both release readers.

```bash
export PYTHONPATH=src
bundle=$(.venv/bin/python -m grr.serving.publication export outputs/d02 --code-version "$(git rev-parse HEAD)-local")
.venv/bin/python -m grr.serving.publication verify "$bundle"
# Migrator, isolated database only
.venv/bin/python -m grr.serving.publication stage "$bundle"
# Publisher, separate authorized connection to the same isolated database
.venv/bin/python -m grr.serving.publication activate "$(basename "$bundle")"
```

The manifest detects changes against a known ID. It does not authenticate the producer. Input data is limited to compact synthetic snapshots, with separate 2026 country drivers and a 2024 asset evaluation window plus surrounding history. Historical private exports will require a separately reviewed mapping.
