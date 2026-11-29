# Global Risk Radar — Role A Dataproc pilot

Role A tested whether the team could ingest GDELT records on NYU Dataproc and recover from an interrupted run without losing or duplicating rows. The two-day Events and Mentions backfill processed **384 source ZIPs and 1,083,284 rows**. A restart skipped the completed first day and downloaded zero files for that date. The run used Spark 3.5.3, Scala 2.12.18 and Delta Lake 3.3.3.

## Where to start

| If you want to… | Open | What you will find |
|---|---|---|
| Check a result against the actual run | `RUN_SUMMARY.txt`, `environment.txt` | Row counts, YARN application IDs, software versions, queue and HDFS quota |
| Build the Role B parser | `B-fixtures/`, `sample.tsv`, `lastupdate.txt` | Five original rows per feed, expected full-file counts, MD5 checksums and source URLs |
| Estimate archive size or inspect coverage | `census.tsv`, `manifest-gaps.tsv`, `census-info.txt` | File counts, compressed bytes and missing 15-minute intervals by source and period |
| Inspect historical sample measurements | `historical.tsv`, `capacity.tsv` | Per-file download time, row count, ZIP expansion, raw-line Parquet size and worker memory |
| Verify the two-day backfill | `backfill/`, `backfill-first.log`, `backfill-resume.log`, `backup.log` | Frozen input lists, per-file verification, date-level receipts, restart and backup checks |
| Trace a recovery test | `scripts/`, `lease-test.log`, `replay-envelopes.jsonl`, `streaming-proof.zip` | Executed code, worker-claim results, replay inputs, Delta data and streaming checkpoints |

## Role B parser handoff

Start with the three headerless TSV files in `B-fixtures/`. Each contains the first five lines from the **November 28, 2026, 23:00 UTC** release. Split on tabs and preserve empty fields, including trailing ones. After testing the parser on those fixtures, use the complete release to reconcile the following counts. Account for each input row as parsed or rejected with a reason.

| Feed | Rows in the fixture | Rows in the full source file |
|---|---:|---:|
| Events | 5 | 236 |
| Mentions | 5 | 906 |
| Global Knowledge Graph (GKG) | 5 | 424 |
| **Total** | **15** | **1,566** |

The complete pilot ZIPs and decompressed TSVs are in the HDFS `sample/` directory. Run these commands from the NYU Dataproc terminal to locate them and read their verification table.

```bash
PILOT=/user/yp2933_nyu_edu/global-risk-radar/pilot/run-gg2dpjlc
hdfs dfs -ls "$PILOT/sample"
hdfs dfs -cat "$PILOT/sample/sample.tsv"
```

## What the recovery tests established

| Test | Interruption or input | Observed result |
|---|---|---|
| Download integrity | A ZIP was modified while keeping its size constant. | Checksum verification rejected it before any rows were staged. |
| Worker claims and Delta writes | Two workers competed for the same files. The winning run stopped after the Delta write and before the SQLite ledger update. | One worker acquired the lease. Recovery rejected the expired owner and reconciled all 1,566 unique source rows across three files. |
| Historical backfill | The run stopped after processing March 25, 2024. | March 25 contributed 508,782 rows and March 26 contributed 574,502. The restarted run skipped March 25. An independent backup read reconciled every source file. |
| Kafka and streaming checkpoints | Ten duplicate messages were added to 100 unique records. The Spark query stopped after merging into Delta and before committing its checkpoint. | Restarting the query reconciled all 110 input offsets and retained exactly 100 unique records. |

## Coverage and remaining team checks

The frozen inventory spans the first available release on February 18, 2015, at 23:00 UTC through an exclusive cutoff of November 28, 2026, at 23:15 UTC. It measures source availability. The receipts identify which files the pilot actually ingested. For capacity estimates, the team sampled 18 files across three GKG windows. Each window contributed one noon release from a median-volume day and one from a 95th-percentile day. The Parquet measurements describe a table containing raw record bytes. A typed Silver table needs its own measurement.

The pilot used a local SQLite ledger and a temporary Kafka broker inside one YARN container. The streaming query ran in local Spark mode in that container. Team acceptance still requires independent HDFS access for Role B, approved shared Kafka and PostgreSQL endpoints, and an agreed parser schema. The full two-day Delta backup is on the Dataproc node at `/home/yp2933_nyu_edu/global-risk-radar/pilot/run-gg2dpjlc/two-day-delta-backup.tar.gz`. Its checksum is in `two-day-backup.sha256`. The backup covers the two tested dates.
