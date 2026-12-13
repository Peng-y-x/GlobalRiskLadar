> Completion update, December 11: the full historical run and independent consumer passed for 452,939,604 inputs across 1,189 releases. All 31 approved old core copies were retired after verification; GKG and coverage are complete. See [HISTORICAL_COMPLETION.md](HISTORICAL_COMPLETION.md). Publishing remains on hold. The earlier checkpoint narrative below is preserved as history.

> Execution update, December 10: the approved 19.6 GiB failed attempt was removed. The full July compression trial passed; originals remain intact. The final verified replacement and consumer results are in [historical completion](HISTORICAL_COMPLETION.md). The observations below describe earlier stages.

> Latest status, December 10: core readback passed for 413,017,610 inputs. Full GKG processing stopped at the 500 GiB HDFS quota; the full release remains incomplete. This earlier quota failure was subsequently resolved; see [historical completion](HISTORICAL_COMPLETION.md).

# Historical processing recovery - in progress

The original full producer did not finish. Its YARN application `application_1788279331828_15467` was killed at **2026-12-09 23:33:09 UTC** (6:33 p.m. New York time). The exact diagnostic was `Application application_1788279331828_15467 was killed by user yarn at 192.168.1.70`. It does not explain the YARN user's reason. This is separate from the configured five-hour application lifetime; the application was killed earlier. The original pipeline exited 1 and its final consumer did not run.

Five committed core months, June through October 2022, account for **43,828,622 inputs**. October includes **385 rejected Mentions** retained in quarantine. The earlier real pilot and its independent consumer passed, and the original 240-test local suite passed. The full historical dataset is not yet verified.

## Recovery behavior

The new candidate changes job scheduling and adds explicit prior-run lineage. The parser and numerical scoring formulas are unchanged. Each producer job exits normally after two newly saved checkpoints. A separate owner-private supervisor starts the next job only after a normal checkpoint exit. Any nonzero exit stops the supervisor; it does not automatically retry an administrative kill or another failure.

The original output root is preserved. Before reuse, the recovery validates the original code and contract, source allowlist, release dates, per-day row and distinct-ID counts, file sizes, per-file row counts and original ordered content digests. A new Silver receipt records its original root, receipt hash, contract hash and code hash. Reused rows keep their original provenance. New producer outputs and receipts are written to a separate root.

This candidate must pass its own March 25 producer, 650-day mathematical parity check and fresh pilot consumer before any full recovery batches. All full inputs and final score tables must then pass the fresh final consumer. Only `_VERIFIED` and a successful final consumer establish completion. A running process or a batch checkpoint is not full completion.

## Locations

Account: `hk4469_nyu_edu`.

New work: `/home/hk4469_nyu_edu/grr-history-recovery.BaVrMsfj`.

New HDFS root: `/user/hk4469_nyu_edu/global-risk-radar/historical/grr-history-recovery.BaVrMsfj`.

Original work: `/home/hk4469_nyu_edu/grr-history.39ybm3ZK`.

Original HDFS root: `/user/hk4469_nyu_edu/global-risk-radar/historical/grr-history.39ybm3ZK`.

Code archive SHA-256: `e93d3d1ba9931efe50d9e6c39e00d3d4b42fb66cf1cd2b97e50ecbbbee5292b6`. All 100 deployed source/configuration file contents matched the local candidate hashes. Five local recovery-control tests passed. The source release inventory and data scope remain the same, with 1,189 releases and 452,939,604 inputs.

Check the new work's `status.json`, `history-controller.log`, per-job logs and `pipeline-exit.txt`. `RUN_STATUS.json` in the local artifact directory is a dated observation, not a live cluster connection.

Current observation: the team bundle recheck exited 0 and the recovery pilot is running. Full recovery, final consumer and final result review remain pending. Git publication remains on hold. Methodology is still draft, GKG is coverage-only pending dictionary approval, and alerts are disabled.

## December 10 quota stop and partial core readback

The recovery pilot and fresh pilot consumer passed (application_1788279331828_15601, release SHA-256 02347a8fcd838287416309c69fed370001ecd49b4f481da7e040bc12c0dd4990). Thirty-three bounded jobs then exited normally. Batch 034 committed warm-up coverage but failed writing the first historical GKG month because the account's 500 GiB HDFS quota was exceeded. No automatic failure retry occurred. The original five-hour lifetime was not the cause of this new failure.

A separate read-only Arrow audit re-read persisted core and score outputs and exited 0: 413,017,610 core inputs across 915 daily releases and 31 source months, 388 quarantined rows on 2022-10-26 and 2024-12-09, 3,797,066 feature rows, and 7,594,132 score/status rows. Core has 172,316 numeric scores and 18,724 numeric thresholds; GKG scores and thresholds remain null. Checks covered persisted row counts, score bounds/mode, disabled alerts and threshold warm-up. This does not replace the full Spark consumer, verify GKG outputs, or establish a complete historical release.

Observed account usage was about 498.4 GiB: original run 49.5 GiB, recovery 442.4 GiB, and other pilots/project data roughly 6.5 GiB. Within the recovery, core Silver occupies 416.015 GiB, the failed uncommitted GKG attempt 19.614 GiB, and features/scoring outputs about 6.75 GiB. Silver retains original field values and typed versions, making its representation large. No data has been deleted or moved. Full historical GKG processing (39,921,994 inputs) and final full consumer are pending approved storage capacity or a reviewed storage reduction.

Current status: WAITING_FOR_HDFS_STORAGE; full release remains incomplete and unverified. Git publication remains on hold.
