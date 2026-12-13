> Status update, December 10: the original full job was killed by YARN and exited 1. The observations below are historical. See [HISTORICAL_RECOVERY.md](HISTORICAL_RECOVERY.md) for the new bounded recovery; full completion remains unverified.

# Formal 2024 historical processing — in progress

Account: `hk4469_nyu_edu`. Code is kept private; Git publication remains on hold.

The formal handoff is pinned to upstream commit `6ff29c8862ad36026ec97119ec4990ba23fc002d`. The source is `/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g`, Delta version 0, selected only through the frozen release allowlist. The team bundle is `/user/yp2933_nyu_edu/global-risk-radar/team-2024-v1`.

## Verified own-account reader results

The downloaded team bundle returned `SUMMARY_OK 1189 452939604 201743 9116` and `BUNDLE_OK 1189 releases`. The live releases.csv SHA-256 matched `3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680`.

March 25, 2024 core: **137,364 Events and 371,418 Mentions**.

`CONSUMER_OK gdelt-20240325-core-v1 application_1788279331828_15445`

March 25 GKG: **151,247 records**.

`CONSUMER_OK gdelt-20240325-gkg-v1 application_1788279331828_15446`

The reader-bootstrap process exited 0. These are the formal historical day counts, separate from the earlier November pilot and the 100-record replay sample. Python is 3.11.14 and PyArrow 16.1.0.

## Durable run and source provenance

Work directory: `/home/hk4469_nyu_edu/grr-history.39ybm3ZK`. The downloaded bundle and all logs remain there. The detached historical supervisor PID is 2897030; the reader-bootstrap PID was 2890025. The supervisor's current state is in `status.json` and its log is `history-controller.log`. Do not infer completion from a started process.

All 99 deployed source/configuration files were matched to their candidate SHA-256 digests. Actual deployed code archive SHA-256 is `4e012b2000c278105abeabd0c9998b7fa5b55966800c876a1365dbea8bea74d2`; candidate content originated from archive `c7f6c90ce7375a2ade3b822d77ff65c03b6a53cb2e71a5644e376d4d740239dc`. The deployed compression metadata differs; the individual file contents match. `deployment-manifest.json` preserves the mapping.

The supervisor rechecks the bundle and readers, audits the recorded stream, compares a 650-day synthetic native-window calculation with the existing native-join reference, processes the real March 25 pilot, and invokes a separate consumer. Only after these gates pass can it process the full inventory and run a separate full-output consumer.

## Historical semantics and boundaries

Core history starts June 28, 2022; evaluation is the reduced 2024 scope. Three excluded history dates and all listed source gaps stay missing. Source completeness requires the expected ZIP inventory with no upstream gaps, and any parser rejection makes that source day ineligible. Source bytes are checked against their payload SHA-256, stable IDs and original per-file ordered content digests. Accepted rows preserve an immutable Bronze-v0 pointer; rejected rows retain raw bytes.

Daily selection uses UTC day-end source cutoffs, with the provider slot/source timestamp availability proxy. It is a retrospective reconstruction, not evidence of original first observation or historical publication. Baselines use prior calendar windows with missing dates; current required-component gaps suppress scores. Historical window optimizations require one immutable feature version per region/date and are gated by native parity checks.

Outputs remain in a new owner-private HDFS namespace. Every step writes a new attempt path and publishes a create-only receipt after reconciliation. Consumers require the final `_VERIFIED` gate. No shared serving pointer is changed. Methodology/peer approval is pending, formal alerts remain disabled, and GKG is parsed for case coverage with its theme signal disabled.

**Current status:** the required readers, recorded stream audit, mathematical parity, real pilot and independent pilot consumer passed. The full historical run is active (03-full-history, PID 2937176). Full output is not yet verified complete. Consult RUN_STATUS.json and the remote status/log files for the latest observed stage.

Pilot update: the producer exited 0 after reconciling 660,029 rows. Core accepted all 508,782 records; GKG accepted 151,243 and quarantined 4, preserving their raw bytes. Produced 4,722 feature rows and 9,444 variant score-status rows. The 650-day numerical parity test passed. The separate pilot consumer is currently running; full history is still unverified.

The independent pilot consumer returned HISTORICAL_INDEPENDENT_CONSUMER_OK in application_1788279331828_15466, release SHA-256 39393e12bcb7bb96197894c3bcdc2477a14b5491d334452c809d2be01abd6336. It re-read and reconciled all 660,029 records and score tables. All four quarantines are invalid_utf8 source records. Both variants have null scores and thresholds for this one-day pilot, as required by the history gates. Full history remains pending.


Full-run progress observed at 2026-12-09 21:37 UTC: June 2022 committed 1,436,181 core rows, and July committed 10,699,357. No rejected core records in those batches. The complete inventory was validated through all 1,189 releases before parsing. The full local 240-test regression suite passed in 49.776 seconds outside the Windows sandbox after sandbox file-rename permissions blocked eight tests. The full historical producer and final independent consumer remain in progress; do not treat this as final completion.
