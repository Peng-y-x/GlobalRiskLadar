> Completion update, December 11: the full historical run and independent consumer passed for 452,939,604 inputs across 1,189 releases. All 31 approved old core copies were retired after verification; GKG and coverage are complete. See [HISTORICAL_COMPLETION.md](HISTORICAL_COMPLETION.md). Publishing remains on hold. The earlier checkpoint narrative below is preserved as history.

> Verified GKG storage update: the real 151,247-row probe passed in separate producer `application_1788279331828_15948` and consumer `application_1788279331828_15949` applications. All 26 logical columns and every regenerated JSON hash matched. Stored bytes fell from 2,778,886,832 to 607,176,418 (78.15% smaller). The GKG continuation is enabled after core migration. Full-history completion and final consumer remain pending.

# Historical storage migration — private progress snapshot

Full historical GKG and final full-release verification remain pending. Publishing is on hold.

The user approved the exact 31-directory replacement plan, bound to manifest SHA-256 `914dd117876067dc9ee0f5923b99a9aa12efc2860f2f6de1b9a2d32a70d3a7f8`. Each old monthly Silver directory may be permanently retired only after an independent all-column equality/content-digest check and commitment of its compressed working reference. Bronze inputs, feature/score outputs and pilots are excluded.

Observed verified and registered months: **2022-06, 2022-07, 2022-08**. Observed retired old copies: **2022-06, 2022-07, 2022-08**. Active stage in this snapshot: `2022-09-produce`. Account headroom at this observation: **32.067 GiB**. This is a point-in-time snapshot, not the final result.

The detached Dataproc controller is `/home/hk4469_nyu_edu/grr-storage-migration.FoaTPgyj/storage_migration.py`. Its `migration-status.json`, `controller-approved.log` and HDFS retirement receipts preserve execution evidence. A fresh consumer must verify all 452,939,604 inputs across 1,189 releases before completion can be claimed.

The GKG continuation is gated by a separate real-data 151,247-row storage probe. It is enabled only after both producer and independent consumer succeed. See [GKG storage and reader](GKG_STORAGE_LAYOUT.md). Logical fields remain available through the pinned reader; physical encoded GKG Parquet has a different layout and must not be treated as the complete logical table.

Operational sources, exact user approval, reviewed manifest and observed receipts are preserved in `artifacts/storage-migration-20261210/`. The earlier compression trial report describes its earlier checkpoint. New candidate scripts are installed for review; their existence does not establish full-run success. No Git commit, push or pull request was made.
