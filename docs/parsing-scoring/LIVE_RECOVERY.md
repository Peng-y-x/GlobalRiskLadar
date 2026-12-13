> Superseded transport status: shared-v2 migration is verified; see [current v2 proof](SHARED_KAFKA_V2.md). Earlier v1 endpoint failures and stale-slot counts below remain dated evidence. Current live-calibration and scientific approval gates are still open.

# Live recovery status — December 12, 2026

The Person 2 parser works. Shared-source recovery and current calibration remain blocked by owner access and missing data. Nothing has been published.

## Work completed

Added `scripts/check_shared_live_health.py`, a read-only check that separates fresh topic tails from successful reader execution. It checks both topics, provider/send timestamps, current readiness evidence, coverage, the baseline registry and certificate lifetime. Missing inputs produce `LIVE_INPUTS_BLOCKED` and exit code 2. The check never renews credentials, commits offsets, changes services or enables alerts. Seven targeted tests pass.

The native Dataproc run at **08:48:42 UTC** returned `LIVE_INPUTS_BLOCKED`, exit **2**, correctly identifying both stale topics, missing verified coverage and the missing/unchecked calibration registry. The source and readiness receipts are saved under `artifacts/live-repair-20261212/`.

The full local suite passed **261 tests in 50.548 seconds** outside the Windows sandbox. The initial sandbox attempt denied eight existing hard-link tests; they passed on the unrestricted rerun without changing their implementation.

The deployed parser's frozen source, checkpoint and transaction identities were preserved. The new check is an explicit diagnostic command, not a change to the active coordinator.

To run on Dataproc from a checkout containing this change, provide a freshly generated, independently validated readiness report using the fields in `evidence/live-readiness-20261212.json` (the committed example is dated and must not be reused as current green evidence), then run:

```bash
python3 scripts/check_shared_live_health.py --readiness /path/to/current-readiness.json --output "$HOME/live-health-$(date -u +%Y%m%dT%H%M%SZ).json"
```

Use the existing private Linux dependencies and shared identity. A nonzero blocked result is intentional until the underlying source/calibration conditions are repaired. No health result enables alerts or publishes a score.

## Current verified blockers

At **08:45:43 UTC**, Events still ended at `live-20261212051500` (offset end 11,452), and Mentions at `live-20261212053000` (offset end 27,228). The check samples each latest retained message; it does not identify which upstream service failed or establish continuous completeness.

At **08:46:36 UTC**, the independent consumer had completed **8 verified cycles**, but published Bronze still ended at `20261212051500.json`. Current input availability dates contain December 12 only, no prior calendar dates, no complete-window coverage evidence and no baseline snapshot registry.

Access checks from `hk4469_nyu_edu` returned:

```text
ls: Permission denied: user=hk4469_nyu_edu, access=READ_EXECUTE, inode="/user/yp2933_nyu_edu/global-risk-radar":yp2933_nyu_edu:yp2933_nyu_edu:drwxr-xr-x
stat: cannot statx '/home/yp2933_nyu_edu/global-risk-radar/live-core-v1': Permission denied
stat: cannot statx '/home/yp2933_nyu_edu/global-risk-radar/team-kafka-v1': Permission denied
```

This prevents discovery of unannounced shared paths and inspection/repair of Person 1's private services. It does not prove that no other history exists. Ask for an exact read-enabled handoff path; do not broaden permissions to private keys or checkpoints.

## Owner recovery request — prepared, not sent

> P2 is healthy (8 verified cycles, 38,680 records), but at 08:45 UTC Dec 12 the shared feed was still at Events 05:15 / Mentions 05:30, and Bronze at 05:15. Please inspect the source producer/writer and team mirror under your account, preserve the existing broker/checkpoints, and share the new-slot manifest and mirror audit. Please also share the exact read-enabled HDFS path for verified 2026 history/coverage or the current intraday baseline snapshot registry. My account cannot read your service directories.

Person 1 should follow the existing `role_a/LIVE.md` and `role_a/KAFKA.md` recovery procedure from the repository, inspect the logs/quota and determine the cause before restarting an owner service. Do not reset offsets or reformat broker state. This handoff does not claim that a restart alone will fix an unknown cause.

## Person 2 completion after the handoff arrives

1. Verify a genuinely new shared release and matching immutable Bronze manifest; compare offsets and payload hashes through the existing private parser.
2. Validate the supplied 2026 input versions, lineage and continuous coverage. The current 90-date same-slot window is September 13–December 11, with at least 60 valid days per region/component/UTC slot. A complete raw-data persistence chain reaches June 8, 2026. Existing approved snapshots may satisfy this without repeating raw backfill, provided their lineage and as-of bounds verify.
3. Build or validate snapshots with the existing draft intraday policy, then test in a new private query namespace. The current checkpoint contract is immutable: do not change its coverage or snapshot URI in place.
4. Independently reconcile counts, hashes, missing-data behavior and score arithmetic. Keep alerts disabled until methodology/threshold approval; keep Git publication on hold until user approval.

The current reader certificate expires **December 13 at 01:24:50 EST**. It remains valid now; no new credential was generated. Renewal before the December 15 presentation is still necessary and requires confirmation at that action.
