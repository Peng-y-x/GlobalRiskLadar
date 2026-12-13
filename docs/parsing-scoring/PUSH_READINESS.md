# Review-branch readiness — December 12, 2026

**Ready for the authorized review-branch commit, push and draft pull request.** Repository: `Peng-y-x/GlobalRiskLadar`; branch: `parsing-scoring`. Merging and canonical serving publication remain subject to team approval. The machine-readable pre-push check records the state at the time it ran.

## Current verification

- **273 tests passed against the exported staged tree in 42.115 seconds**, including v2 broker/topic/role restrictions, legacy health compatibility and multi-partition freshness checks.
- **Two native shared-v2 cycles passed**, including new records through the same private Kafka/parser checkpoints, independent Spark consumers, payload hashes, contiguous ranges on all 16 partitions, uniqueness and reconciliation.
- Recent canonical source files matched the independently verified private parser inputs by complete line sequence and SHA-256 content digest. See [the v2 execution report](SHARED_KAFKA_V2.md) and [sanitized proof](evidence/shared-v2-integration.json).
- The earlier missing handoff-verifier dependency is now explicit and pinned. Shared launch paths are configurable/current-account scoped; recovery-specific paths remain clearly documented. See [launcher prerequisites](LAUNCHERS.md).
- The synthetic B08 fixture was losslessly compressed from 27.6 MB to 11.7 MB; its consumers read gzip directly and its decompressed hash is unchanged. Credentials, environments, datasets, logs and backups remain excluded.

The final source inventory, secret-pattern/syntax/link scan and Git-state checks are in `evidence/prepush-validation.json`. Earlier QA documents retain dated test counts; this document and the v2 report describe the current source state.

## Remaining limits

Fresh transport and parsing do not supply current 2026 calibration history/coverage, scientific approval, GKG theme approval or peer-account acceptance. Numeric live scores remain null and all formal alerts remain disabled. Existing 2022–2024 historical processing is complete and unchanged. The new reader certificate expires as recorded in the v2 report; renewal is an explicit action. Pushing the branch will not change HDFS permissions or publish a serving release.
