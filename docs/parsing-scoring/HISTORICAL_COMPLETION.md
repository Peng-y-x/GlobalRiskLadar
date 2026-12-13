# Historical processing completion — December 11, 2026

The remaining technical historical work is complete. A separate native Spark consumer verified **452,939,604 original input rows across 1,189 frozen releases**. This is an owner-private retrospective reference. Methodology is draft, formal alerts remain disabled, and Git publishing remains on hold.

| Feed | Input rows |
|---|---:|
| Events | 109,609,788 |
| Mentions | 303,407,822 |
| GKG | 39,921,994 |
| Total | 452,939,604 |

All **31 core months / 413,017,610 inputs** were compressed, independently checked for complete logical-row equality and original per-file content digests, registered in the new working catalog, then retired under the approved exact 31-directory plan. All 31 old target directories are now absent. Upstream Bronze, feature/score outputs and pilots were excluded from that retirement authorization.

All **9 GKG months / 39,921,994 inputs** were processed. Their 26-column logical view retains every field; the physical encoding regenerates the deterministic large JSON from retained typed inputs with a pinned decoder. The final consumer checked every regenerated JSON hash. Use the [GKG logical reader](GKG_STORAGE_LAYOUT.md) rather than interpreting encoded physical Parquet as the complete logical table.

## Verified outputs

| Output | Rows |
|---|---:|
| Daily core features | 3,797,066 |
| Core component baselines | 15,188,264 |
| Persistence baselines | 3,797,066 |
| Score/status rows, both variants | 7,594,132 |
| GKG article-region/day associations | 110,271,296 |
| GKG region/day coverage | 2,665,469 |

There are **172,316 numeric core scores** and **18,724 numeric core thresholds**. Eligibility and warm-up gates intentionally leave other values null. GKG scores and thresholds remain null while the theme dictionary is unapproved. Quarantine retains **388 core** and **864 GKG** inputs; they are included in the reconciled input totals.

The independent consumer checked all 40 Silver groups, all 31 feature outputs, all 9 GKG association outputs, all 9 GKG coverage outputs and the core persisted tables. It checked row reconciliation, persisted file sizes, logical schemas, GKG regeneration hashes, score bounds, uniqueness, threshold history support, draft status and disabled alerts.

## Exact release and evidence

Verified HDFS root:

```text
/user/hk4469_nyu_edu/global-risk-radar/historical/grr-compressed-release.FoaTPgyj
```

Use its `release.json`, `_SUCCESS`, `consumer_verified.json` and `_VERIFIED`. Source metadata snapshots in earlier run roots preserve lineage; their old retired core URIs are not current working references. Use the final release manifest.

Consumer application: `application_1788279331828_16131`.

Release SHA-256: `b44aab0d2747640975b6712d4095253c4ec3ea93d84b88240f3c132729645757`.

Consumer SHA-256: `4466cdb49374c3a54220bce6558ca5e732e69b2c27a2b4677bd51d7cd9172262`.

Pinned release code ZIP: `/home/hk4469_nyu_edu/grr-storage-migration.FoaTPgyj/release-code.zip`.

Code ZIP SHA-256: `6b2da70a9e5f68d80044385e2d901d054fe1f979a80775e32b0adf17de9b9613`.

Storage catalog: `/user/hk4469_nyu_edu/global-risk-radar/historical/grr-storage-migration.FoaTPgyj`.

Source: `/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g`. The frozen source inventory and Delta v0 snapshots remain the processing basis.

The account has approximately **86.75 GiB free** after processing. Compressed core Silver is 234.67 GiB and encoded GKG Silver is 152.54 GiB. These are persisted physical sizes, not forecasts.

Exact observed evidence and the full consumer report are preserved under `artifacts/historical-completion-20261211/`. All **249 local regression tests** passed before execution; the completion closeout changes documentation and evidence only.

## Remaining owner actions

Technical backfill completion does not approve scientific policy, fill known source gaps, establish historical first-seen/publication times, approve the GKG theme set or establish shared production streaming. Methodology review, teammate consumer acceptance/access and shared deployment remain team decisions. No teammate permissions were changed. No Git commit, push, pull request, merge or canonical serving publication was performed. The working branch is `parsing-scoring`.
