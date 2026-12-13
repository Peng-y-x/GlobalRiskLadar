# Fresh live completion proof

Checked **December 11, 2026 at 10:38:06 PM EST** (2026-12-12T03:38:06.874310+00:00).

**Result: `LIVE_HDFS_COMPLETION_RECHECK_OK`.**

| Scope | Months | Reconciled input rows |
|---|---:|---:|
| Core: Events + Mentions | 31 | 413,017,610 |
| GKG | 9 | 39,921,994 |
| Total | 40 feed/month groups | 452,939,604 |

All **1,189 releases** were covered by the successful independent full consumer, `application_1788279331828_16131`. Its status is `HISTORICAL_INDEPENDENT_CONSUMER_OK`.

The new check read live HDFS manifests and verification markers, validated the exact expected month sets, checked all monthly core proof hashes, and checked every referenced Silver and GKG association/coverage file for existence and recorded byte size. It checked **1568 Silver files** and **1152 association/coverage files**.

This is a fresh proof/inventory recheck. The earlier independent full data scan already passed; it was not rerun for this check. Input totals include retained quarantined inputs. Successful completion does not assert that every source calendar day was present or every input was accepted.

## All 31 core months

| Month | Input rows | Quarantined | Current files checked | Result |
|---|---:|---:|---:|---|
| 2022-06 | 1,436,181 | 0 | 32 | PASS |
| 2022-07 | 10,699,357 | 0 | 32 | PASS |
| 2022-08 | 10,555,271 | 0 | 32 | PASS |
| 2022-09 | 10,875,832 | 0 | 32 | PASS |
| 2022-10 | 10,261,981 | 385 | 32 | PASS |
| 2022-11 | 8,890,923 | 0 | 32 | PASS |
| 2022-12 | 9,061,190 | 0 | 32 | PASS |
| 2023-01 | 10,620,930 | 0 | 32 | PASS |
| 2023-02 | 10,184,191 | 0 | 32 | PASS |
| 2023-03 | 13,124,643 | 0 | 32 | PASS |
| 2023-04 | 17,724,511 | 0 | 32 | PASS |
| 2023-05 | 17,869,237 | 0 | 32 | PASS |
| 2023-06 | 16,340,182 | 0 | 32 | PASS |
| 2023-07 | 15,110,782 | 0 | 32 | PASS |
| 2023-08 | 15,042,038 | 0 | 32 | PASS |
| 2023-09 | 15,534,930 | 0 | 32 | PASS |
| 2023-10 | 19,092,937 | 0 | 32 | PASS |
| 2023-11 | 16,917,288 | 0 | 32 | PASS |
| 2023-12 | 14,390,630 | 0 | 32 | PASS |
| 2024-01 | 14,636,856 | 0 | 32 | PASS |
| 2024-02 | 14,777,351 | 0 | 32 | PASS |
| 2024-03 | 14,856,519 | 0 | 32 | PASS |
| 2024-04 | 14,892,831 | 0 | 32 | PASS |
| 2024-05 | 14,894,203 | 0 | 32 | PASS |
| 2024-06 | 13,595,011 | 0 | 32 | PASS |
| 2024-07 | 13,844,742 | 0 | 32 | PASS |
| 2024-08 | 13,807,831 | 0 | 32 | PASS |
| 2024-09 | 13,554,207 | 0 | 32 | PASS |
| 2024-10 | 14,644,406 | 0 | 32 | PASS |
| 2024-11 | 12,924,057 | 0 | 32 | PASS |
| 2024-12 | 12,856,562 | 3 | 32 | PASS |

## All 9 GKG months

| Month | Input rows | Quarantined | Current files checked | Result |
|---|---:|---:|---:|---|
| 2023-08 | 4,753,792 | 75 | 64 | PASS |
| 2023-09 | 4,568,713 | 85 | 64 | PASS |
| 2023-10 | 4,694,952 | 70 | 64 | PASS |
| 2023-11 | 4,448,008 | 107 | 64 | PASS |
| 2023-12 | 4,069,797 | 97 | 64 | PASS |
| 2024-01 | 4,280,272 | 95 | 64 | PASS |
| 2024-02 | 4,282,904 | 114 | 64 | PASS |
| 2024-03 | 4,487,452 | 90 | 64 | PASS |
| 2024-04 | 4,336,104 | 131 | 64 | PASS |

All **9 GKG coverage months** are also present.

## Exact HDFS proof

```text
/user/hk4469_nyu_edu/global-risk-radar/historical/grr-compressed-release.FoaTPgyj
```

`_SUCCESS` matches the canonical SHA-256 of `release.json`. `_VERIFIED` matches the same release and the canonical SHA-256 of `consumer_verified.json`.

```json
{
  "consumer_sha256": "4466cdb49374c3a54220bce6558ca5e732e69b2c27a2b4677bd51d7cd9172262",
  "release_sha256": "b44aab0d2747640975b6712d4095253c4ec3ea93d84b88240f3c132729645757"
}
```

The completed consumer report is saved locally as `artifacts/historical-completion-20261211/independent-consumer.json`. The fresh machine-readable result is `artifacts/historical-completion-20261211/live-recheck.json` and the complete month table is `artifacts/historical-completion-20261211/monthly-proof.csv`.

No data was rewritten or published by this check. Git publishing remains on hold.
