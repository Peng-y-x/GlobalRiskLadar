# Bronze coverage · 2024 release

The [formal closeout](formal/closeout/README.md) supersedes the pilot for analysis. The release index contains 1,189 daily entries across two data families. Core and GKG can share a date. The 2024 evaluation has 366 released dates, of which 364 have all 96 paired slots. Read the [handoff](HANDOFF.md) before choosing data.

| Phase | UTC window, end exclusive | Released days | Rows | Parquet bytes |
|---|---|---:|---:|---:|
| Core warm-up | 2022-06-28 to 2024-01-01 | 549/552 | 243,733,034 | 25,291,545,353 |
| Core evaluation | 2024-01-01 to 2025-01-01 | 366/366 | 169,284,576 | 17,588,925,938 |
| Baltimore GKG | 2023-08-01 to 2024-05-01 | 274/274 | 39,921,994 | 136,545,882,371 |

The release contains **452,939,604 rows** from **201,743 ZIPs** in **9,116 Parquet files**. The original 2020–2024 history and 2022–2024 evaluation remain broader than these data. Preserve this scope difference in the report. The [summary](formal/closeout/summary.json) includes counts by feed.

- Keep November 10–11, 2022 and March 23, 2023 missing during warm-up. [Excluded days](formal/closeout/excluded.csv) account for 180 failed downloads and 292 withheld files. Compute rolling eligibility by region.
- Flag July 3 and September 1, 2024 as partial. Each lost one paired slot, at 18:15 and 23:15 UTC respectively. See [core gaps](formal/closeout/core-gaps.tsv) and [GKG gaps](formal/closeout/gkg-gaps.tsv).
- The complete release index and file-level HTTP failures are in HDFS. The [published checksums](formal/closeout/SHA256SUMS) cover both files. The closeout compared Delta v0 file names and sizes, with row hashes verified at publication.

## Archived pilot and original proposal

The following tables document earlier experiments and their original planning targets. They overlap the formal run. Keep these rows out of formal totals. The pilot paths are owner references. Use the team bundle for the recorded A09 output.

### Pilot inputs and outputs

| Interval | Events files / rows | Mentions files / rows | GKG files / rows | Available output |
|---|---:|---:|---:|---|
| Mar 25, 2024, full day | 96 / 137,364 | 96 / 371,418 | Outside run | Pilot Delta and two-day backup |
| Mar 26, 2024, full day | 96 / 154,777 | 96 / 419,725 | Outside run | Same pilot Delta and backup |
| Mar 27, 2024, 00:00–01:00 | 4 / 9,932 | 4 / 16,526 | Outside run | Bronze v1, Delta version 0, verified backup |
| Nov 28, 2026, 23:00–23:15 | 1 / 236 | 1 / 906 | 1 / 424 | Bronze v1, Delta version 0 |

The March intervals cover all 196 consecutive quarter-hour slots for each core feed. Their 392 distinct source files contain 1,109,742 rows. The pilot stores `day, source_file, manifest_md5, line_no, raw_line`. The March 27 release uses the canonical record ID and payload schema described in [HANDOFF.md](HANDOFF.md). Consumers joining all 49 hours must account for the schema change at midnight on March 27. The five-slot Kafka recovery drill replays March 25 inputs and adds no historical coverage.

| Data product | Location on NYU Dataproc |
|---|---|
| March 25–26 pilot table, HDFS | `/user/yp2933_nyu_edu/global-risk-radar/pilot/run-gg2dpjlc/backfill-bronze` |
| March 25–26 verified backup, master filesystem | `/home/yp2933_nyu_edu/global-risk-radar/pilot/run-gg2dpjlc/two-day-delta-backup.tar.gz` |
| March 27 Bronze manifest, HDFS | `/user/yp2933_nyu_edu/global-risk-radar/releases/role-a-gPJry5/20240327-first-hour/release.json` |
| March 27 verified backup, HDFS | `/user/yp2933_nyu_edu/global-risk-radar/releases/role-a-gPJry5/backups/20240327-first-hour/verified-release.tar.gz` |
| November Bronze manifest, HDFS | `/user/yp2933_nyu_edu/global-risk-radar/releases/role-a-gPJry5/clean/release.json` |

The live probe separately acknowledged 5,591 Kafka messages from the December 2, 2026 release labeled 22:30 UTC. The streaming recovery result covers 110 test deliveries and 100 distinct historical records. The evidence records the private broker scope and its persistent HDFS checkpoint. See [dataproc-evidence.json](dataproc-evidence.json).

### Original scope and coverage at pilot time

| Planned interval | Feed | Quarter-hour slots | ZIPs listed by source | Missing source slots | Verified bulk coverage inside interval |
|---|---|---:|---:|---:|---|
| Jan 1, 2020 – Jan 1, 2025 | Events | 175,392 | 172,025 | 3,367 | 192 pilot ZIPs and 4 canonical Bronze ZIPs |
| Jan 1, 2020 – Jan 1, 2025 | Mentions | 175,392 | 172,025 | 3,367 | 192 pilot ZIPs and 4 canonical Bronze ZIPs |
| Nov 1, 2021 – Apr 1, 2022 | GKG | 14,496 | 14,494 | 2 | Capacity samples only |
| Aug 1, 2023 – May 1, 2024 | GKG | 26,304 | 26,297 | 7 | Capacity samples only |
| Jun 1, 2024 – Nov 1, 2024 | GKG | 14,688 | 14,686 | 2 | Capacity samples only |

The frozen census identifies 33.68 GiB of compressed core ZIPs and 297.96 GiB of compressed GKG ZIPs across the three case windows. Each GKG window contributed two sampled releases for sizing. The team still needs the Silver footprint, warm-up interval, retention and storage budget before scheduling a larger run. The existing evidence supports ingestion, recovery and parser integration. Multi-year score and alert evaluation requires additional eligible dates and downstream outputs.

### Pilot verification

The December 2 cluster run completed the clean, pre-commit and post-commit Bronze scenarios, an independent reader job, the Kafka restart drill, a portable offset-and-hash audit, and a backup reopen. The subsequent local check matched all 23 recorded implementation hashes, checked each of the 384 pilot file receipts against its frozen manifest, verified the four March 27 slots per feed, and reran the five-slot producer test. The archived Dataproc evidence SHA-256 is `7731abe9232f0c6cc1fe4f62b7bf27dffd91c1dd258791e2022083878bfa3fa6`.

See [the current access matrix](access-matrix.csv) for peer checks and unresolved services.

Source records include [frozen census](../Role_A_Project_Files/census.tsv), [March 25 receipts](../Role_A_Project_Files/backfill/verified-20240325.tsv), [March 26 receipts](../Role_A_Project_Files/backfill/verified-20240326.tsv), [historical sizing samples](../Role_A_Project_Files/historical.tsv), and [Bronze and streaming run evidence](dataproc-evidence.json).
