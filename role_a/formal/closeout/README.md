# Global Risk Radar | Bronze closeout

Run `formal-2024-22yH5g` closed with documented exclusions. All dates and intervals use UTC. Use releases.csv as the allowlist for Delta version 0. Each path points to the daily release.json containing the Bronze and source metadata locations. Count GKG separately from the core feeds.

## Verified inventory

| Phase | Published days | Rows | ZIPs | Parquet files |
|---|---:|---:|---:|---:|
| Core warmup | 549 / 552 | 243,733,034 | 105,178 | 2,314 |
| Core evaluation | 366 / 366 | 169,284,576 | 70,268 | 1,601 |
| Baltimore GKG | 274 / 274 | 39,921,994 | 26,297 | 5,201 |
| Total across feeds | 1,189 / 1,192 | 452,939,604 | 201,743 | 9,116 |

The evaluation contains 45,379,619 Events and 123,904,957 Mentions. Spark recorded zero rejected rows in published releases. The excluded days were 2022-11-10, 2022-11-11 and 2023-03-23, with 16, 150 and 14 HTTP 404 responses respectively. The remaining 292 listed files from those dates were withheld from publication. Of 338 upstream core gaps, 104 fall on the excluded March date and 234 on published dates.

## Scope and use

- Events and Mentions warmup covers 2022-06-28 through 2023-12-31. Three dates were excluded in full after HTTP download failures. Keep them missing in calendar joins. Flag affected rolling windows and do not substitute zeros.
- Evaluation covers 2024-01-01 through 2024-12-31. All 366 dates were released. The source index lacks both feeds at 2024-07-03 18:15 and 2024-09-01 23:15. Mark both days as partial when comparing daily totals. Each has 95 of 96 paired intervals.
- The Baltimore GKG case covers 2023-08-01 through 2024-04-30. Seven upstream slots were absent from the frozen index.
- The upstream gaps files record absent source entries. The HTTP failures file records listed archives that could not be retrieved. Do not add these to the count of rejected Bronze rows.

## Verification and recovery

The closeout check reconciled daily identifiers, source hashes, ZIP inventories and row counts across raw, staged and published receipts. It reread HDFS release metadata and compared Delta version 0 file names and sizes with the HDFS Parquet inventory. Row-level hashes and line numbers were checked by Spark at publication. No full payload reread was performed at closeout.

PAUSE is intentional. Both waiting workers exited through their normal loop conditions after the queues drained. The original collector log retains UNRESOLVED. A generic status check may still show INCOMPLETE against the original 918-day target. Preserve the frozen scope, logs and receipts. If missing inputs become available, run a separate repair and issue a new release inventory.

See summary.json for counts by phase and feed, excluded.csv for withheld files, and http_failures.csv for specific archive names. SHA256SUMS covers the closeout files. The report and inventory do not grant access to the underlying data.
