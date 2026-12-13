# Daily Bronze pipeline · formal-2024-22yH5g

This directory preserves the ten production scripts from the Dataproc run. The owner compared the working files and scope to the source archive on December 9, 2026. All eleven members matched. The three shared helper files are included here to keep the production snapshot self-contained. Use [the handoff](../HANDOFF.md) to consume the existing data.

## Read-only checks

Run `python3 role_a/verify_handoff.py` from the repository root to validate the eight compact closeout files and totals. For all ten checksums, download the HDFS team bundle and use `--bundle` as shown in the handoff. The complete `releases.csv` and `http_failures.csv` stay in the bundle's `closeout/` directory. The [original checksum list](closeout/SHA256SUMS) includes both. The original verifier requires the owner's stopped run directory, local receipts and HDFS. It writes new closeout metadata, so use the read-only verifier for review.

## Source artifacts on NYU HDFS

Use `R=/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g`.

| File beneath R | SHA-256 |
|---|---|
| `pipeline-v3.tgz` | `ab4b487dab3be98315bbae3d7bf4e288acd37265824b06bd6c52f7a6b0f4bd58` |
| `frozen.tgz` | `209676fc8370ee6822907d8252685164e9d5d1fd7dfdc85ff3c1293d01a6eaf0` |

The hashes above were computed on the master's original archives. Check any downloaded copies before reuse. The frozen input and code archives cannot restore the 167 GiB of published Parquet on their own. On December 13 P1 verified a separate copy of all 1,189 daily releases and checked the March 25 payloads. The [recovery instructions](../../docs/handoffs/person1-2026-12-13.md#snapshot-recovery) cover the seal and full offline reread. Recovery on a different cluster remains untested.

## How the run worked

1. `freeze.py` selected the core and GKG windows from a hash-pinned master index. The daily manifests and upstream gaps are the frozen scope. The original compressed master index is an owner prerequisite only for regenerating the freeze.
2. `collect.py` validated provider MD5s, ZIP members and local readbacks. It retained partial downloads for retry and withheld incomplete days.
3. `stage_daily.py` used PyArrow and libhdfs to stage binary source lines, per-file metadata and hashes. It derives the HDFS destination from the current user and the working directory basename. It stops below a 55 GiB or 15,000-name reserve.
4. `publish_daily.sh` submitted bounded YARN jobs. `publish_daily.py` converted staged Parquet to Delta, read version 0 and validated identity, payload hashes, line ranges and counts before publishing each `release.json`.
5. The operator let the publish queue drain and set `PAUSE`. The three unresolved dates explain why `status.py` can still report INCOMPLETE. See [the verified exclusions](closeout/excluded.csv) and [log](closeout/verification.log). The control file must stay in place on the closed run.

## Reproduction in a new namespace

A fresh analysis starts from the existing read-only daily inventory. A full ingestion replay is a large download and cluster job. Plan capacity and source access first. The commands below describe the operator workflow for a new run, not a CI job. Use Bash, Python 3.11 with requests, NumPy and PyArrow, Hadoop with libhdfs, Spark 3.5.3, Scala 2.12 and Delta 3.3.3. Keep assertions enabled. The archived publication wrapper expects the two Delta JARs at `$HOME/global-risk-radar/pilot/run-gg2dpjlc/deps/`. On another account, point `P` in a working copy of the wrapper to a directory containing `deps/` with the verified JARs from the team bundle.

```bash
# From the repository root. Use a fresh master directory for each attempt.
R=/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g
W=$(mktemp -d "$HOME/grr-reproduction-XXXXXXXX")
cp role_a/formal/*.py role_a/formal/*.sh "$W/"
cd "$W"
hdfs dfs -get "$R/frozen.tgz" .
echo '209676fc8370ee6822907d8252685164e9d5d1fd7dfdc85ff3c1293d01a6eaf0  frozen.tgz' | sha256sum -c -
tar tzf frozen.tgz | head
```

After checking the archive layout, extract it into the fresh working directory with `manifest/scope.json` and the two daily manifest directories under `manifest/`. Check that the new HDFS destination is unused. With sufficient resources and the JAR paths configured, `bash resume.sh` starts collection, staging and publication. Monitor `python3 status.py` and the four logs. When downloads end with exclusions, check that all successful receipts have been published before setting `PAUSE`. Compare inventories before accepting any repaired dates. Keep earlier releases frozen. The historical `closeout/verify.py` pins the original root, counts and excluded dates, so adapt those checks in a separate working copy for a new scope.
