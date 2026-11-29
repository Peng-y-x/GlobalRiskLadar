set -eu
base="$1"
grep -q '^BACKFILL_DAY_OK 20240326' backfill-resume.log
grep -q '^SKIP_COMMITTED 20240325 downloaded=0' backfill-resume.log
grep -q '^ARCHIVE_STAGED' pilot-archive.log
python3 summarize.py > RUN_SUMMARY.txt
cat backup.log >> RUN_SUMMARY.txt
grep '^STREAM_DELTA_OK' streaming.log >> RUN_SUMMARY.txt || true
echo "HDFS $base" >> RUN_SUMMARY.txt
echo "Node working directory $PWD" >> RUN_SUMMARY.txt
python3 package_run.py > package-info.txt
hdfs dfs -put Role_A_Dataproc_Evidence.zip RUN_SUMMARY.txt handoff.txt environment.txt census.tsv manifest-gaps.tsv sample.tsv historical.tsv "$base/evidence/"
sha256sum Role_A_Dataproc_Evidence.zip > evidence.sha256
actual=$(hdfs dfs -cat "$base/evidence/Role_A_Dataproc_Evidence.zip" | sha256sum | cut -d' ' -f1)
test "$actual" = "$(cut -d' ' -f1 evidence.sha256)"
echo "HDFS_EVIDENCE_VERIFIED $actual"
