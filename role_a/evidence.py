"""Collect completed role-A acceptance results. Fails closed on missing runs."""
import hashlib
import json
import re
import sys
from pathlib import Path

wd=Path(sys.argv[1])
def load(path):
    return json.loads((wd/path).read_text())
def marker(path, token):
    return next(s[s.index(token):].strip() for s in (wd/path).read_text().splitlines() if token in s)
result={"bronze":load("clean.release.json")}
comparison={}
for mode in ["clean","before","after"]:
    r=load(mode+".release.json")
    summary=[(f["file_id"],f["rows"],f["content_digest"]) for f in r["files"]]
    if mode=="clean": expected=summary
    assert summary==expected and r["rows_accepted"]==1566 and r["delta_version"]==0
    comparison[mode]=dict(application=r["application_id"],delta_version=r["delta_version"],rows=r["rows_accepted"])
    if mode!="clean":
        comparison[mode]["fault"]=marker("logs/"+mode+"-fault.log","RuntimeError: INJECTED_")
result.update(comparison=comparison,bronze_drill=marker("bronze.log","A05_OK"),producer_checks=load("producer-check.json"),
              postgres=marker("postgres.log","PG_DRILL_OK"),fixture=load("fixture-result.json"),doctor=load("doctor.json"),
              archive_coverage=load("20240327-first-hour/coverage.json"),archive_backup=load("20240327-first-hour/backup.json"),
              archive_application=load("20240327-first-hour/ledger.release.json")["application_id"],
              backup_location=str(wd/"20240327-first-hour"/"verified-release.tar.gz"))
if (wd/"stream-result.json").exists():
    result["stream"]=load("stream-result.json")
if (wd/"stream-audit.json").exists():
    result["stream_portable_audit"]=load("stream-audit.json")
if (wd/"live-discovery.json").exists():
    result["live_discovery"]=load("live-discovery.json")
result["implementation_sha256"]={f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted((wd/"src").glob("*"))
                                if f.is_file() and f.suffix in (".py",".sql",".sh")}
result["raw_access"]={"person_2":"User relayed independent course-account counts","rows":{"events":236,"mentions":906,"gkg":424}}
result["independent_reader_app"]=marker("reader.log","CONSUMER_OK")
result["reader_counts_and_fields"]=[line.strip() for line in (wd/"reader.log").read_text().splitlines()
                                    if line.startswith(("FEED ","FIRST_ROW "))]
result["handoff_uploaded"]=marker("handoff-stage.log","HANDOFF_STAGED")
result["hdfs_backup"]=marker("backup-hdfs.log","HDFS_BACKUP_OK")
result["envelope_validation"]=marker("envelope-check.log","ENVELOPE_CHECK_OK")
result["replay_reference"]=marker("replay-reference.log","REPLAY_REFERENCE_OK")
result["hdfs_quota_after"]=(wd/"20240327-first-hour"/"quota-after.txt").read_text().strip()
result["archive_checks"]=load("20240327-first-hour/ledger.release.json")["files"]
result["working_directory"]=str(wd)
(wd/"role-a-evidence.json").write_text(json.dumps(result,indent=2)+"\n")
print("EVIDENCE_OK",wd/"role-a-evidence.json")
