from pathlib import Path
import hashlib,zipfile
files=['README_zh.md','handoff.txt','environment.txt','RUN_SUMMARY.txt','lastupdate.txt','master.sha256','census-info.txt','census.tsv','manifest-gaps.tsv','census-exceptions.txt','sample.tsv','historical-sample.txt','historical.tsv','backup.log','two-day-backup.sha256','capacity.tsv','delta-jars.sha256','kafka-client.sha256','streaming-deps.sha256','lease-test.log','integrity.log','discovery.log','streaming-proof.zip','backfill-first.log','backfill-resume.log','replay-envelopes.jsonl']
scripts=['p05_smoke.py','pilot.py','census.py','measure_history.py','stage.py','fetch_delta.sh','run_delta.sh','delta_pilot.py','lease_pilot.py','check_inputs.py','kafka_pilot.py','choose_backfill.py','backfill_stage.py','backfill_spark.py','backfill.sh','discovery_replay.py','fetch_stream_deps.py','stream_child.py','stream_harness.py','stream_job.sh','capture_environment.sh','summarize.py','capacity.py','make_evidence.sh','verify_backup.py','package_run.py']
with zipfile.ZipFile('Role_A_Dataproc_Evidence.zip','w',zipfile.ZIP_DEFLATED) as out:
    for name in files:
        if Path(name).is_file(): out.write(name)
    import itertools
    for file in sorted(Path('sample').glob('*.tsv')):
        with file.open('rb') as f:
            preview=list(itertools.islice(f,5))
        assert len(preview)==5
        out.writestr('B-fixtures/first-5-'+file.name,b''.join(preview))
    out.writestr('B-fixtures/README.txt','Five original lines per source. Full pilot expected counts and MD5s are in sample.tsv. Use lastupdate.txt for the official ZIP URLs, or sample/ in the HDFS pilot. The fixture files intentionally have no TSV header.\n')
    for name in scripts: out.write(name,'scripts/'+name)
    for pattern in ['verified-*.tsv','backfill-*.txt','receipt-2*']:
        for path in Path('.').glob(pattern): out.write(path,'backfill/'+path.name)
with zipfile.ZipFile('Role_A_Dataproc_Evidence.zip') as z: assert z.testzip() is None
print(hashlib.sha256(Path('Role_A_Dataproc_Evidence.zip').read_bytes()).hexdigest(),Path('Role_A_Dataproc_Evidence.zip').stat().st_size)
