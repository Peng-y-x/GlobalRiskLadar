"""Bounded B01 integration against a frozen Bronze Delta version on Dataproc.

Writes only to a new local run directory. The caller can archive/copy that
directory into its own HDFS namespace. Does not publish a Silver release.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.parser import SourceRecord, PARSER_VERSION, parse_record
def canonical_hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")).hexdigest()


def sha(path):
    with path.open('rb') as handle:
        return hashlib.file_digest(handle,'sha256').hexdigest()


def run(args):
    # Spark is imported only for the actual integration run.
    from pyspark.sql import SparkSession
    manifest_bytes=subprocess.check_output(['hdfs','dfs','-cat',args.manifest])
    manifest=json.loads(manifest_bytes)
    if manifest['release_id']!='gdelt-20261128T2300Z-v1' or manifest['delta_version']!=0:
        raise ValueError('Expected the requested November release at Delta version 0')
    if manifest['schema_version']!='grr.bronze.v1' or manifest['data_mode']!='real':
        raise ValueError('Expected a real Bronze v1 release')
    if manifest['rows_accepted']!=1566 or manifest['rows_accepted']>args.max_rows:
        raise ValueError('Release count or bounded-integration limit mismatch')
    receipts={row['file_id']:row for row in manifest['files']}
    if len(receipts)!=len(manifest['files']):
        raise ValueError('Duplicate source file receipt')
    totals=Counter()
    for row in receipts.values():totals[row['feed']]+=row['rows']
    if dict(totals)!={'events':236,'mentions':906,'gkg':424}:
        raise ValueError('Manifest feed counts differ from the requested release')
    config_path=ROOT/'configs/model/methodology.v1.proposed.json'
    config=json.loads(config_path.read_text(encoding='utf-8'))
    config_hash=canonical_hash(config)
    if config_hash!=(ROOT/'configs/model/methodology.v1.proposed.sha256').read_text().strip():
        raise ValueError('Configuration digest mismatch')
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'input_release.json').write_bytes(manifest_bytes)
    counts={feed:Counter(input_rows=0,accepted_rows=0,rejected_rows=0) for feed in totals}
    file_counts,file_bytes=Counter(),Counter()
    content_digests={key:hashlib.sha256() for key in receipts}
    seen=set()
    diagnostics=Counter()
    handles={}
    spark=SparkSession.builder.appName('grr-b01-bronze-integration').getOrCreate()
    try:
        for name in ('events','mentions','gkg_articles','quarantine'):
            handles[name]=(args.output/(name+'.jsonl')).open('w',encoding='utf-8',newline='\n')
        data=(spark.read.format('delta').option('versionAsOf',0).load(manifest['bronze_path'])
              .orderBy('file_id','line_no').limit(args.max_rows+1))
        for row in data.toLocalIterator():
            value=row.asDict()
            if len(seen)>=args.max_rows:
                raise ValueError('Bounded integration limit exceeded')
            if value['schema_version']!='grr.bronze.v1' or value['release_id']!=manifest['release_id']:
                raise ValueError('Bronze row schema/release mismatch')
            receipt=receipts[value['file_id']]
            for field in ('feed','canonical_url','manifest_md5','archive_member','available_utc'):
                if value[field]!=receipt[field]:
                    raise ValueError('Bronze row and source receipt disagree: '+field)
            source=SourceRecord(**{k:value[k] for k in ('feed','file_id','record_id','archive_member','line_no',
                                                      'available_utc','canonical_url','manifest_md5','payload_sha256')},
                                raw_payload=bytes(value['raw_payload']),
                                raw_pointer='hdfs:'+manifest['bronze_path']+'?versionAsOf=0#record_id='+value['record_id'],
                                input_release_id=manifest['release_id'],input_delta_version=0,input_format='bronze_delta')
            if source.record_id in seen:
                raise ValueError('Duplicate Bronze source record identity')
            seen.add(source.record_id)
            outcome=parse_record(source,release_id=args.run_id,run_id=args.run_id,data_mode='real',config_sha256=config_hash)
            count=counts[source.feed]
            count['input_rows']+=1
            count['accepted_rows' if outcome.accepted else 'rejected_rows']+=1
            file_counts[source.file_id]+=1
            file_bytes[source.file_id]+=len(source.raw_payload)
            content_digests[source.file_id].update(bytes.fromhex(source.record_id)+bytes.fromhex(source.payload_sha256))
            if outcome.accepted:
                dataset='gkg_articles' if source.feed=='gkg' else source.feed
                for field,reasons in outcome.row['field_reasons'].items():
                    for reason in reasons:diagnostics[source.feed+':'+field+':'+reason]+=1
            else:dataset='quarantine'
            handles[dataset].write(json.dumps(outcome.row,ensure_ascii=False,allow_nan=False)+'\n')
        for key,receipt in receipts.items():
            if file_counts[key]!=receipt['rows'] or file_bytes[key]!=receipt['raw_bytes'] or content_digests[key].hexdigest()!=receipt['content_digest']:
                raise ValueError('Actual Delta input does not match its frozen per-file receipt')
        if len(seen)!=manifest['rows_accepted']:
            raise ValueError('Bronze input count mismatch')
        app_id=spark.sparkContext.applicationId
    finally:
        for handle in handles.values():handle.close()
        spark.stop()
    for count in counts.values():
        if count['input_rows']!=count['accepted_rows']+count['rejected_rows']:
            raise ValueError('Parser input/output row reconciliation failed')
    (args.output/'source_record_ids.json').write_text(json.dumps(sorted(seen))+'\n',encoding='utf-8')
    code_hashes={str(path.relative_to(ROOT)).replace('\\','/'):sha(path) for path in sorted((ROOT/'src/grr').rglob('*.py'))}
    report=dict(status='B01_DELTA_PARSER_OK_NOT_SILVER_PUBLICATION',run_id=args.run_id,
                completed_at_utc=datetime.now(timezone.utc).isoformat(),data_mode='real',
                input_release_id=manifest['release_id'],input_delta_version=0,input_manifest_uri=args.manifest,
                input_manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),bronze_path=manifest['bronze_path'],
                application_id=app_id,python_version=sys.version.split()[0],parser_version=PARSER_VERSION,
                config_sha256=config_hash,methodology_status=config['status'],parser_code_sha256=code_hashes,
                counts=counts,per_file_input_rows=file_counts,per_file_raw_bytes=file_bytes,
                per_file_content_sha256={key:value.hexdigest() for key,value in content_digests.items()},
                overlapping_field_diagnostics=diagnostics,
                output_files_sha256={name:sha(args.output/(name+'.jsonl')) for name in handles},
                scope='Actual Bronze Delta read and typed parser integration; B02/B03/B04/B05 and scoring remain pending')
    (args.output/'quality_report.json').write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8')
    readback=subprocess.check_output([sys.executable,str(ROOT/'scripts/readback_parser_outputs.py'),str(args.output)],text=True)
    (args.output/'readback_report.json').write_text(readback,encoding='utf-8')
    print('B01_INTEGRATION_OK',json.dumps({'application_id':app_id,'counts':counts,'output':str(args.output)},sort_keys=True))
    print(readback.strip())


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('manifest')
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--run-id',required=True)
    p.add_argument('--max-rows',type=int,default=10000)
    run(p.parse_args())
