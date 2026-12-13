"""Supplemental independent raw-feature parity on committed B10 Delta output."""
import argparse
from datetime import date,datetime,timezone
import hashlib
import json
import math
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from pyspark.sql import SparkSession,functions as F
from run_stream_bridge import Files


def normalize(v):
    if isinstance(v,datetime):return v.replace(tzinfo=timezone.utc).isoformat().replace('+00:00','Z')
    if isinstance(v,date):return v.isoformat()
    if isinstance(v,bytes):return v.hex()
    if isinstance(v,dict):return {k:normalize(x) for k,x in v.items()}
    if isinstance(v,(list,tuple)):return [normalize(x) for x in v]
    return v


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True);p.add_argument('--expected-scores',type=Path,required=True);p.add_argument('--report',type=Path,required=True);a=p.parse_args()
    spark=SparkSession.builder.appName('grr-independent-stream-raw-parity').config('spark.sql.session.timeZone','UTC').getOrCreate();spark.sparkContext.setLogLevel('WARN')
    try:
        files=Files(spark);receipts=[files.json(s.getPath().toString()) for s in files.fs(a.root+'/commits').listStatus(files.path(a.root+'/commits')) if s.getPath().getName().endswith('.json')]
        all_rows=[]
        for receipt in receipts:
            df=spark.read.format('delta').option('versionAsOf',receipt['scores_version']).load(a.root+'/risk_scores').where(F.col('epoch')==receipt['epoch'])
            rows=df.limit(10001).collect()
            if len(rows)>10000:raise ValueError('Bounded verification limit exceeded')
            all_rows.extend(normalize(r.asDict(recursive=True)) for r in rows)
        key=lambda r:(r['region_kind'],r['region_id'],r['window_end'])
        actual={key(r):r for r in all_rows};expected={key(r):r for r in map(json.loads,a.expected_scores.read_text(encoding='utf-8').splitlines())}
        if len(actual)!=len(all_rows) or set(actual)!=set(expected):raise ValueError('Raw parity keys mismatch')
        max_error={c:0.0 for c in 'VST'};comparisons=0
        for k,row in actual.items():
            reference={d['component']:d['current_raw'] for d in expected[k]['drivers']}
            for c,col in [('V','volume_raw'),('S','severity_raw'),('T','tone_raw')]:
                x,y=row[col],reference[c];comparisons+=1
                if x is None or y is None:
                    if x!=y:raise ValueError('Raw null parity mismatch '+c)
                else:
                    if not math.isclose(x,y,abs_tol=1e-9,rel_tol=1e-9):raise ValueError('Raw numeric parity mismatch '+c+' '+str(k)+' '+repr((x,y)))
                    max_error[c]=max(max_error[c],abs(x-y))
        export=a.report.with_suffix('.scores.json');export.write_text(json.dumps(sorted(all_rows,key=key),ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
        result=dict(status='B10_COMMITTED_RAW_FEATURE_PARITY_VERIFIED',application_id=spark.sparkContext.applicationId,score_rows=len(all_rows),raw_comparisons=comparisons,
            max_absolute_error=max_error,absolute_and_relative_tolerance=1e-9,score_export=export.name,score_export_sha256=hashlib.sha256(export.read_bytes()).hexdigest(),
            query_code_archive_sha256=files.json(a.root+'/query_contract.json')['code_archive_sha256'],verifier_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
        a.report.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8');print('GRR_STREAM_RAW_PARITY_OK '+json.dumps(result),flush=True)
    finally:spark.stop()
