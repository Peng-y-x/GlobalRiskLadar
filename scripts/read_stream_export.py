"""Bounded independent Arrow readback of an exported private streaming drill."""
import argparse
from datetime import date,datetime,timezone
import hashlib
import json
import math
from pathlib import Path
from urllib.parse import unquote
import pyarrow as pa
import pyarrow.parquet as pq


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def digest(row):return hashlib.sha256(json.dumps(row,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def normalized(value):
    if isinstance(value,datetime):return value.replace(tzinfo=timezone.utc).isoformat().replace('+00:00','Z')
    if isinstance(value,date):return value.isoformat()
    if isinstance(value,dict):return {k:normalized(v) for k,v in value.items()}
    if isinstance(value,list):return [normalized(v) for v in value]
    return value


def read_table(folder,version=None):
    logs=sorted((folder/'_delta_log').glob('[0-9]'*20+'.json'))
    if not logs:raise ValueError('No exported Delta log')
    version=int(logs[-1].stem) if version is None else version
    selected=[p for p in logs if int(p.stem)<=version]
    if [int(p.stem) for p in selected]!=list(range(version+1)):raise ValueError('Export requires complete non-checkpointed bounded Delta history')
    active={};schema=None
    for log in selected:
        for line in log.read_text(encoding='utf-8').splitlines():
            action=json.loads(line)
            if 'metaData' in action:schema=json.loads(action['metaData']['schemaString'])
            if 'remove' in action:active.pop(action['remove']['path'],None)
            if 'add' in action:active[action['add']['path']]=action['add']
    tables=[];rows=0
    for name in sorted(active):
        path=(folder/unquote(name)).resolve()
        if not path.is_relative_to(folder.resolve()):raise ValueError('Unsafe Delta data path')
        parquet=pq.ParquetFile(path);rows+=parquet.metadata.num_rows
        if rows>10000:raise ValueError('Bounded export reader limit exceeded')
        tables.append(parquet.read())
    return (pa.concat_tables(tables).to_pylist() if tables else []),version,schema


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('export',type=Path);p.add_argument('--report',type=Path,required=True);a=p.parse_args()
    root=a.export/'hdfs-snapshot';s=root/'scoring';run=json.loads((a.export/'run.json').read_text(encoding='utf-8'))
    if run['status']!='PRIVATE_KAFKA_B10_DRILL_PASSED' or not run['broker_stopped']:raise ValueError('Private drill not complete/cleaned up')
    for stage in run['stages']:
        if sha(a.export/stage['log'])!=stage['sha256']:raise ValueError('Stage log changed')
    raw=json.loads((a.export/'raw-parity.json').read_text(encoding='utf-8'))
    if sha(a.export/raw['score_export'])!=raw['score_export_sha256']:raise ValueError('Native sample hash mismatch')
    reference=json.loads((a.export/raw['score_export']).read_text(encoding='utf-8'))
    receipts=[json.loads(p.read_text(encoding='utf-8')) for p in sorted((s/'commits').glob('*.json'))]
    contract=json.loads((s/'query_contract.json').read_text(encoding='utf-8'));scores=[];schemas={};versions={}
    for receipt in receipts:
        if receipt['contract_sha256']!=digest(contract):raise ValueError('Contract digest mismatch')
        rows,v,schema=read_table(s/'risk_scores',receipt['scores_version']);rows=[r for r in rows if r['epoch']==receipt['epoch']]
        if len(rows)!=receipt['score_rows']:raise ValueError('Committed score count mismatch')
        scores+=rows;schemas['risk_scores']=schema;versions['risk_scores']=v
    key=lambda r:(r['region_kind'],r['region_id'],normalized(r['window_end']))
    actual={key(r):normalized(r) for r in scores};expected={key(r):r for r in reference}
    if len(actual)!=len(scores) or set(actual)!=set(expected):raise ValueError('Copied score key mismatch')
    for k,row in actual.items():
        for name in ('score','threshold','reference_crossing','baseline_status','data_complete','event_count','document_count','volume_raw','severity_raw','tone_raw'):
            x,y=row[name],expected[k][name]
            if type(x) is float and type(y) is float:
                if not math.isclose(x,y,abs_tol=1e-9,rel_tol=1e-9):raise ValueError('Copied score numeric mismatch')
            elif x!=y:raise ValueError('Copied score value mismatch')
    counts={'risk_scores':len(scores)};last=receipts[-1]
    for name,folder,version in [('typed_observations',s/'typed_observations',last['source_state_version']),('parse_audit',s/'parse_audit',last['audit_version']),('bronze_records',root/'bronze/bronze_records',None),('deliveries',root/'bronze/deliveries',None)]:
        rows,v,schema=read_table(folder,version);counts[name]=len(rows);versions[name]=v;schemas[name]=schema
    if counts!={'risk_scores':113,'typed_observations':100,'parse_audit':100,'bronze_records':100,'deliveries':120}:raise ValueError('Copied Delta reconciliation mismatch')
    result=dict(status='B10_LOCAL_DELTA_EXPORT_READBACK_OK',counts=counts,versions=versions,physical_schemas=schemas,
        committed_batches=len(receipts),score_export_sha256=raw['score_export_sha256'],query_contract_sha256=digest(contract),
        exact_logical_keys_and_counts=True,values_within_1e_9=True,alerts_enabled=False,
        files_sha256={p.relative_to(a.export).as_posix():sha(p) for p in sorted(a.export.rglob('*')) if p.is_file() and p.resolve()!=a.report.resolve()})
    a.report.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print('GRR_STREAM_LOCAL_READBACK_OK '+json.dumps(dict(counts=counts,versions=versions,committed_batches=len(receipts)),sort_keys=True))


if __name__=='__main__':main()
