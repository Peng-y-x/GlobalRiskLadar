"""Bounded A09 snapshot -> accepted B01 rows -> B10 replay/batch verification.

This consumes a downloaded read-only drill snapshot. It does not run Kafka or
resume the producer's private checkpoint. Replay groups use original provider
slots; Kafka offsets are audited separately, not used as historical source time.
"""
import argparse
import base64
from collections import Counter,defaultdict
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import sys
import pyarrow.parquet as pq

def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()

def pinned_rows(root,name,version):
    folder=root/name;active=set()
    for number in range(version+1):
        path=folder/'_delta_log'/(str(number).zfill(20)+'.json')
        for line in path.read_text().splitlines():
            action=json.loads(line)
            if 'protocol' in action and action['protocol'].get('minReaderVersion',1)>1:raise ValueError('Unsupported Delta reader protocol')
            if 'remove' in action:active.discard(action['remove']['path'])
            if 'add' in action:
                value=action['add']
                if value.get('deletionVector'):raise ValueError('Deletion vectors unsupported in bounded reader')
                part=value['path']
                if Path(part).name!=part or not part.endswith('.parquet'):raise ValueError('Unexpected snapshot path')
                active.add(part)
    return [r for name in sorted(active) for r in pq.ParquetFile(folder/name).read().to_pylist()]

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--project',type=Path,required=True)
    parser.add_argument('--snapshot',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();root=args.snapshot.resolve();out=args.output.resolve()
    sys.path[:0]=[str(args.project/'src'),str(args.project/'scripts')]
    from grr.transform.parser import SourceRecord,parse_record
    from grr.transform.as_of import instant,utc,digest
    from grr.transform.intraday import load_resources
    from grr.transform.intraday_store import run_batch
    from intraday_batch import verify_checkpoint
    resources=load_resources(args.project);policy=resources[2][0]
    definition=json.loads((root/'replay-reference/expected.json').read_text())
    if sha(root/'replay-reference/manifest.txt')!=definition['manifest_sha256']:raise ValueError('Manifest hash mismatch')
    pairs=definition['expected_id_hash_pairs'];expected=dict(pairs)
    bronze=pinned_rows(root,'bronze_records',1);deliveries=pinned_rows(root,'deliveries',0)
    if len(expected)!=100 or len(bronze)!=100 or len(deliveries)!=110:raise ValueError('Unexpected A09 scope')
    if len({r['record_id'] for r in bronze})!=100 or {r['record_id'] for r in bronze}!=set(expected):raise ValueError('Canonical identity mismatch')
    if Counter(r['record_id'] for r in deliveries)!=Counter(p[0] for p in pairs+pairs[:10]):raise ValueError('Duplicate reconciliation failed')
    for row in bronze+deliveries:
        if hashlib.sha256(row['raw_payload']).hexdigest()!=row['payload_sha256'] or row['payload_sha256']!=expected[row['record_id']]:raise ValueError('Payload mismatch')
    if any(r['reason'] is not None or base64.b64decode(json.loads(r['value'])['raw_b64'],validate=True)!=r['raw_payload'] for r in deliveries):raise ValueError('Delivery envelope mismatch')
    offsets=sorted((r['topic'],r['partition'],r['offset']) for r in deliveries)
    if offsets!=sorted((t,0,i) for t,n in [('grr-test-events',50),('grr-test-mentions',60)] for i in range(n)):raise ValueError('Kafka offsets mismatch')
    out.mkdir(parents=True,exist_ok=False);typed={};rejects=[];source_by_id={r['record_id']:r for r in bronze}
    for row in bronze:
        source=SourceRecord(**{k:row[k] for k in ('feed','file_id','record_id','archive_member','line_no','available_utc','canonical_url','manifest_md5','payload_sha256','raw_payload')},
            raw_pointer='hdfs:/tmp/grr-yp2933-hk4469-gPJry5/a09/bronze_records@1#'+row['record_id'],
            input_release_id=row['release_id'],input_delta_version=1,input_format='bronze_delta')
        result=parse_record(source,release_id='grr-b10-a09-private-20261208',run_id='a09-parser-b10-check',data_mode='replay',config_sha256=policy['input_methodology_sha256'])
        if result.accepted:typed[row['record_id']]=result.row
        else:rejects.append(result.row)
    if rejects:raise ValueError('A09 parser rejected '+str(len(rejects))+' rows')
    # Group by original provider slots. Duplicate delivery offsets remain in the
    # audit; they do not change analytical source identities or windows.
    groups=defaultdict(list)
    for row in deliveries:groups[instant(row['available_utc'])].append(typed[row['record_id']])
    if len(groups)!=5:raise ValueError('Expected five provider release slots')
    endpoints=[utc(slot+timedelta(minutes=15)) for slot in sorted(groups)]
    coverage=dict(intervals=[dict(start=utc(min(groups)),end=endpoints[-1])],complete_claim_allowed=False,
        evidence='A09 drill: first 10 Events and Mentions per release; sampled rows do not prove complete file/day coverage')
    registry=out/'registry';registry.mkdir();batch_kwargs=dict(coverage=coverage,data_mode='replay',resources=resources,snapshot_folder=registry)
    all_rows=list(typed.values());e=[r for r in all_rows if r['feed']=='events'];m=[r for r in all_rows if r['feed']=='mentions']
    batch=run_batch(out/'batch',batch_id=0,events=e,mentions=m,endpoints=endpoints,**batch_kwargs)
    replay=[]
    for index,(slot,rows) in enumerate(sorted(groups.items())):
        kwargs=dict(batch_id=index,events=[r for r in rows if r['feed']=='events'],mentions=[r for r in rows if r['feed']=='mentions'],endpoints=[endpoints[index]],**batch_kwargs)
        result=run_batch(out/'replay',**kwargs)
        if run_batch(out/'replay',**kwargs)!=result:raise ValueError('Committed retry changed')
        replay.extend(result['scores'])
    if replay!=batch['scores']:raise ValueError('A09 replay/batch scores differ')
    if any(r['score'] is not None or r['threshold'] is not None or r['reference_crossing'] is not None or r['alerts_enabled'] for r in replay):raise ValueError('Manufactured historical eligibility')
    with (out/'accepted_typed.jsonl').open('w') as f:
        for row in sorted(all_rows,key=lambda r:r['record_id']):f.write(json.dumps(row,sort_keys=True)+'\n')
    with (out/'scores.jsonl').open('w') as f:
        for row in replay:f.write(json.dumps(row,sort_keys=True)+'\n')
    report=dict(status='A09_B01_B10_BOUNDED_INTEGRATION_OK',source_hdfs='/tmp/grr-yp2933-hk4469-gPJry5/a09',
        source_versions=dict(bronze_records=1,deliveries=0),source_release_ids=sorted({r['release_id'] for r in bronze}),
        bronze_by_feed=dict(Counter(r['feed'] for r in bronze)),deliveries=110,duplicates=10,transport_quarantine=0,
        parser_accepted=len(typed),parser_rejected=0,source_endpoints=endpoints,score_rows=len(replay),numeric_scores=0,
        replay_batch_exact=True,committed_retries_exact=True,alerts_enabled=False,
        readback=dict(batch=verify_checkpoint(out/'batch',resources),replay=verify_checkpoint(out/'replay',resources)),
        input_files_sha256={str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and not p.name.endswith('.crc')},
        output_files_sha256={str(p.relative_to(out)):sha(p) for p in out.rglob('*') if p.is_file()},
        code_sha256=sha(Path(__file__)),intraday_policy_sha256=digest(resources[0]),
        limitations=['Read-only frozen A09 drill; live Kafka/private checkpoint not restarted',
            'Replay grouped by original provider slots; offsets audited independently; example send timestamps are illustrative',
            'Only sampled source rows; complete_claim_allowed=false; no eligible daily/same-slot warm-up or calibrated threshold',
            'No baseline snapshots supplied; baseline_status=missing; all scoring remains provisional',
            'Distributed live bridge and cross-team acceptance remain pending'])
    (out/'integration.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k not in ('input_files_sha256','output_files_sha256')},sort_keys=True))

if __name__=='__main__':main()
