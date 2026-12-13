"""Bounded B10 snapshot, replay and independent checkpoint verification commands."""
import argparse
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import digest
from grr.transform.intraday import load_resources,make_baseline,check_feature
from grr.transform.intraday_store import publish_snapshot,read_snapshots,run_batch,read_commit


def lines(path):return [json.loads(line) for line in Path(path).read_text(encoding='utf-8').splitlines() if line.strip()]


def verify_checkpoint(folder,resources):
    previous=None;counts=dict(batches=0,features=0,scores=0,numeric_scores=0)
    from grr.transform.intraday import score_feature,rolling_features
    # Recompute each committed score against its pinned selected snapshot, including
    # stale selection and missing states. Registry hash inventory is checked below.
    for index,path in enumerate(sorted(Path(folder).glob('*.json'))):
        record=read_commit(path)
        if record['batch_id']!=index or path.stem!=str(index).zfill(10) or record['previous_commit_id']!=previous:
            raise ValueError('Broken batch chain')
        if record['intraday_policy_sha256']!=digest(resources[0]):raise ValueError('Checkpoint policy mismatch')
        recomputed=[]
        for end in record['endpoints']:
            recomputed.extend(rolling_features(record['events'],record['mentions'],end=end,cutoff=end,
                data_mode=record['data_mode'],resources=resources,coverage=record['source_coverage'],
                requested_regions=record['requested_regions']))
        if recomputed!=record['features']:raise ValueError('Persisted features differ from raw-source recomputation')
        expected=[score_feature(r,record['baseline_snapshots'],cutoff=r['window_end'],resources=resources) for r in recomputed]
        if expected!=record['scores']:raise ValueError('Persisted scores differ from pinned snapshot recomputation')
        features={r['feature_id']:r for r in record['features']}
        for row in features.values():check_feature(row,resources[0],record['data_mode'])
        for row in record['scores']:
            if row['score_id']!=digest({k:v for k,v in row.items() if k!='score_id'}):raise ValueError('Score content mismatch')
            if row['threshold'] is not None or row['reference_crossing'] is not None or row['alerts_enabled'] or not row['provisional']:
                raise ValueError('Intraday daily-threshold/formal alert violation')
        counts['batches']+=1;counts['features']+=len(record['features']);counts['scores']+=len(record['scores'])
        counts['numeric_scores']+=sum(r['score'] is not None for r in record['scores']);previous=record['commit_id']
    return dict(status='B10_CHECKPOINT_READBACK_OK',last_commit_id=previous,**counts)


def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    snap=sub.add_parser('snapshot');snap.add_argument('request',type=Path);snap.add_argument('registry',type=Path)
    batch=sub.add_parser('batch');batch.add_argument('request',type=Path);batch.add_argument('registry',type=Path);batch.add_argument('checkpoint',type=Path)
    check=sub.add_parser('verify');check.add_argument('checkpoint',type=Path)
    args=parser.parse_args();resources=load_resources(ROOT)
    if args.command=='verify':result=verify_checkpoint(args.checkpoint,resources)
    else:
        request=json.loads(args.request.read_text(encoding='utf-8'));folder=args.request.resolve().parent
        if args.command=='snapshot':
            features=lines(folder/request.pop('features_file'));daily=lines(folder/request.pop('daily_baselines_file'))
            row=make_baseline(features,daily,resources=resources,**request);publish_snapshot(args.registry,row,resources)
            result=dict(status='B10_SNAPSHOT_PUBLISHED',snapshot_id=row['snapshot_id'])
        else:
            events=lines(folder/request.pop('events_file'));mentions=lines(folder/request.pop('mentions_file'))
            row=run_batch(args.checkpoint,events=events,mentions=mentions,resources=resources,snapshot_folder=args.registry,**request)
            result=dict(status='B10_BATCH_COMMITTED',commit_id=row['commit_id'],batch_id=row['batch_id'],scores=len(row['scores']),timings=row['timings'])
    print(json.dumps(result,sort_keys=True))


if __name__=='__main__':main()
