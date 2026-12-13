"""Immutable local bounded micro-batch adapter and snapshot registry for B10.

The production Kafka/Spark adapter remains an integration boundary. This adapter
persists all bounded source deliveries per commit, so restart does not silently
lose the preceding 24 hours. No latest-snapshot cache survives a date change.
"""
import json
import os
from pathlib import Path
import tempfile
from time import perf_counter

from .as_of import canonical, digest, instant
from .intraday import check_snapshot, rolling_features, score_feature, endpoint


def atomic_record(path,record):
    """Publish a whole durable JSON record atomically, without replacing a commit."""
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    payload=(canonical(record)+'\n').encode('utf-8')
    fd,name=tempfile.mkstemp(prefix='.pending-',dir=path.parent)
    try:
        with os.fdopen(fd,'wb') as handle:
            handle.write(payload);handle.flush();os.fsync(handle.fileno())
        try:os.link(name,path)
        except FileExistsError:
            if path.read_bytes()!=payload:raise ValueError('Immutable commit collision: '+path.name)
    finally:Path(name).unlink(missing_ok=True)


def publish_snapshot(folder,row,resources):
    check_snapshot(row,resources)
    atomic_record(Path(folder)/(row['snapshot_id']+'.json'),row)


def read_snapshots(folder,resources):
    result=[]
    for path in sorted(Path(folder).glob('*.json')):
        row=json.loads(path.read_text(encoding='utf-8'));check_snapshot(row,resources)
        if path.stem!=row['snapshot_id']:raise ValueError('Snapshot filename/content mismatch')
        result.append(row)
    return result


def read_commit(path):
    row=json.loads(Path(path).read_text(encoding='utf-8'))
    if row['commit_id']!=digest({k:v for k,v in row.items() if k!='commit_id'}):raise ValueError('Checkpoint content mismatch')
    return row


def run_batch(checkpoint,*,batch_id,events,mentions,endpoints,coverage,data_mode,resources,snapshot_folder,requested_regions=()):
    """Sequential finite micro-batches; retries return the original committed rows.

    Requests contain NEW deliveries only. A commit stores cumulative typed input,
    feature/score outputs and the selected snapshot IDs as one atomic transaction.
    Failures before commit leave no visible batch; a lost acknowledgement is a
    deterministic retry. Snapshots are reloaded for each new batch, including after
    restart. File gaps come from explicit source coverage, never wall-clock silence.
    """
    if type(batch_id) is not int or batch_id<0:raise ValueError('Nonnegative integer batch ID required')
    if data_mode not in ('fixture','real','replay'):raise ValueError('Invalid mode')
    ends=[endpoint(value) for value in endpoints]
    if not ends or ends!=sorted(set(ends)):raise ValueError('Unique ordered endpoints required')
    policy_hash=digest(resources[0]);folder=Path(checkpoint);folder.mkdir(parents=True,exist_ok=True)
    request=dict(batch_id=batch_id,events=events,mentions=mentions,endpoints=endpoints,coverage=coverage,
        data_mode=data_mode,intraday_policy_sha256=policy_hash,requested_regions=list(requested_regions))
    request_id=digest(request);path=folder/(str(batch_id).zfill(10)+'.json')
    if path.exists():
        prior=read_commit(path)
        if prior['request_id']!=request_id:raise ValueError('Conflicting request for committed batch')
        return prior
    files=sorted(folder.glob('*.json'))
    ids=[int(p.stem) for p in files]
    if ids!=list(range(batch_id)):raise ValueError('Checkpoint sequence/gap mismatch')
    previous=None
    for file in files:
        row=read_commit(file)
        if row['previous_commit_id']!=(previous['commit_id'] if previous else None):raise ValueError('Broken checkpoint commit chain')
        previous=row
    if previous and (previous['data_mode']!=data_mode or previous['intraday_policy_sha256']!=policy_hash):raise ValueError('Checkpoint mode/policy changed')
    if previous and ends[0]<=instant(previous['last_endpoint']):raise ValueError('Endpoint rewind requires separate checkpoint/vintage')
    start=perf_counter();snapshots=read_snapshots(snapshot_folder,resources);loaded=perf_counter()
    all_events=(previous['events'] if previous else [])+events
    all_mentions=(previous['mentions'] if previous else [])+mentions
    # Exactly identical deliveries can be collapsed before persistence; conflicting
    # immutable versions are rejected by the shared B02 selector during evaluation.
    all_events=list({canonical(r):r for r in all_events}.values())
    all_mentions=list({canonical(r):r for r in all_mentions}.values())
    if len(all_events)+len(all_mentions)>10000:raise ValueError('Bounded B10 adapter limit exceeded; use distributed integration')
    features=[];scores=[];feature_seconds=score_seconds=0.0
    for end in endpoints:
        begin=perf_counter()
        rows=rolling_features(all_events,all_mentions,end=end,cutoff=end,data_mode=data_mode,resources=resources,
            coverage=coverage,requested_regions=requested_regions)
        feature_seconds+=perf_counter()-begin;features.extend(rows);begin=perf_counter()
        scores.extend(score_feature(r,snapshots,cutoff=end,resources=resources) for r in rows)
        score_seconds+=perf_counter()-begin
    result=dict(schema_version='grr.intraday_batch.v1.b10.proposed',batch_id=batch_id,request_id=request_id,
        previous_commit_id=previous['commit_id'] if previous else None,intraday_policy_sha256=policy_hash,
        data_mode=data_mode,last_endpoint=endpoints[-1],events=all_events,mentions=all_mentions,
        features=features,scores=scores,source_coverage=coverage,endpoints=endpoints,
        requested_regions=list(requested_regions),baseline_snapshots=snapshots,
        timings=dict(snapshot_load_seconds=loaded-start,feature_seconds=feature_seconds,score_seconds=score_seconds,
            compute_seconds=perf_counter()-start),alerts_enabled=False)
    result['commit_id']=digest(result);atomic_record(path,result);return result
