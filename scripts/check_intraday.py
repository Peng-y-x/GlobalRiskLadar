"""Build and verify bounded B10 fixture and real-pilot evidence in a new directory."""
import argparse
from copy import deepcopy
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import zipfile
from datetime import datetime,timezone
from time import perf_counter

ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.as_of import digest,instant,utc
from grr.transform.intraday import load_resources,rolling_features,make_baseline,score_feature
from grr.transform.intraday_store import publish_snapshot,run_batch,read_commit,atomic_record
from intraday_batch import verify_checkpoint,lines


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_inputs(project,name):
    folder=project/'artifacts'/name;manifest=json.loads((folder/'run_manifest.json').read_text())
    for relative,expected in manifest['output_files_sha256'].items():
        if sha(folder/relative)!=expected:raise ValueError('Frozen producer input changed: '+str(folder/relative))
    return folder,dict(path=str(folder/'run_manifest.json'),sha256=sha(folder/'run_manifest.json'),snapshot_id=manifest['snapshot_id'])


def write_lines(path,rows):path.write_text(''.join(json.dumps(r,sort_keys=True,allow_nan=False)+'\n' for r in rows))


def verify_release(folder):
    folder=Path(folder);m=json.loads((folder/'release.json').read_text())
    if json.loads((folder/'_SUCCESS').read_text())!={'manifest_sha256':sha(folder/'release.json')}:raise ValueError('No committed B10 manifest')
    for name,expected in m['files'].items():
        path=(folder/name).resolve()
        if not path.is_relative_to(folder.resolve()) or sha(path)!=expected:raise ValueError('B10 artifact changed: '+name)
    with zipfile.ZipFile(folder/'code-and-config.zip') as archive:
        for name,expected in m['code_sha256'].items():
            if hashlib.sha256(archive.read(name)).hexdigest()!=expected:raise ValueError('Archived B10 implementation changed')
    resources=load_resources(ROOT);receipts={}
    for case in ('real','fixture'):
        for mode in ('batch','replay'):receipts[case+'_'+mode]=verify_checkpoint(folder/case/mode,resources)
        batch=[r for p in sorted((folder/case/'batch').glob('*.json')) for r in read_commit(p)['scores']]
        replay=[r for p in sorted((folder/case/'replay').glob('*.json')) for r in read_commit(p)['scores']]
        if batch!=replay:raise ValueError('Replay/batch output mismatch')
    from jsonschema import Draft202012Validator,FormatChecker
    schema=json.loads((ROOT/'contracts/parsing-scoring/b10_intraday.schema.json').read_text())
    validator=Draft202012Validator(schema,format_checker=FormatChecker());Draft202012Validator.check_schema(schema)
    for case in ('real','fixture'):
        for path in (folder/case/'registry').glob('*.json'):validator.validate(json.loads(path.read_text()))
        for name in ('features.jsonl','scores.jsonl'):
            for row in lines(folder/case/name):validator.validate(row)
    real=lines(folder/'real/scores.jsonl');fixture=lines(folder/'fixture/scores.jsonl')
    if any(r['score'] is not None or r['threshold'] is not None or r['reference_crossing'] is not None for r in real):raise ValueError('Real warm-up manufactured')
    return dict(status='B10_LOCAL_RELEASE_READBACK_OK',manifest_sha256=sha(folder/'release.json'),files_checked=len(m['files']),
        checkpoint_recomputations=receipts,real_scores=len(real),real_numeric_scores=0,
        fixture_scores=len(fixture),fixture_numeric_scores=sum(r['score'] is not None for r in fixture),alerts_enabled=False)


def build(project,output):
    project=Path(project);output=Path(output);output.mkdir(parents=True,exist_ok=False);resources=load_resources(ROOT)
    b06,l6=verify_inputs(project,'b06/pilot-20261207-final');b07,l7=verify_inputs(project,'b07/pilot-20261207')
    bf,lf=verify_inputs(project,'b07/fixture-20261207');real_events=lines(b06/'source_events.jsonl');real_mentions=lines(b06/'source_mentions.jsonl')
    # Derive current synthetic inputs through the accepted typed parser. Historical
    # rolling statistics below are explicitly constructed fixtures, not real source.
    sys.path.insert(0,str(ROOT/'tests'));from test_daily_features import DailyTests
    DailyTests.setUpClass()
    fixture_events=[DailyTests.row('events',1000+i,event=str(1000+i),QuadClass=str(1 if i%2 else 4),GoldsteinScale=str(-2-i%5)) for i in range(20)]
    fixture_mentions=[DailyTests.row('mentions',2000+i,event=str(1000+i),MentionIdentifier='fixture://b10/'+str(i),MentionDocTone=str(-1-i%5)) for i in range(20)]
    ends=['2026-11-28T23:45:00Z','2026-11-29T00:00:00Z','2026-11-29T00:15:00Z']
    for case,e,m,daily in [('real',real_events,real_mentions,lines(b07/'baselines.jsonl')),('fixture',fixture_events,fixture_mentions,lines(bf/'baselines.jsonl'))]:
        folder=output/case;folder.mkdir();reg=folder/'registry';reg.mkdir()
        coverage=dict(intervals=[dict(start='2026-11-28T23:00:00Z',end='2026-11-28T23:15:00Z')] if case=='real' else
            [dict(start='2026-08-01T00:00:00Z',end='2026-12-01T00:00:00Z')],
            evidence='Frozen B06 source lineage; 15-minute source only' if case=='real' else 'Synthetic interval coverage only',complete_claim_allowed=case=='fixture')
        current=rolling_features(e,m,end=ends[0],cutoff=ends[0],data_mode=case,resources=resources,coverage=coverage)
        regions=[dict(region_kind=r['region_kind'],region_id=r['region_id']) for r in current]
        historical=[];snapshots=[]
        for end in ends:
            t=instant(end)
            for region in regions:
                history=[]
                if case=='fixture':
                    template=current[0]
                    for offset in range(90,0,-1):
                        prior=t-timedelta(days=offset);row=deepcopy(template)
                        row.update(window_start=utc(prior-timedelta(days=1)),window_end=utc(prior),utc_slot=t.strftime('%H:%M'),
                            as_of_cutoff=utc(prior),volume_raw=(offset%10)/10,severity_raw=1+offset%7,tone_raw=1+offset%5,
                            support=dict(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20),
                            conflict_event_count=(offset%10)*10,severity_numerator=(1+offset%7)*100,severity_denominator=100,tone_sum=-(1+offset%5)*20,
                            source_observation_ids=['constructed-b10-rolling-history-'+str(offset)],coverage_evidence='Constructed synthetic sufficient-statistic history only')
                        row['feature_id']=digest({k:v for k,v in row.items() if k!='feature_id'});history.append(row)
                historical.extend(history)
                snapshot=make_baseline(history,daily,end=end,known_at=end,available_at=end,data_mode=case,resources=resources,**region)
                snapshots.append(snapshot)
        # Make the next-date same-slot snapshot visible only between replay batches,
        # demonstrating reloading after restart instead of retaining the old version.
        for snap in snapshots:
            if snap['target_endpoint']==ends[0]:publish_snapshot(reg,snap,resources)
        common=dict(events=e,mentions=m,coverage=coverage,data_mode=case,resources=resources,snapshot_folder=reg,requested_regions=regions)
        first=run_batch(folder/'replay',batch_id=0,endpoints=ends[:1],**common)
        for snap in snapshots:publish_snapshot(reg,snap,resources)
        second_common=dict(common,events=[],mentions=[])
        second=run_batch(folder/'replay',batch_id=1,endpoints=ends[1:],**second_common)
        # Lost acknowledgement retry must return exactly the saved commit.
        if run_batch(folder/'replay',batch_id=1,endpoints=ends[1:],**second_common)!=second:raise ValueError('Restart retry changed')
        batch=run_batch(folder/'batch',batch_id=0,endpoints=ends,**common)
        if first['scores']+second['scores']!=batch['scores']:raise ValueError('Fixed replay/batch mismatch')
        write_lines(folder/'source_events.jsonl',e);write_lines(folder/'source_mentions.jsonl',m)
        write_lines(folder/'history_features.jsonl',historical);write_lines(folder/'daily_baselines.jsonl',daily)
        write_lines(folder/'features.jsonl',batch['features']);write_lines(folder/'scores.jsonl',batch['scores'])
        (folder/'coverage.json').write_text(json.dumps(coverage,indent=2)+'\n')
    with zipfile.ZipFile(output/'code-and-config.zip','x',compression=zipfile.ZIP_DEFLATED) as archive:
        for name in ('src','scripts','configs','contracts','tests','Role_A_Project_Files'):
            for path in (ROOT/name).rglob('*'):
                if path.is_file() and '__pycache__' not in path.parts:archive.write(path,str(path.relative_to(ROOT)).replace('\\','/'))
    files={str(p.relative_to(output)).replace('\\','/'):sha(p) for p in output.rglob('*') if p.is_file()}
    manifest=dict(status='B10_PRIVATE_LOCAL_REFERENCE_READY',intraday_policy_sha256=digest(resources[0]),files=files,
        lineage=dict(b06=l6,b07=l7,fixture_daily=lf),endpoints=ends,alerts_enabled=False,
        published_at_utc=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
        snapshot_clock='simulated reference timeline; not historical publication evidence',
        calibration='provisional; no daily threshold reuse; same-slot threshold approval pending',
        integration='Bounded local replay/batch only; NYU A09 Kafka/Spark live integration pending',
        code_sha256={str(p.relative_to(ROOT)).replace('\\','/'):sha(p) for name in ['src/grr/transform/intraday.py','src/grr/transform/intraday_store.py','scripts/intraday_batch.py','scripts/check_intraday.py','contracts/parsing-scoring/b10_intraday.schema.json'] for p in [ROOT/name]})
    atomic_record(output/'release.json',manifest);atomic_record(output/'_SUCCESS',dict(manifest_sha256=sha(output/'release.json')))
    return manifest


def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='command',required=True)
    run=sub.add_parser('build');run.add_argument('--project',type=Path,required=True);run.add_argument('--output',type=Path,required=True)
    check=sub.add_parser('verify');check.add_argument('release',type=Path)
    args=parser.parse_args()
    if args.command=='build':build(args.project,args.output);result=verify_release(args.output)
    else:result=verify_release(args.release)
    print(json.dumps(result,sort_keys=True))


if __name__=='__main__':main()
