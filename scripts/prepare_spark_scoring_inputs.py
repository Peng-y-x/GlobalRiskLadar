"""Freeze bounded reference inputs; never imported by production Spark transforms."""
from copy import deepcopy
from datetime import date,timedelta
import hashlib
import json
import gzip
from pathlib import Path
import sys
import argparse

root=Path(__file__).resolve().parents[1]
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--project',type=Path,default=root,help='Checkout containing the frozen B04-B08 local artifacts')
parser.add_argument('--output',type=Path,required=True,help='New output directory')
args=parser.parse_args();project=args.project.resolve()
sys.path[:0]=[str(root/'src'),str(root/'scripts')]
from grr.transform.as_of import digest,identity,build_snapshot as as_of
from grr.transform.daily_features import build_reference as daily,load_resources as daily_resources
from grr.transform.geography import normalize_snapshot
from grr.transform.baselines import build_reference as baseline,load_resources as baseline_resources
from grr.transform.risk import build_reference as risk,load_resources as risk_resources
from grr.transform.silver_store import verify_release,read_table
from grr.transform.silver_schema import logical

bundle=args.output.resolve();bundle.mkdir(parents=True,exist_ok=False)
inputs=bundle/'inputs';expected=bundle/'expected';inputs.mkdir();expected.mkdir()
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
read=lambda p:json.loads(p.read_text(encoding='utf-8'))
rows=lambda p:[json.loads(line) for line in p.read_text(encoding='utf-8').splitlines()]


def write(path,value,jsonl=True):
    path.write_text(''.join(json.dumps(row,sort_keys=True,allow_nan=False)+'\n' for row in value) if jsonl else json.dumps(value,sort_keys=True,indent=2)+'\n',encoding='utf-8')


def flatten(observation):
    f=observation['feature'];g=observation['gkg'];result={name:f[name] for name in ('feature_id','data_mode','region_kind','region_id','feature_day',
        'data_complete','event_count','conflict_event_count','invalid_quad_class_count','invalid_goldstein_event_count','events_without_documents',
        'event_document_count','document_count','matched_mention_count','severity_event_count','severity_numerator','severity_denominator','tone_sum',
        'tone_document_count','tone_missing_document_count','volume_raw','severity_raw','tone_raw','latest_input_available_at')}
    result.update(observation_id=digest(observation),known=f['as_of_cutoff'],day=(date.fromisoformat(f['feature_day'])-date(1970,1,1)).days,
        severity_document_count=observation['severity_document_count'],gkg_raw=g['raw'] if g else None,gkg_article_count=g['article_count'] if g else None,gkg_enabled=g is not None)
    return result


def support(observation):
    f=observation['feature'];out={name:f[name] for name in ('event_count','document_count','severity_event_count','tone_document_count')}
    out.update(severity_document_count=observation['severity_document_count'],gkg_article_count=observation['gkg']['article_count'] if observation['gkg'] else None)
    return out


def flat_baseline(item):
    b=item['baseline'];out={name:b[name] for name in ('region_kind','region_id','feature_day','data_mode','component','z_value','current_raw',
        'valid_days','current_support_eligible','quality_reasons')}
    out.update(observation_id=b['source_observation_id'],feature_id=b['source_feature_id'],known=b['as_of_cutoff'],
        day=(date.fromisoformat(b['feature_day'])-date(1970,1,1)).days,**item['support'])
    return out


lineage={}
parent=project/'artifacts/silver/grr-silver-20261128T2300Z-private-v1';receipt=verify_release(parent)
lineage['silver']=receipt;manifest=read(parent/'release.json');entries={e['dataset']:e for e in manifest['outputs']}
source={name:[logical(row['source_record']) for row in read_table(parent,entries[name])] for name in ('events','mentions')}
real_daily=read(project/'artifacts/b06/pilot-20261207-final/snapshot.json')
real_baseline=read(project/'artifacts/b07/pilot-20261207/snapshot.json')
real_risk=read(project/'artifacts/b08/pilot-20261208/snapshot.json')
real_observations=rows(project/'artifacts/b07/pilot-20261207/source.jsonl')
for stage,path in [('b05',project/'artifacts/b05/pilot-20261207-final'),('b06',project/'artifacts/b06/pilot-20261207-final'),
                   ('b07',project/'artifacts/b07/pilot-20261207'),('b08',project/'artifacts/b08/pilot-20261208')]:
    prior=read(path/'run_manifest.json')
    for filename,expected_sha in prior['output_files_sha256'].items():
        if sha(path/filename)!=expected_sha:raise ValueError('Frozen input changed: '+stage+'/'+filename)
    for name,expected_sha in prior['code_config_schema_sha256'].items():
        # New files may extend the tree; existing producer files must stay identical.
        if sha(root/name)!=expected_sha:raise ValueError('Reference producer file differs: '+name)
    lineage[stage]=dict(manifest_sha256=sha(path/'run_manifest.json'),snapshot_id=prior['snapshot_id'])
write(expected/'real_features.jsonl',real_daily['features']);write(expected/'real_baselines.jsonl',real_baseline['baselines']);write(expected/'real_scores.jsonl',real_risk['scores'])
write(inputs/'real_flat_features.jsonl',[flatten(r) for r in real_observations])
b05=read(project/'artifacts/b05/pilot-20261207-final/snapshot.json')
write(inputs/'gkg_associations.jsonl',[{name:r[name] for name in ('document_id','region_kind','region_id','feature_day','approved_theme_match')} for r in b05['article_regions']])
write(expected/'gkg_coverage.jsonl',b05['region_coverage'])

# Native daily-feature correctness inputs: preserve source versions and exact replays.
for case in ('handbook','shared-document'):
    folder=root/'tests/fixtures/b06'/case
    events=rows(folder/'events.jsonl');mentions=rows(folder/'mentions.jsonl')
    result=daily(events,mentions,start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:15:00Z',
        data_mode='fixture',resources=daily_resources(root),coverage=read(folder/'coverage.json'))
    selected=as_of(events,mentions,start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:15:00Z')
    _,geo,crosswalk=daily_resources(root);geography=normalize_snapshot(selected,geo,crosswalk)
    def native_source(row):
        common=dict(event_key='gdelt:event:'+row['event_id'],observation_id=identity('grr.as_of.v1.b02.proposed',row['feed'],[row['record_id'],row['input_release_id'],row['parser_version']]),
            record_id=row['record_id'],available_at=row['available_at'])
        if row['feed']=='events':common.update(goldstein=row['goldstein'],quad_class=row['quad_class'],event_occurrence_day=row['event_occurrence_day'])
        else:common.update(document_id=row['document_id'],tone=row['tone'])
        return common
    write(inputs/(case+'_events.jsonl'),[native_source(r) for r in events]);write(inputs/(case+'_mentions.jsonl'),[native_source(r) for r in mentions])
    write(inputs/(case+'_assignments.jsonl'),geography['event_regions']);write(expected/(case+'_features.jsonl'),result['features'])

# All history is included in both paths. Query chunking only bounds reference output.
history=rows(root/'tests/fixtures/b07/history.jsonl');bounds=read(root/'tests/fixtures/b07/expected.json')
write(inputs/'fixture_flat_features.jsonl',[flatten(r) for r in history])
first=min(date.fromisoformat(r['feature']['feature_day']) for r in history);last=max(date.fromisoformat(r['feature']['feature_day']) for r in history)
all_baselines=[];cursor=first
while cursor<=last:
    finish=min(cursor+timedelta(days=31),last+timedelta(days=1))
    result=baseline(history,start=cursor.isoformat()+'T00:00:00Z',end=finish.isoformat()+'T00:00:00Z',cutoff=bounds['cutoff'],data_mode='fixture',resources=baseline_resources(root))
    all_baselines.extend(result['baselines']);cursor=finish
source_index={digest(row):row for row in history}
risk_inputs=[dict(baseline=b,support=support(source_index[b['source_observation_id']])) for b in all_baselines]
risk_result=risk(risk_inputs,start=bounds['query_start'],end=bounds['query_end'],cutoff=bounds['cutoff'],data_mode='fixture',resources=risk_resources(root))
write(expected/'fixture_features.jsonl',[r['feature'] for r in history if bounds['query_start'][:10]<=r['feature']['feature_day']<bounds['query_end'][:10]])
write(expected/'fixture_baselines.jsonl',[b for b in all_baselines if bounds['query_start'][:10]<=b['feature_day']<bounds['query_end'][:10]])
write(expected/'fixture_scores.jsonl',risk_result['scores'])
with gzip.open(root/'tests/fixtures/b08/history.jsonl.gz','rt',encoding='utf-8') as source:
    golden=[json.loads(line) for line in source]
write(inputs/'golden_baselines.jsonl',[flat_baseline(row) for row in golden])
write(expected/'golden_scores.jsonl',read(project/'artifacts/b08/fixture-20261208/snapshot.json')['scores'])
write(bundle/'risk_policy.json',risk_resources(root)[0],False)
write(bundle/'bundle_context.json',dict(version='grr.spark_reference.v1.b09.proposed',release_id='grr-b09-20261128-private-v1',run_id='b09-20261208',
    silver_hdfs='/user/hk4469_nyu_edu/global-risk-radar/silver/grr-silver-20261128T2300Z-private-v1/release',
    silver_manifest_sha256=receipt['manifest_sha256'],lineage=lineage,absolute_tolerance=1e-9,relative_tolerance=1e-9,
    real=dict(start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:00:00Z'),
    fixture=dict(start=bounds['query_start'],end=bounds['query_end'],cutoff=bounds['cutoff']),
    golden=dict(start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:15:00Z'),
    methodology_status='draft_not_frozen',alerts_enabled=False),False)
print(json.dumps(dict(bundle=str(bundle),files=len(list(bundle.rglob('*.json*'))),history_feature_rows=len(history),reference_baseline_history=len(all_baselines),golden_baselines=len(golden))))
