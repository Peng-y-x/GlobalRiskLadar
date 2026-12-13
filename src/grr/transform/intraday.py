"""B10 bounded, provisional rolling reference. No daily threshold reuse."""
from collections import defaultdict
from datetime import date, timedelta
import json
import math
from pathlib import Path
import statistics

from .as_of import build_snapshot, digest, instant, resolve_region_documents, utc
from .baselines import load_resources as baseline_resources
from .daily_features import coverage_intervals, complete_day
from .geography import normalize_snapshot
from .risk import combine

ROOT=Path(__file__).resolve().parents[3]
VERSION='grr.intraday.v1.b10.proposed'
FIELDS={'V':'volume_raw','S':'severity_raw','T':'tone_raw'}


def endpoint(value):
    value=instant(value)
    if value.minute%15 or value.second or value.microsecond:
        raise ValueError('Endpoint must be a UTC quarter-hour')
    return value


def slot(value):return endpoint(value).strftime('%H:%M')


def load_resources(root=ROOT):
    root=Path(root);folder=root/'configs/model'
    policy=json.loads((folder/'intraday.v1.proposed.json').read_text())
    baseline,daily=baseline_resources(root)
    from .daily_features import load_resources as daily_resources
    resources=daily_resources(root)
    if digest(policy)!=(folder/'intraday.v1.proposed.sha256').read_text().strip():
        raise ValueError('Intraday policy hash mismatch')
    if policy['version']!=VERSION or policy['baseline_policy_sha256']!=digest(baseline):
        raise ValueError('Unsupported intraday policy lineage')
    if (policy['lookback_days'],policy['minimum_valid_days'],policy['daily_threshold_reuse'],policy['alerts_enabled'])!=(90,60,False,False):
        raise ValueError('Unsupported intraday calibration')
    return policy,baseline,resources


def rolling_features(events,mentions,*,end,cutoff,data_mode,resources,coverage,requested_regions=()):
    """Same event/document arithmetic as B06, resolving tone over the whole window."""
    policy,baseline,daily=resources;t=endpoint(end);c=instant(cutoff);a=t-timedelta(hours=24)
    if c<t:raise ValueError('Cutoff cannot precede endpoint')
    if data_mode not in ('fixture','real','replay'):raise ValueError('Invalid data mode')
    # Simulated endpoint is the source clock, even if operational replay occurs later.
    # Neither a later caller cutoff nor a replay send time admits a source after t.
    base=build_snapshot(events,mentions,start=utc(a),end=utc(t),cutoff=utc(t-timedelta(microseconds=1)))
    if base['context']['data_mode'] not in (None,data_mode) or base['context']['config_sha256'] not in (None,daily[0]['input_methodology_sha256']):
        raise ValueError('Mixed source mode/methodology')
    geo=normalize_snapshot(base,daily[1],daily[2]);members=defaultdict(list)
    for r in geo['event_regions']:members[(r['region_kind'],r['region_id'])].append(r)
    for r in requested_regions:
        if set(r)!={'region_kind','region_id'} or r['region_kind'] not in ('country','cell') or not isinstance(r['region_id'],str) or not r['region_id']:
            raise ValueError('Invalid requested region')
        members.setdefault((r['region_kind'],r['region_id']),[])
    events_by_key={r['event_key']:r for r in base['events']};docs=defaultdict(list)
    for r in base['event_documents']:docs[r['event_key']].append(r)
    intervals=coverage_intervals(coverage)
    complete=complete_day(intervals,a,t,t,coverage['complete_claim_allowed'])
    result=[]
    for (kind,region),assignments in sorted(members.items()):
        keys=sorted({r['event_key'] for r in assignments})
        edocs=[r for key in keys for r in docs[key]]
        rdocs=resolve_region_documents(edocs,assignments)
        valid=[key for key in keys if events_by_key[key]['goldstein'] is not None and docs[key]]
        denominator=sum(len(docs[key]) for key in valid)
        numerator=math.fsum(-events_by_key[key]['goldstein']*len(docs[key]) for key in valid)
        tones=[r['tone'] for r in rdocs if r['tone'] is not None]
        conflicts=sum(events_by_key[k]['quad_class'] in (3,4) for k in keys)
        support=dict(event_count=len(keys),document_count=len(rdocs),severity_event_count=len(valid),
            severity_document_count=len({r['document_id'] for key in valid for r in docs[key]}),tone_document_count=len(tones))
        reasons=['methodology_not_frozen','intraday_provisional']
        if not complete:reasons.append('incomplete_window_coverage')
        row=dict(schema_version=VERSION,record_kind='rolling_feature',data_mode=data_mode,
            region_kind=kind,region_id=region,window_kind='rolling_24h',window_start=utc(a),window_end=utc(t),
            utc_slot=slot(end),as_of_cutoff=utc(t),source_clock='original_available_at',
            feature_policy_sha256=digest(policy),data_complete=complete,support=support,
            volume_raw=conflicts/len(keys) if keys else None,
            severity_raw=numerator/denominator if denominator else None,tone_raw=-math.fsum(tones)/len(tones) if tones else None,
            conflict_event_count=conflicts,severity_numerator=numerator,severity_denominator=denominator,
            tone_sum=math.fsum(tones),source_observation_ids=sorted({events_by_key[k]['observation_id'] for k in keys}|
                {i for r in rdocs for i in r['mention_observation_ids']}),
            coverage_evidence=coverage['evidence'],quality_reasons=sorted(reasons),alerts_enabled=False)
        row['feature_id']=digest(row);result.append(row)
    return result


def eligible(row,component,baseline):
    count=row['support'];gate=baseline['support'][row['region_kind']]
    e=count['severity_event_count'] if component=='S' else count['event_count']
    d=count[{'V':'document_count','S':'severity_document_count','T':'tone_document_count'}[component]]
    raw=row[FIELDS[component]];reasons=[]
    if not row['data_complete']:reasons.append('incomplete_window_coverage')
    if e<gate['events']:reasons.append('insufficient_component_events')
    if d<gate['documents']:reasons.append('insufficient_component_documents')
    if raw is None:reasons.append('missing_raw_feature')
    return raw if not reasons else None,reasons


def check_feature(row,policy,data_mode):
    if row['feature_id']!=digest({k:v for k,v in row.items() if k!='feature_id'}):raise ValueError('Rolling feature content mismatch')
    if row['schema_version']!=VERSION or row['record_kind']!='rolling_feature' or row['data_mode']!=data_mode or row['feature_policy_sha256']!=digest(policy):
        raise ValueError('Mixed rolling feature lineage')
    end=endpoint(row['window_end'])
    if row['window_kind']!='rolling_24h' or row['utc_slot']!=slot(row['window_end']) or instant(row['window_start'])!=end-timedelta(days=1):
        raise ValueError('Invalid rolling feature bounds/grain')
    if instant(row['as_of_cutoff'])<end:raise ValueError('Feature known before its endpoint')
    if row['region_kind'] not in ('country','cell') or not isinstance(row['region_id'],str) or not row['region_id']:raise ValueError('Invalid region')
    if type(row['data_complete']) is not bool or any(type(v) is not int or v<0 for v in row['support'].values()):raise ValueError('Invalid support')
    for field in FIELDS.values():
        v=row[field]
        if v is not None and (type(v) not in (int,float) or not math.isfinite(v)):raise ValueError('Nonfinite rolling feature')


def make_baseline(features,daily_baselines,*,region_kind,region_id,end,known_at,available_at,data_mode,resources):
    """Immutable per-region/slot/date snapshot; source knowledge and publication separate."""
    policy,baseline,_=resources;t=endpoint(end);known=instant(known_at);available=instant(available_at)
    if known>available or known>t:raise ValueError('Snapshot knowledge must precede availability and endpoint')
    groups=defaultdict(list)
    for row in features:
        if instant(row['as_of_cutoff'])>known:continue
        check_feature(row,policy,data_mode)
        prior=endpoint(row['window_end'])
        if (row['region_kind'],row['region_id'],row['utc_slot'])!=(region_kind,region_id,slot(end)):continue
        offset=(t.date()-prior.date()).days
        if 1<=offset<=90:groups[prior.date()].append(row)
    selected=[max(rows,key=lambda r:(instant(r['as_of_cutoff']),r['feature_id'])) for _,rows in sorted(groups.items())]
    stats={}
    for component in FIELDS:
        pairs=[(row,eligible(row,component,baseline)[0]) for row in selected]
        pairs=[(r,v) for r,v in pairs if v is not None];values=[v for _,v in pairs]
        stats[component]=dict(valid_days=len(values),mean=statistics.mean(values) if values else None,
            sample_sd=statistics.stdev(values) if len(values)>=2 else None,
            history_feature_ids=[r['feature_id'] for r,_ in pairs],history_dates=[instant(r['window_end']).date().isoformat() for r,_ in pairs])
    # B07 P at d-1 already counts V on d-7..d-1 and standardizes that raw count
    # against its own prior daily history. Never use today's partial daily V.
    day=(t.date()-timedelta(days=1)).isoformat();candidates=[]
    for row in daily_baselines:
        if instant(row['as_of_cutoff'])>known:continue
        if (row['region_kind'],row['region_id'],row['feature_day'],row['component'])!=(region_kind,region_id,day,'P'):continue
        if row['baseline_id']!=digest({k:v for k,v in row.items() if k!='baseline_id'}):raise ValueError('Daily baseline content mismatch')
        if row['schema_version']!='grr.baseline_reference.v1.b07.proposed' or row['baseline_policy_sha256']!=digest(baseline) or row['data_mode']!=data_mode:
            raise ValueError('Mixed completed-day persistence lineage')
        candidates.append(row)
    p=max(candidates,key=lambda r:(instant(r['as_of_cutoff']),r['baseline_id'])) if candidates else None
    row=dict(schema_version=VERSION,record_kind='baseline_snapshot',data_mode=data_mode,
        region_kind=region_kind,region_id=region_id,window_kind='rolling_24h',utc_slot=slot(end),
        target_endpoint=utc(t),known_at=utc(known),available_at=utc(available),
        availability_clock='reference_replay_not_proven_historical_publication',
        intraday_policy_sha256=digest(policy),baseline_policy_sha256=digest(baseline),
        history_start=utc(t-timedelta(days=90)),history_end_exclusive=utc(t),statistics=stats,
        persistence_day=day,persistence_baseline_id=p['baseline_id'] if p else None,
        persistence_raw=p['current_raw'] if p else None,persistence_z=p['z_value'] if p else None,
        persistence_volume_z_values=p['persistence_volume_z_values'] if p else [],
        persistence_dates=[(t.date()-timedelta(days=i)).isoformat() for i in range(7,0,-1)],
        alerts_enabled=False,methodology_status='draft_not_frozen')
    row['snapshot_id']=digest(row);return row


def check_snapshot(row,resources):
    policy,baseline,_=resources
    if row['snapshot_id']!=digest({k:v for k,v in row.items() if k!='snapshot_id'}):raise ValueError('Snapshot content mismatch')
    if row['availability_clock']!='reference_replay_not_proven_historical_publication':raise ValueError('Unsupported snapshot clock')
    if row['record_kind']!='baseline_snapshot' or row['schema_version']!=VERSION or row['intraday_policy_sha256']!=digest(policy) or row['baseline_policy_sha256']!=digest(baseline):
        raise ValueError('Snapshot policy mismatch')
    endpoint(row['target_endpoint'])
    t=endpoint(row['target_endpoint'])
    if row['utc_slot']!=slot(row['target_endpoint']) or row['window_kind']!='rolling_24h' or instant(row['known_at'])>min(instant(row['available_at']),t):raise ValueError('Invalid snapshot clock/grain')
    if row['history_start']!=utc(t-timedelta(days=90)) or row['history_end_exclusive']!=utc(t):raise ValueError('Invalid baseline calendar window')
    if row['persistence_day']!=(t.date()-timedelta(days=1)).isoformat() or row['persistence_dates']!=[(t.date()-timedelta(days=i)).isoformat() for i in range(7,0,-1)]:raise ValueError('Invalid completed-day dates')
    for stat in row['statistics'].values():
        n=stat['valid_days'];dates=[date.fromisoformat(d) for d in stat['history_dates']]
        if type(n) is not int or not 0<=n<=90 or len(dates)!=n or len(set(dates))!=n or len(stat['history_feature_ids'])!=n:
            raise ValueError('Invalid baseline history count')
        if any(not 1<=(t.date()-d).days<=90 for d in dates):raise ValueError('Out-of-range baseline history')
        for field in ('mean','sample_sd'):
            value=stat[field]
            if value is not None and (type(value) not in (int,float) or not math.isfinite(value)):raise ValueError('Invalid baseline statistic')
        if (n>0)!=(stat['mean'] is not None) or (n>=2)!=(stat['sample_sd'] is not None) or stat['sample_sd'] is not None and stat['sample_sd']<0:
            raise ValueError('Invalid baseline sample statistics')


def select_baseline(snapshots,feature,cutoff,resources):
    t=endpoint(feature['window_end']);c=instant(cutoff);eligible_rows=[]
    for row in snapshots:
        if instant(row['available_at'])>c:continue
        check_snapshot(row,resources)
        if row['data_mode']!=feature['data_mode']:continue
        if (row['region_kind'],row['region_id'],row['utc_slot'])!=(feature['region_kind'],feature['region_id'],feature['utc_slot']):continue
        if instant(row['target_endpoint'])<=t:eligible_rows.append(row)
    selected=max(eligible_rows,key=lambda r:(instant(r['target_endpoint']),instant(r['available_at']),r['snapshot_id'])) if eligible_rows else None
    status='missing' if selected is None else 'fresh' if instant(selected['target_endpoint'])==t else 'stale'
    return selected,status


def score_feature(feature,snapshots,*,cutoff,resources):
    policy,baseline,_=resources;check_feature(feature,policy,feature['data_mode'])
    if instant(cutoff)<instant(feature['window_end']):raise ValueError('Cutoff before window endpoint')
    snap,status=select_baseline(snapshots,feature,cutoff,resources);drivers=[];reasons=['intraday_provisional','same_slot_threshold_not_calibrated','methodology_not_frozen']
    if status!='fresh':reasons.append('baseline_'+status)
    for component in FIELDS:
        raw,current_reasons=eligible(feature,component,baseline);stat=snap['statistics'][component] if status=='fresh' else dict(valid_days=0,mean=None,sample_sd=None)
        z=None;why=list(current_reasons)
        if status!='fresh':why.append('baseline_'+status)
        if stat['valid_days']<60:why.append('insufficient_same_slot_history')
        if raw is not None and status=='fresh' and stat['valid_days']>=60:
            sd=stat['sample_sd'];mean=stat['mean']
            if sd==0:
                if abs(raw-mean)<=baseline['zero_sd_absolute_tolerance']:z=0.0
                else:why.append('zero_variance_new_value')
            else:z=(raw-mean)/sd
        drivers.append(dict(component=component,current_raw=feature[FIELDS[component]],z_value=z,valid_days=stat['valid_days'],
            mean=stat['mean'],sample_sd=stat['sample_sd'],quality_reasons=sorted(set(why))))
    p=snap['persistence_z'] if status=='fresh' else None
    drivers.append(dict(component='P',current_raw=snap['persistence_raw'] if status=='fresh' else None,z_value=p,
        source_baseline_id=snap['persistence_baseline_id'] if snap else None,
        quality_reasons=[] if p is not None else ['completed_day_persistence_missing_or_ineligible']))
    values=[r['z_value'] for r in drivers];combined=combine(values)
    for driver,contribution in zip(drivers,combined['contributions']):
        driver['contribution_to_u']=contribution
        if driver['z_value'] is None:reasons.append('missing_required_component:'+driver['component'])
    result=dict(schema_version=VERSION,record_kind='intraday_score',data_mode=feature['data_mode'],
        region_kind=feature['region_kind'],region_id=feature['region_id'],variant='core',model_version='grr.core.rolling24h.b10.proposed',
        window_kind='rolling_24h',window_start=feature['window_start'],window_end=feature['window_end'],utc_slot=feature['utc_slot'],
        as_of_cutoff=utc(instant(cutoff)),intraday_policy_sha256=digest(policy),source_feature_id=feature['feature_id'],
        baseline_snapshot_id=snap['snapshot_id'] if snap else None,baseline_available_at=snap['available_at'] if snap else None,
        baseline_availability_clock='reference_replay_not_proven_historical_publication',
        baseline_status=status,persistence_day=snap['persistence_day'] if snap else None,
        support=feature['support'],data_complete=feature['data_complete'],drivers=drivers,u=combined['u'],score=combined['score'],
        threshold=None,reference_crossing=None,threshold_grain='same_UTC_slot_only_unapproved',
        provisional=True,alerts_enabled=False,quality_reasons=sorted(set(reasons)))
    result['score_id']=digest(result);return result
