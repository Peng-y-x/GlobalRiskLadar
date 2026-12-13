"""B08 draft risk index and exact, prior-only daily thresholds."""
from collections import defaultdict
from datetime import date,timedelta
import json
import math
from pathlib import Path

from .as_of import digest,instant,utc
from .baselines import load_resources as baseline_resources
from .daily_features import day_bounds

ROOT=Path(__file__).resolve().parents[3]
VERSION='grr.risk_reference.v1.b08.proposed'
VARIANTS={'core':('V','S','T','P'),'gkg':('V','S','T','P','G')}
RULES=dict(score='100*stable_sigmoid(mean(all_required_z)); never_reweight_missing_components',
    drivers='z/number_of_required_components; u_null_if_any_required_component_missing',
    threshold='calendar_[d-365,d); latest_known_score_version_per_day; valid_scores_only',
    quantile='exact_order_statistic_rank_ceil(98*n/100); integer_arithmetic',
    crossing='strict_score_greater_than_threshold; null_if_score_or_threshold_unavailable',
    partition='region_kind,region_id,variant,model_version,daily_grain,policy_hash',
    knowledge='inherited_B07_feature_as_of_cutoff_is_conservative_knowledge_bound; no_publication_claim',
    real_gkg='disabled_pending_theme_freeze',formal_alerts='disabled_for_all_draft_reference_rows',
    score_meaning='relative_anomaly_index_not_disruption_probability')


def load_resources(root=ROOT):
    root=Path(root);folder=root/'configs/model'
    policy=json.loads((folder/'risk.v1.proposed.json').read_text())
    if digest(policy)!=(folder/'risk.v1.proposed.sha256').read_text().strip() or policy['version']!=VERSION or policy['rules']!=RULES:
        raise ValueError('Unsupported risk policy/hash')
    baseline,daily=baseline_resources(root)
    if policy['baseline_policy_sha256']!=digest(baseline):raise ValueError('Risk baseline policy mismatch')
    if policy['minimum_threshold_days']!=300 or policy['threshold_lookback_days']!=365 or policy['variants']!={k:list(v) for k,v in VARIANTS.items()}:
        raise ValueError('Unsupported risk/threshold parameters; review/version changes first')
    return policy,baseline


def stable_score(u):
    if type(u) not in (int,float) or not math.isfinite(u):raise ValueError('Finite pre-sigmoid value required')
    if u>=0:return 100/(1+math.exp(-u))
    e=math.exp(u);return 100*e/(1+e)


def combine(values):
    if not values:raise ValueError('At least one required component is necessary')
    if any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in values):raise ValueError('Invalid standardized component')
    contributions=[v/len(values) if v is not None else None for v in values]
    u=math.fsum(contributions) if all(v is not None for v in values) else None
    return dict(contributions=contributions,u=u,score=stable_score(u) if u is not None else None)


def calibrate(values,minimum=300):
    if minimum<1 or any(type(v) not in (int,float) or not math.isfinite(v) or not 0<=v<=100 for v in values):raise ValueError('Invalid threshold history')
    n=len(values);rank=(98*n+99)//100 if n else None
    return dict(valid_days=n,order_statistic_rank=rank,threshold=sorted(values)[rank-1] if n>=minimum else None,
        quality_reasons=[] if n>=minimum else ['insufficient_threshold_history'])


def crossing(score,threshold):return score>threshold if score is not None and threshold is not None else None


def build_reference(observations,*,start,end,cutoff,data_mode,resources):
    policy,baseline_policy=resources;a,b=day_bounds(start,end);global_cutoff=instant(cutoff)
    if data_mode not in ('fixture','real','replay'):raise ValueError('Invalid data mode')
    groups={};seen=set();future=0;future_day=0;replays=0
    for original in observations:
        row=original['baseline'];known=instant(row['as_of_cutoff'])
        if known>global_cutoff:future+=1;continue
        day=date.fromisoformat(row['feature_day'])
        if day>=b.date():future_day+=1;continue
        if set(original)!={'baseline','support'}:raise ValueError('Invalid score observation envelope')
        if row['schema_version']!='grr.baseline_reference.v1.b07.proposed' or row['data_mode']!=data_mode or row['baseline_policy_sha256']!=digest(baseline_policy):
            raise ValueError('Mixed/unsupported baseline source')
        if row['baseline_id']!=digest({k:v for k,v in row.items() if k!='baseline_id'}):raise ValueError('Baseline identity/content mismatch')
        if row['z_value'] is not None and (type(row['z_value']) not in (int,float) or not math.isfinite(row['z_value'])):raise ValueError('Invalid z value')
        if row['component'] not in ('V','S','T','P','G'):raise ValueError('Unsupported component')
        support=original['support']
        names={'event_count','document_count','severity_event_count','severity_document_count','tone_document_count','gkg_article_count'}
        if set(support)!=names or any(type(v) is not int or v<0 for v in support.values() if v is not None):raise ValueError('Invalid score support')
        if any(support[name] is None for name in names-{'gkg_article_count'}):raise ValueError('Core support cannot be null')
        observation_id=digest(original)
        if observation_id in seen:replays+=1;continue
        seen.add(observation_id)
        key=(row['region_kind'],row['region_id'],day,row['source_feature_id'],row['source_observation_id'],known)
        group=groups.setdefault(key,dict(rows={},support=support))
        if support!=group['support']:raise ValueError('Conflicting support for one source feature')
        previous=group['rows'].get(row['component'])
        if previous is not None and previous!=row:raise ValueError('Conflicting component for one source feature version')
        group['rows'][row['component']]=row
    by_partition=defaultdict(list)
    for (kind,region,day,feature_id,source_id,known),group in sorted(groups.items()):
        for variant,required in VARIANTS.items():
            values=[group['rows'].get(c,{}).get('z_value') for c in required]
            if variant=='gkg' and data_mode!='fixture':values[-1]=None
            result=combine(values);drivers=[];reasons=['methodology_not_frozen']
            for component,value,contribution in zip(required,values,result['contributions']):
                source=group['rows'].get(component)
                drivers.append(dict(component=component,z_value=value,contribution_to_u=contribution,
                    baseline_id=source['baseline_id'] if source else None,current_raw=source['current_raw'] if source else None,
                    valid_baseline_days=source['valid_days'] if source else 0,required_baseline_days=60,
                    current_support_eligible=source['current_support_eligible'] if source else False,
                    quality_reasons=source['quality_reasons'] if source else ['missing_component_baseline']))
                if value is None:
                    reasons.append('missing_required_component:'+component)
                    if source:reasons.extend('component:'+component+':'+reason for reason in source['quality_reasons'] if reason!='methodology_not_frozen')
            if variant=='gkg' and data_mode!='fixture':reasons.append('gkg_disabled_pending_theme_freeze')
            raw=dict(schema_version=VERSION,data_mode=data_mode,region_kind=kind,region_id=region,region_key=kind+':'+region,
                feature_day=day.isoformat(),window_kind='daily',variant=variant,model_version=policy['model_versions'][variant],
                as_of_cutoff=utc(known),source_feature_id=feature_id,source_observation_id=source_id,
                risk_policy_sha256=digest(policy),baseline_policy_sha256=digest(baseline_policy),
                required_components=list(required),component_mask=''.join('1' if v is not None else '0' for v in values),
                missing_components=[c for c,v in zip(required,values) if v is None],drivers=drivers,support=group['support'],
                u=result['u'],score=result['score'],score_status='reference_available' if result['score'] is not None else 'missing_required_components',
                methodology_status='draft_not_frozen',alerts_enabled=False,score_meaning='relative_anomaly_index_not_disruption_probability',
                quality_reasons=sorted(set(reasons)))
            raw['raw_score_id']=digest(raw)
            by_partition[(kind,region,variant,policy['model_versions'][variant])].append(raw)
    scores=[]
    for partition,rows in sorted(by_partition.items()):
        by_day=defaultdict(list)
        for row in rows:by_day[row['feature_day']].append(row)
        for versions in by_day.values():versions.sort(key=lambda r:(instant(r['as_of_cutoff']),r['source_feature_id'],r['source_observation_id'],r['raw_score_id']))
        def choose(day,known):return next((row for row in reversed(by_day.get(day,[])) if instant(row['as_of_cutoff'])<=known),None)
        for day in sorted(by_day):
            if not a.date()<=date.fromisoformat(day)<b.date():continue
            current=choose(day,global_cutoff);known=instant(current['as_of_cutoff']);d=date.fromisoformat(day);history=[];observed=0
            for offset in range(365,0,-1):
                prior=choose((d-timedelta(days=offset)).isoformat(),known)
                if prior is None:continue
                observed+=1
                if prior['score'] is not None:history.append(prior)
            calibration=calibrate([r['score'] for r in history],policy['minimum_threshold_days'])
            row=dict(current,threshold_history_start=(d-timedelta(days=365)).isoformat(),threshold_history_end_exclusive=day,
                threshold_observed_days=observed,threshold_missing_calendar_days=365-observed,
                threshold_ineligible_days=observed-len(history),threshold_valid_days=len(history),threshold_required_days=300,
                threshold_order_statistic_rank=calibration['order_statistic_rank'],threshold=calibration['threshold'],
                threshold_status='reference_available' if calibration['threshold'] is not None else 'insufficient_threshold_history',
                threshold_history_days=[r['feature_day'] for r in history],threshold_history_raw_score_ids=[r['raw_score_id'] for r in history],
                reference_crossing=crossing(current['score'],calibration['threshold']),
                quality_reasons=sorted(set(current['quality_reasons']+calibration['quality_reasons'])))
            row['score_id']=digest(row);scores.append(row)
    context=dict(version=VERSION,start=utc(a),end=utc(b),cutoff=utc(global_cutoff),data_mode=data_mode,risk_policy_sha256=digest(policy),
        baseline_policy_sha256=digest(baseline_policy),methodology_status='draft_not_frozen',alerts_enabled=False)
    return dict(context=context,snapshot_id=digest(dict(context=context,scores=scores)),scores=scores,
        counts=dict(input_rows=len(observations),source_baseline_versions=len(seen),replay_rows=replays,after_cutoff_rows=future,
            after_query_day_rows=future_day,source_feature_versions=len(groups),score_rows=len(scores),
            numeric_scores=sum(row['score'] is not None for row in scores),numeric_thresholds=sum(row['threshold'] is not None for row in scores),
            reference_crossings=sum(row['reference_crossing'] is True for row in scores),
            score_rows_by_variant={v:sum(r['variant']==v for r in scores) for v in VARIANTS}))
