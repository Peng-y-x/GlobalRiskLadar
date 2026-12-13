"""B07 calendar-aware draft baselines; no invented history or real GKG approval."""
from collections import defaultdict,Counter
from datetime import date,timedelta
import json
import math
from pathlib import Path
import statistics

from .as_of import digest,instant,utc
from .daily_features import load_resources as daily_resources,day_bounds

ROOT=Path(__file__).resolve().parents[3]
VERSION='grr.baseline_reference.v1.b07.proposed'
COMPONENTS=('V','S','T','P','G')
RULES=dict(history='calendar_[d-90,d); missing_dates_absent; eligible_values_only',sd='sample_ddof_1',
    knowledge='feature_as_of_cutoff_is_conservative_knowledge_bound; no_publication_time_claim',
    selection='latest_feature_knowledge_then_feature_id_then_observation_id; history_known_by_target_version',
    V_support='all_events_and_distinct_region_documents',
    S_support='valid_severity_events_and_distinct_documents_on_valid_severity_events',
    T_support='all_events_and_valid_distinct_tone_documents',
    G_support='minimum_3_evaluable_articles; real_disabled_until_theme_freeze',
    completeness='incomplete_days_excluded_from_all_baseline_histories',
    zero_sd='zero_only_if_absolute_difference_le_1e-12; otherwise_null_zero_variance_new_value',
    persistence='count_V_strictly_greater_than_2_on_[d-6,d]; require_all_seven_valid; own_prior_90_day_baseline',
    history_vintages='each_prior_standardized_value_uses_its_selected_feature_versions_own_knowledge_bound',
    stage='draft_reference_calculations_only; scoring_disabled')


def load_resources(root=ROOT):
    root=Path(root);folder=root/'configs/model'
    policy=json.loads((folder/'baselines.v1.proposed.json').read_text())
    if digest(policy)!=(folder/'baselines.v1.proposed.sha256').read_text().strip() or policy['version']!=VERSION or policy['rules']!=RULES:
        raise ValueError('Unsupported baseline policy/hash')
    daily,geo,crosswalk=daily_resources(root)
    method=json.loads((folder/'methodology.v1.proposed.json').read_text())
    if policy['daily_policy_sha256']!=digest(daily) or policy['methodology_sha256']!=digest(method):raise ValueError('Baseline input policy mismatch')
    if (policy['lookback_days'],policy['minimum_valid_days'],policy['persistence_days'],policy['persistence_threshold'],policy['zero_sd_absolute_tolerance'])!=(90,60,7,2,1e-12):
        raise ValueError('Unsupported baseline parameters; version/review changes first')
    expected={'country':method['support_proposals']['country_day'],'cell':method['support_proposals']['cell_day']}
    if policy['support']!=expected or policy['gkg_minimum_articles']!=method['support_proposals']['gkg_articles_per_region_day']:
        raise ValueError('Support gates differ from draft P02')
    return policy,daily


def standardize(current,values,minimum=60,tolerance=1e-12):
    if minimum<2 or tolerance<0:raise ValueError('Invalid standardization parameters')
    if any(type(v) not in (int,float) or not math.isfinite(v) for v in values) or current is not None and (type(current) not in (int,float) or not math.isfinite(current)):
        raise ValueError('Standardization requires finite numbers or a null current')
    n=len(values);mean=statistics.mean(values) if n else None;sd=statistics.stdev(values) if n>=2 else None
    reasons=[];z=None
    if current is None:reasons.append('current_ineligible_or_missing')
    if n<minimum:reasons.append('insufficient_history')
    if not reasons:
        if sd==0:
            if abs(current-mean)<=tolerance:z=0.0
            else:reasons.append('zero_variance_new_value')
        else:z=(current-mean)/sd
    return dict(valid_days=n,mean=mean,sample_sd=sd,z_value=z,quality_reasons=reasons)


def persistence(values):
    if len(values)!=7 or any(value is None for value in values):return None
    if any(type(v) not in (int,float) or not math.isfinite(v) for v in values):raise ValueError('Invalid standardized volume')
    return sum(value>2 for value in values)


def supported(observation,component,policy):
    feature=observation['feature'];threshold=policy['support'][feature['region_kind']];reasons=[]
    if not feature['data_complete']:reasons.append('incomplete_day_coverage')
    field={'V':'volume_raw','S':'severity_raw','T':'tone_raw'}.get(component)
    if component=='G':
        gkg=observation['gkg']
        if gkg is None:return None,reasons+['gkg_disabled_pending_theme_freeze']
        raw=gkg['raw']
        if gkg['article_count']<policy['gkg_minimum_articles']:reasons.append('insufficient_gkg_articles')
    else:
        raw=feature[field]
        events=feature['severity_event_count'] if component=='S' else feature['event_count']
        documents={'V':feature['document_count'],'S':observation['severity_document_count'],'T':feature['tone_document_count']}[component]
        if events<threshold['events']:reasons.append('insufficient_component_events')
        if documents<threshold['documents']:reasons.append('insufficient_component_documents')
    if raw is None:reasons.append('missing_raw_feature')
    return (raw if not reasons else None),reasons


def build_reference(observations,*,start,end,cutoff,data_mode,resources):
    policy,daily=resources;a,b=day_bounds(start,end);global_cutoff=instant(cutoff)
    if data_mode not in ('fixture','real','replay'):raise ValueError('Invalid baseline data mode')
    groups=defaultdict(list);by_id={};feature_envelopes={};replay=0;future=0;future_day=0
    for original in observations:
        feature=original['feature'];known=instant(feature['as_of_cutoff'])
        if known>global_cutoff:future+=1;continue
        if date.fromisoformat(feature['feature_day'])>=b.date():future_day+=1;continue
        if set(original)!={'feature','severity_document_count','gkg'}:raise ValueError('Invalid baseline observation envelope')
        if feature['schema_version']!='grr.daily_features.v1.b06.proposed' or feature['data_mode']!=data_mode or feature['feature_policy_sha256']!=digest(daily):
            raise ValueError('Mixed/unsupported B06 features')
        if feature['feature_id']!=digest({k:v for k,v in feature.items() if k!='feature_id'}):raise ValueError('Feature identity/content mismatch')
        if instant(feature['window_start']).date().isoformat()!=feature['feature_day'] or instant(feature['window_end'])-instant(feature['window_start'])!=timedelta(days=1):
            raise ValueError('Expected daily input window')
        if feature['latest_input_available_at'] is not None and instant(feature['latest_input_available_at'])>known:raise ValueError('Feature source after its knowledge bound')
        if feature['data_complete'] and known<instant(feature['window_end'])-timedelta(microseconds=1):raise ValueError('Complete day declared before its end')
        count=original['severity_document_count']
        if type(count) is not int or not 0<=count<=min(feature['document_count'],feature['severity_denominator']):raise ValueError('Invalid distinct severity document support')
        gkg=original['gkg']
        if gkg is not None:
            if data_mode!='fixture' or set(gkg)!={'status','raw','article_count'} or gkg['status']!='fixture_only':raise ValueError('Real GKG disabled pending theme freeze')
            if type(gkg['article_count']) is not int or gkg['article_count']<0 or type(gkg['raw']) not in (int,float) or not math.isfinite(gkg['raw']) or not 0<=gkg['raw']<=1:raise ValueError('Invalid synthetic GKG')
        observation_id=digest(original)
        if feature['feature_id'] in feature_envelopes and feature_envelopes[feature['feature_id']]!=observation_id:
            raise ValueError('Conflicting support/GKG values for one feature version')
        feature_envelopes[feature['feature_id']]=observation_id
        if observation_id in by_id:replay+=1;continue
        row=dict(original,observation_id=observation_id,known=known,day=date.fromisoformat(feature['feature_day']))
        by_id[observation_id]=row;groups[(feature['region_kind'],feature['region_id'],row['day'])].append(row)
    for rows in groups.values():rows.sort(key=lambda r:(r['known'],r['feature']['feature_id'],r['observation_id']))
    cache={};raw_p_cache={}

    def choose(kind,region,day,known):
        return next((r for r in reversed(groups.get((kind,region,day),[])) if r['known']<=known),None)

    def raw_p(row):
        key=row['observation_id']
        if key in raw_p_cache:return raw_p_cache[key]
        f=row['feature'];values=[];ids=[]
        for offset in range(6,-1,-1):
            prior=choose(f['region_kind'],f['region_id'],row['day']-timedelta(days=offset),row['known'])
            values.append(evaluate(prior,'V')['z_value'] if prior else None)
            ids.append(prior['observation_id'] if prior else None)
        value=persistence(values)
        result=(value,[] if value is not None else ['persistence_requires_seven_valid_volume_days'],ids,values)
        raw_p_cache[key]=result;return result

    def evaluate(row,component):
        key=(row['observation_id'],component)
        if key in cache:return cache[key]
        feature=row['feature'];day=row['day'];kind=feature['region_kind'];region=feature['region_id']
        if component=='P':current,reasons,p_ids,p_values=raw_p(row)
        else:current,reasons=supported(row,component,policy);p_ids=[];p_values=[]
        history=[];observed=0
        for offset in range(90,0,-1):
            prior=choose(kind,region,day-timedelta(days=offset),row['known'])
            if prior is None:continue
            observed+=1
            value=raw_p(prior)[0] if component=='P' else supported(prior,component,policy)[0]
            if value is not None:history.append((prior,value))
        statistics_row=standardize(current,[value for _,value in history],policy['minimum_valid_days'],policy['zero_sd_absolute_tolerance'])
        raw=raw_p(row)[0] if component=='P' else feature[{'V':'volume_raw','S':'severity_raw','T':'tone_raw'}[component]] if component!='G' else row['gkg']['raw'] if row['gkg'] else None
        result=dict(schema_version=VERSION,region_kind=kind,region_id=region,region_key=kind+':'+region,
            feature_day=day.isoformat(),component=component,data_mode=data_mode,as_of_cutoff=utc(row['known']),
            source_feature_id=feature['feature_id'],source_observation_id=row['observation_id'],
            baseline_policy_sha256=digest(policy),methodology_status='draft_not_frozen',scoring_enabled=False,
            history_start=(day-timedelta(days=90)).isoformat(),history_end_exclusive=day.isoformat(),
            observed_history_days=observed,missing_calendar_days=90-observed,ineligible_history_days=observed-len(history),
            required_valid_days=60,current_raw=raw,current_support_eligible=current is not None,
            valid_history_days=[r['day'].isoformat() for r,_ in history],valid_history_observation_ids=[r['observation_id'] for r,_ in history],
            persistence_volume_observation_ids=p_ids,persistence_volume_z_values=p_values,
            **{k:v for k,v in statistics_row.items() if k!='quality_reasons'},
            quality_reasons=sorted(set(['methodology_not_frozen']+reasons+statistics_row['quality_reasons'])))
        result['baseline_id']=digest(result);cache[key]=result;return result

    selected=[]
    for kind,region,day in sorted(groups):
        if a.date()<=day<b.date():selected.append(choose(kind,region,day,global_cutoff))
    baselines=[evaluate(row,component) for row in selected for component in COMPONENTS]
    # Warm-up covers all available selected source dates, not invented calendar rows.
    warmup=[]
    for kind,region in sorted({(k,r) for k,r,_ in groups}):
        dates=sorted(d for k,r,d in groups if (k,r)==(kind,region));first_raw={c:None for c in COMPONENTS};first_z={c:None for c in COMPONENTS}
        for day in dates:
            row=choose(kind,region,day,global_cutoff)
            for component in COMPONENTS:
                value=evaluate(row,component)
                if value['current_support_eligible'] and first_raw[component] is None:first_raw[component]=day.isoformat()
                if value['z_value'] is not None and first_z[component] is None:first_z[component]=day.isoformat()
        warmup.append(dict(region_kind=kind,region_id=region,observed_days=len(dates),first_observed_day=dates[0].isoformat(),
            last_observed_day=dates[-1].isoformat(),first_supported_raw_day=first_raw,first_standardized_day=first_z))
    context=dict(version=VERSION,start=utc(a),end=utc(b),cutoff=utc(global_cutoff),data_mode=data_mode,
        baseline_policy_sha256=digest(policy),daily_policy_sha256=digest(daily),methodology_status='draft_not_frozen',scoring_enabled=False)
    analytics=dict(baselines=baselines,warmup=warmup)
    return dict(context=context,snapshot_id=digest(dict(context=context,**analytics)),**analytics,
        counts=dict(input_rows=len(observations),eligible_source_versions=len(by_id),replay_rows=replay,after_cutoff_rows=future,after_query_day_rows=future_day,
            selected_target_features=len(selected),baseline_rows=len(baselines),warmup_regions=len(warmup),
            standardized_rows_by_component={c:sum(r['component']==c and r['z_value'] is not None for r in baselines) for c in COMPONENTS}))
