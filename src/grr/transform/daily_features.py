"""B06 daily reference features under the existing draft as-of/geography policy."""
from collections import Counter,defaultdict
from datetime import timedelta
import json
import math
from pathlib import Path

from .as_of import build_snapshot,canonical,digest,instant,resolve_region_documents,utc
from .geography import load_resources as geo_resources,normalize_snapshot

ROOT=Path(__file__).resolve().parents[3]
VERSION='grr.daily_features.v1.b06.proposed'
RULES=dict(volume='count_distinct_QuadClass_3_or_4_events / count_all_distinct_events',
    severity='sum(distinct_event_documents * -valid_Goldstein) / sum(distinct_event_documents_for_valid_Goldstein)',
    tone='-sum(valid_latest_region_day_document_tone) / count(valid_latest_region_day_document_tone)',
    day='selected_event_UTC_availability_day; matched_mentions_same_day_and_cutoff',
    selection='B02_latest_eligible_before_window_filter',tone_dedup='resolve_within_region_and_day_after_event_membership',
    null_tone='omit_latest_null_without_fallback; valid_zero_retained',zero_denominator='null_with_component_reason',
    missing_days='no_implicit_region_or_day_fill; explicit_requested_empty_regions_are_null',
    partial_day='retain_diagnostic_raw_features; never_claim_complete_daily_observation',
    support='counts_only_in_B06; minimum_support_and_baselines_are_B07',gkg='separate_B05; not_a_core_B06_statistic')


def load_resources(root=ROOT):
    root=Path(root);folder=root/'configs/model'
    policy=json.loads((folder/'daily_features.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(policy)!=(folder/'daily_features.v1.proposed.sha256').read_text().strip() or policy['version']!=VERSION or policy['rules']!=RULES:
        raise ValueError('Unsupported daily feature policy/hash')
    geo,crosswalk=geo_resources(root)
    if policy['geo_config_sha256']!=digest(geo) or policy['input_methodology_sha256']!=geo['input_methodology_sha256']:
        raise ValueError('B06 input geography/methodology mismatch')
    return policy,geo,crosswalk


def day_bounds(start,end):
    a,b=map(instant,(start,end))
    if a>=b or (b-a).days>31 or any((v.hour,v.minute,v.second,v.microsecond)!=(0,0,0,0) for v in (a,b)):
        raise ValueError('B06 requires 1-31 complete UTC calendar-day query boundaries')
    return a,b


def coverage_intervals(coverage):
    if set(coverage)!={'intervals','evidence','complete_claim_allowed'} or not isinstance(coverage['evidence'],str) or not coverage['evidence'] or type(coverage['complete_claim_allowed']) is not bool:
        raise ValueError('Explicit coverage evidence required')
    intervals=[]
    for item in coverage['intervals']:
        if set(item)!={'start','end'}:raise ValueError('Invalid coverage interval')
        a,b=map(instant,(item['start'],item['end']))
        if a>=b:raise ValueError('Invalid coverage bounds')
        intervals.append((a,b))
    return sorted(intervals)


def complete_day(intervals,start,end,cutoff,allowed):
    if not allowed or cutoff<end-timedelta(microseconds=1):return False
    cursor=start
    for a,b in intervals:
        if a>cursor:break
        cursor=max(cursor,b)
        if cursor>=end:return True
    return False


def build_reference(events,mentions,*,start,end,cutoff,data_mode,resources,coverage,requested_regions=()):
    policy,geo,crosswalk=resources;a,b=day_bounds(start,end);c=instant(cutoff)
    if data_mode not in ('fixture','real','replay'):raise ValueError('Invalid data mode')
    intervals=coverage_intervals(coverage)
    base=build_snapshot(events,mentions,start=utc(a),end=utc(b),cutoff=utc(c))
    if base['context']['data_mode'] not in (None,data_mode) or base['context']['config_sha256'] not in (None,policy['input_methodology_sha256']):
        raise ValueError('B06 source mode/methodology mismatch')
    geography=normalize_snapshot(base,geo,crosswalk)
    selected={row['event_key']:row for row in base['events']}
    assignments=defaultdict(list)
    for row in geography['event_regions']:
        day=instant(selected[row['event_key']]['available_at']).date().isoformat()
        assignments[(day,row['region_kind'],row['region_id'])].append(row)
    requested=set()
    for region in requested_regions:
        if set(region)!={'region_kind','region_id'} or region['region_kind'] not in ('country','cell') or not isinstance(region['region_id'],str) or not region['region_id']:
            raise ValueError('Explicit country/cell region key required')
        requested.add((region['region_kind'],region['region_id']))
    day=a
    while day<b:
        for kind,identifier in requested:assignments.setdefault((day.date().isoformat(),kind,identifier),[])
        day+=timedelta(days=1)
    event_docs=defaultdict(list);matched=defaultdict(list)
    for row in base['event_documents']:event_docs[row['event_key']].append(row)
    for row in base['mentions']:
        if row['join_status']=='matched':matched[row['event_key']].append(row)
    features=[];event_support=[];document_support=[]
    for (day,kind,identifier),members in sorted(assignments.items()):
        begin=instant(day+'T00:00:00Z');finish=begin+timedelta(days=1)
        keys=sorted({row['event_key'] for row in members})
        docs=[doc for key in keys for doc in event_docs[key]]
        region_docs=resolve_region_documents(docs,members)
        all_mentions=[row for key in keys for row in matched[key]]
        conflicts=sum(selected[key]['quad_class'] in (3,4) for key in keys)
        valid_severity=[(key,len(event_docs[key])) for key in keys if selected[key]['goldstein'] is not None and event_docs[key]]
        severity_numerator=math.fsum(-selected[key]['goldstein']*count for key,count in valid_severity)
        severity_denominator=sum(count for _,count in valid_severity)
        valid_tones=[row['tone'] for row in region_docs if row['tone'] is not None]
        tone_sum=math.fsum(valid_tones)
        latest=max([instant(selected[key]['available_at']) for key in keys]+[instant(row['available_at']) for row in all_mentions],default=None)
        complete=complete_day(intervals,begin,finish,c,coverage['complete_claim_allowed'])
        reasons=['methodology_not_frozen']
        if not complete:reasons.append('incomplete_day_coverage')
        if not keys:reasons.append('zero_events')
        if not severity_denominator:reasons.append('no_valid_severity_document_weight')
        if not valid_tones:reasons.append('no_valid_document_tone')
        invalid_quad=sum(selected[key]['quad_class'] is None for key in keys)
        invalid_goldstein=sum(selected[key]['goldstein'] is None for key in keys)
        if invalid_quad:reasons.append('events_missing_quadclass_in_volume_denominator')
        if invalid_goldstein:reasons.append('events_missing_goldstein_excluded_from_severity')
        if len(valid_tones)<len(region_docs):reasons.append('latest_document_tone_missing_omitted')
        row=dict(schema_version=VERSION,data_mode=data_mode,region_kind=kind,region_id=identifier,region_key=kind+':'+identifier,
            feature_day=day,window_kind='daily',window_start=utc(begin),window_end=utc(finish),as_of_cutoff=utc(c),
            latest_input_available_at=utc(latest) if latest else None,
            config_sha256=policy['input_methodology_sha256'],feature_policy_sha256=digest(policy),geo_config_sha256=digest(geo),
            methodology_status='draft_not_frozen',scoring_enabled=False,data_complete=complete,
            coverage_status='complete_verified_source_interval' if complete else 'partial_or_unverified',
            event_count=len(keys),conflict_event_count=conflicts,invalid_quad_class_count=invalid_quad,
            invalid_goldstein_event_count=invalid_goldstein,events_without_documents=sum(not event_docs[key] for key in keys),
            event_document_count=len(docs),document_count=len(region_docs),matched_mention_count=len(all_mentions),
            severity_event_count=len(valid_severity),severity_numerator=severity_numerator,severity_denominator=severity_denominator,
            tone_sum=tone_sum,tone_document_count=len(valid_tones),tone_missing_document_count=len(region_docs)-len(valid_tones),
            volume_raw=conflicts/len(keys) if keys else None,
            severity_raw=severity_numerator/severity_denominator if severity_denominator else None,
            tone_raw=-tone_sum/len(valid_tones) if valid_tones else None,quality_reasons=sorted(reasons))
        row['feature_id']=digest(row);features.append(row)
        for key in keys:
            event=selected[key]
            event_support.append(dict(feature_id=row['feature_id'],event_key=key,event_id=event['event_id'],
                observation_id=event['observation_id'],record_id=event['record_id'],available_at=event['available_at'],
                event_occurrence_day=event['event_occurrence_day'],quad_class=event['quad_class'],goldstein=event['goldstein'],
                distinct_document_count=len(event_docs[key]),document_ids=sorted(d['document_id'] for d in event_docs[key])))
        for doc in region_docs:document_support.append(dict(feature_id=row['feature_id'],feature_day=day,**doc))
    context=dict(version=VERSION,start=utc(a),end=utc(b),cutoff=utc(c),data_mode=data_mode,
        feature_policy_sha256=digest(policy),config_sha256=policy['input_methodology_sha256'],geo_config_sha256=digest(geo),
        coverage=coverage,requested_regions=[dict(region_kind=k,region_id=i) for k,i in sorted(requested)],
        methodology_status='draft_not_frozen',scoring_enabled=False)
    analytics=dict(features=features,event_support=event_support,document_support=document_support)
    return dict(context=context,snapshot_id=digest(dict(context=context,**analytics)),**analytics,
        counts=dict(input_events=len(events),input_mentions=len(mentions),b02=base['counts'],geography=geography['counts'],
            feature_rows=len(features),region_event_rows=len(event_support),region_document_rows=len(document_support),
            complete_feature_rows=sum(row['data_complete'] for row in features),
            feature_rows_by_kind=dict(sorted(Counter(row['region_kind'] for row in features).items()))))
