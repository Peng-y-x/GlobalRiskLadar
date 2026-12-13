"""B11 bounded dependency repair over eligible daily sufficient statistics.

Inputs are versioned B07 support-gated daily projections. As-published and
restated releases have distinct namespaces; a repair never changes an original
release. The planner is conservative about support/lineage changes.
"""
from copy import deepcopy
from datetime import date,timedelta
import math

from .as_of import digest,instant
from .baselines import standardize,persistence,supported
from .risk import combine,calibrate,crossing,VARIANTS

VERSION='grr.repair.v1.b11.proposed'
COMPONENTS=('V','S','T','G')


def project_daily(envelopes,resources):
    """Use the existing B07 support gates; keep raw diagnostics in upstream data."""
    baseline=resources[0];result=[]
    for obs in envelopes:
        feature=obs['feature']
        if feature['feature_id']!=digest({k:v for k,v in feature.items() if k!='feature_id'}):raise ValueError('Daily feature hash mismatch')
        row=dict(region_kind=feature['region_kind'],region_id=feature['region_id'],day=feature['feature_day'],
            known=feature['as_of_cutoff'],data_mode=feature['data_mode'],
            values={c:supported(obs,c,baseline)[0] for c in COMPONENTS},source_feature_id=feature['feature_id'],
            baseline_policy_sha256=digest(baseline),projection='B07_support_gated_eligible_raw_values')
        row['observation_id']=digest(row);result.append(row)
    return result


def span(days,first,last,end):
    return sorted({d+timedelta(days=n) for d in days for n in range(first,last+1) if d+timedelta(days=n)<=end})


def plan_repair(changes,*,end,repair_cutoff,baseline_policy_sha256):
    end=date.fromisoformat(end);instant(repair_cutoff)
    if not changes:raise ValueError('At least one identified revision is required')
    grouped={};seen=set()
    for change in changes:
        required={'region_kind','region_id','day','components','revision_id','original_release_id','old_observation_id','new_observation_id'}
        if set(change)!=required or change['region_kind'] not in ('country','cell') or not change['region_id'] or not change['revision_id']:
            raise ValueError('Explicit revision identity and region/date required')
        if not change['components'] or set(change['components'])-set(COMPONENTS):raise ValueError('Invalid changed component set')
        day=date.fromisoformat(change['day'])
        key=(change['region_kind'],change['region_id'],change['day'])
        if key in seen:raise ValueError('Coalesce revisions to one old/new pair per region/date')
        seen.add(key)
        if day>end or day>instant(repair_cutoff).date():raise ValueError('Revision after repair horizon')
        item=grouped.setdefault((change['region_kind'],change['region_id']),{c:set() for c in COMPONENTS})
        for component in change['components']:item[component].add(day)
    partitions=[]
    for (kind,region),raw in sorted(grouped.items()):
        z={c:span(days,0,90,end) for c,days in raw.items()}
        praw=span(z['V'],0,6,end);pz=span(praw,0,90,end)
        changed_dates=set().union(*raw.values())
        stages={'raw_'+c:sorted(changed_dates) for c in COMPONENTS}
        stages.update({'z_'+c:dates for c,dates in z.items()});stages.update(persistence_raw=praw,z_P=pz)
        for variant,components in VARIANTS.items():
            scores=sorted(set(pz)|{d for c in components if c!='P' for d in z[c]})
            thresholds=span(scores,1,365,end)
            stages['score_'+variant]=scores;stages['threshold_'+variant]=thresholds
            stages['crossing_'+variant]=sorted(set(scores)|set(thresholds))
        partitions.append(dict(region_kind=kind,region_id=region,stages={k:[d.isoformat() for d in v] for k,v in stages.items()}))
    result=dict(schema_version=VERSION,repair_cutoff=repair_cutoff,end=end.isoformat(),baseline_policy_sha256=baseline_policy_sha256,
        changes=deepcopy(changes),partitions=partitions,
        rules=dict(raw_to_z='current day plus 90 following calendar dates',volume_z_to_P='current plus 6 following dates',
            P_raw_to_z='current plus 90 following dates',score_to_threshold='following 365 dates; current excluded'),
        downstream=dict(owner='Persons 3 and 4',exposure_alerts='recompute for affected score/crossing dates and dependent asset/episode partitions',
            serving='publish a new coordinated serving pointer only after downstream acceptance; retain old pointer and vintage'))
    result['plan_id']=digest(result);return result


def _select(observations,cutoff,policy_sha):
    known=instant(cutoff);chosen={}
    for row in observations:
        if instant(row['known'])>known:continue
        if row['observation_id']!=digest({k:v for k,v in row.items() if k!='observation_id'}):raise ValueError('Observation content mismatch')
        if row['baseline_policy_sha256']!=policy_sha or set(row['values'])!=set(COMPONENTS):raise ValueError('Mixed daily projection policy')
        if row['region_kind'] not in ('country','cell') or not row['region_id']:raise ValueError('Invalid region')
        if row['data_mode'] not in ('fixture','real','replay'):raise ValueError('Invalid mode')
        for value in row['values'].values():
            if value is not None and (type(value) not in (int,float) or not math.isfinite(value)):raise ValueError('Nonfinite raw statistic')
        day=date.fromisoformat(row['day'])
        if day>instant(row['known']).date():raise ValueError('Feature day after knowledge bound')
        key=(row['region_kind'],row['region_id'],day.isoformat());rank=(instant(row['known']),row['observation_id'])
        if key not in chosen or rank>(instant(chosen[key]['known']),chosen[key]['observation_id']):chosen[key]=deepcopy(row)
    if len({r['data_mode'] for r in chosen.values()})>1:raise ValueError('Mixed projection modes')
    return chosen


def calculate(observations,*,start,end,cutoff,policy_sha,base=None,plan=None):
    """Restated calculation uses versions known by repair cutoff for all history.

    This is a retrospective vintage, never a replacement for point-in-time
    as-published predictions. Full and targeted calculation share identical math;
    targeted execution actually skips stages outside the dependency plan.
    """
    a,b=map(date.fromisoformat,(start,end));raw={k:v for k,v in _select(observations,cutoff,policy_sha).items() if k[2]<=end}
    if a>b or (b-a).days>1500:raise ValueError('Bounded daily calculation requires <=1501 dates')
    if (base is None)!=(plan is None):raise ValueError('Targeted repair needs both baseline release and plan')
    if base and (base['start']!=start or base['end']!=end or base['policy_sha256']!=policy_sha or instant(base['cutoff'])>instant(cutoff)):
        raise ValueError('Original vintage bounds/policy/cutoff mismatch')
    if plan and (plan['plan_id']!=digest({k:v for k,v in plan.items() if k!='plan_id'}) or plan['repair_cutoff']!=cutoff or plan['end']!=end or plan['baseline_policy_sha256']!=policy_sha):
        raise ValueError('Plan/cutoff/policy mismatch')
    regions=sorted({(k,r) for k,r,_ in raw}|({(k,r) for k,r,_,_ in base['cells']} if base else set()))
    cells=deepcopy(base['cells']) if base else {};counts={};allowed={}
    if plan:
        for item in plan['partitions']:
            for stage,dates in item['stages'].items():allowed[(item['region_kind'],item['region_id'],stage)]=set(dates)
    old_regions={(k,r) for k,r,_,_ in base['cells']} if base else set()
    def wanted(kind,region,day,stage):return not plan or (kind,region) not in old_regions or day in allowed.get((kind,region,stage),set())
    if plan:
        declared={(c['region_kind'],c['region_id'],c['day']):c for c in plan['changes']}
        previous=base['selected_sources']
        for key in set(previous)|set(raw):
            before=previous.get(key);after=raw.get(key)
            if before==after:continue
            change=declared.get(key)
            if change is None:raise ValueError('Unplanned selected source revision, including history before output start')
            if before is None or after is None:raise ValueError('Repair requires explicit old/new projections; use null-valued projection for removal')
            changed={c for c in COMPONENTS if before['values'][c]!=after['values'][c]}
            if not changed.issubset(change['components']):raise ValueError('Undeclared changed raw component')
            if before['data_mode']!=after['data_mode']:raise ValueError('Repair cannot change data mode')
        for key,row in raw.items():
            if start<=key[2]<=end:
                for c in COMPONENTS:
                    before=base['cells'].get((*key,'raw_'+c))
                    after=dict(value=row['values'][c],observation_id=row['observation_id'])
                    if before!=after and not wanted(*key,'raw_'+c):raise ValueError('Unplanned selected source revision')
        for kind,region,day,stage in base['cells']:
            if stage.startswith('raw_') and (kind,region,day) not in raw and not wanted(kind,region,day,stage):
                before=base['cells'][(kind,region,day,stage)]
                if before.get('observation_id') is not None:raise ValueError('Unplanned missing source observation')
        for change in plan['changes']:
            key=(change['region_kind'],change['region_id'],change['day'])
            if raw.get(key,{}).get('observation_id')!=change['new_observation_id']:raise ValueError('Repair revision is not the selected source version')
            if previous.get(key,{}).get('observation_id')!=change['old_observation_id']:raise ValueError('Repair parent observation mismatch')
    def store(kind,region,day,stage,value):
        cells[(kind,region,day,stage)]=value;counts[stage]=counts.get(stage,0)+1
    dates=[(a+timedelta(days=i)).isoformat() for i in range((b-a).days+1)]
    def get(kind,region,day,stage):return cells.get((kind,region,day.isoformat() if type(day) is date else day,stage))
    def value(kind,region,day,component):
        row=raw.get((kind,region,day.isoformat()));return row['values'][component] if row else None
    # Raw support and selected source lineage must be present for every query key.
    for kind,region in regions:
        for day in dates:
            d=date.fromisoformat(day)
            for c in COMPONENTS:
                if wanted(kind,region,day,'raw_'+c):
                    row=raw.get((kind,region,day));store(kind,region,day,'raw_'+c,dict(value=value(kind,region,d,c),observation_id=row['observation_id'] if row else None))
            for c in COMPONENTS:
                if wanted(kind,region,day,'z_'+c):
                    values=[value(kind,region,d-timedelta(days=i),c) for i in range(90,0,-1)]
                    values=[v for v in values if v is not None]
                    # The actual support masks were computed by B07 at projection.
                    store(kind,region,day,'z_'+c,standardize(value(kind,region,d,c),values))
    for kind,region in regions:
        for day in dates:
            d=date.fromisoformat(day)
            if wanted(kind,region,day,'persistence_raw'):
                values=[(get(kind,region,d-timedelta(days=i),'z_V') or {}).get('z_value') for i in range(6,-1,-1)]
                store(kind,region,day,'persistence_raw',dict(value=persistence(values),volume_z_values=values))
        for day in dates:
            d=date.fromisoformat(day)
            if wanted(kind,region,day,'z_P'):
                values=[(get(kind,region,d-timedelta(days=i),'persistence_raw') or {}).get('value') for i in range(90,0,-1)]
                store(kind,region,day,'z_P',standardize((get(kind,region,day,'persistence_raw') or {}).get('value'),[v for v in values if v is not None]))
            for variant,components in VARIANTS.items():
                if wanted(kind,region,day,'score_'+variant):
                    values=[(get(kind,region,day,'z_'+c) or {}).get('z_value') for c in components]
                    row=raw.get((kind,region,day))
                    if variant=='gkg' and (not row or row['data_mode']!='fixture'):values[-1]=None
                    store(kind,region,day,'score_'+variant,combine(values))
        for day in dates:
            d=date.fromisoformat(day)
            for variant in VARIANTS:
                if wanted(kind,region,day,'threshold_'+variant):
                    values=[(get(kind,region,d-timedelta(days=i),'score_'+variant) or {}).get('score') for i in range(365,0,-1)]
                    store(kind,region,day,'threshold_'+variant,calibrate([v for v in values if v is not None]))
                if wanted(kind,region,day,'crossing_'+variant):
                    store(kind,region,day,'crossing_'+variant,crossing((get(kind,region,day,'score_'+variant) or {}).get('score'),
                        (get(kind,region,day,'threshold_'+variant) or {}).get('threshold')))
    return dict(cells=cells,selected_sources=raw,recomputed=counts,start=start,end=end,cutoff=cutoff,policy_sha256=policy_sha)


def diff_vintages(original,restated):
    if original['policy_sha256']!=restated['policy_sha256']:raise ValueError('Repair must not change frozen mathematical policy')
    rows=[]
    for key in sorted(set(original['cells'])|set(restated['cells'])):
        before=original['cells'].get(key);after=restated['cells'].get(key)
        if before!=after:rows.append(dict(region_kind=key[0],region_id=key[1],day=key[2],stage=key[3],before=before,after=after,
            reason='late_source_revision_or_dependent_recalculation'))
    return rows
