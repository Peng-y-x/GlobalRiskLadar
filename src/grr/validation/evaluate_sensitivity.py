"""Exploratory asset P98 support sensitivity, holding upstream scores and label policy fixed."""
import argparse,bisect,csv,gzip,json,math
from collections import defaultdict, deque, Counter
from datetime import date
from pathlib import Path
from grr.validation.core import DAY,dates,alerts,match,metrics
from grr.validation.evaluate_comparisons import sha,read,dump,jsonl

def calibrate(rows, minimum):
    history=deque(); ordered=[]; result={}
    for d,r in sorted(rows.items()):
        while history and history[0][0]<d-365*DAY:
            _,v=history.popleft(); ordered.pop(bisect.bisect_left(ordered,v))
        n=len(ordered)
        if n!=r['threshold_valid_days']:
            raise ValueError(f'prior count mismatch {d}')
        t=ordered[math.ceil(.98*n)-1] if n>=minimum else None
        if minimum==300 and t!=r['threshold']:
            raise ValueError(f'original threshold mismatch {d}')
        result[d]=dict(r,threshold=t)
        if r['score'] is not None:
            history.append((d,r['score'])); bisect.insort(ordered,r['score'])
    return result

def main():
    p=argparse.ArgumentParser()
    for k in ['daily','evidence','original','output']:p.add_argument('--'+k,type=Path,required=True)
    a=p.parse_args(); a.output.mkdir(parents=True,exist_ok=True)
    start=date(2024,1,1);end=date(2025,1,1);source=date(2022,6,28);follow=date(2025,2,1)
    inputs=[a.daily,a.original,a.evidence/'real-labels/labels_daily.jsonl',a.evidence/'real-labels/disruptions.jsonl',a.evidence/'cohort/cohort.jsonl']
    grouped=defaultdict(lambda:defaultdict(dict))
    with gzip.open(a.daily,'rt') as f:
        for line in f:
            r=json.loads(line);d=date.fromisoformat(r['day']); rr=grouped[r['variant']][r['asset_id']]
            assert d not in rr and not r['formal_alerts_enabled'];rr[d]=r
    labels=defaultdict(set);eps=defaultdict(list)
    for r in read(inputs[2]):
        if r['eligible']:labels[r['asset_id']].add(date.fromisoformat(r['day']))
    for r in read(inputs[3]):eps[r['asset_id']].append(r)
    cohort={r['asset_id'] for r in read(inputs[4]) if r['selected']}
    assert len(cohort)==48 and len(grouped)==7
    all_days=set(dates(source,end)); yr=set(dates(start,end))
    original={r['variant']:r for r in json.loads(a.original.read_text())['variants']}
    coverage=[]; metric_rows=[]; alert_rows=[]; matches_rows=[]; episode_rows=[]; asset_rows=[]; parity=0
    original_support={}
    for v,by in grouped.items():
        assert set(by)==cohort and all(set(rr)==all_days for rr in by.values())
        for minimum in [300,180,120,90,60]:
            joint=set(); supported=set(); threshold=set(); support=set(); states=[]; matched=[]; eligible=[]; reference=0; known=0; concurrent=set()
            for aid,raw in sorted(by.items()):
                rows=calibrate(raw,minimum)
                if minimum==300:parity+=len(rows)
                sup={d for d,r in rows.items() if r['score'] is not None and r['threshold'] is not None}
                exp={d for d,r in rows.items() if r['score'] is not None}
                thr={d for d,r in rows.items() if r['threshold'] is not None}
                j=sup&yr&labels[aid]
                joint.update((aid,d) for d in j); supported.update((aid,d) for d in exp&yr);threshold.update((aid,d) for d in thr&yr);support.update((aid,d) for d in sup&yr)
                asset_rows.append(dict(variant=v,min_prior_days=minimum,asset_id=aid,exposure_days=len(exp&yr),threshold_days=len(thr&yr),score_threshold_days=len(sup&yr),joint_days=len(j),first_joint_day=str(min(j)) if j else None))
                _,al=alerts(rows,source,end)
                eval_al={x['episode_id']:x for x in al if start<=date.fromisoformat(x['alert_available_at'][:10])<end}
                reference+=len(eval_al);known+=sum(x['known_start'] for x in eval_al.values())
                ok_eps=[]
                for ep in eps[aid]:
                    onset=date.fromisoformat(ep['onset'])
                    if onset not in yr:continue
                    n=sum(d in sup for d in dates(onset-31*DAY,onset-DAY))
                    ok=n==30 and not ep.get('left_censored') and onset in labels[aid]
                    if ok:ok_eps.append(ep)
                    episode_rows.append(dict(variant=v,min_prior_days=minimum,asset_id=aid,onset=ep['onset'],eligible_lead_days=n,evaluable=ok))
                cand,mm,ss=match(ok_eps,al,follow,labels[aid]);unknown=[date.fromisoformat(x['onset']) for x in eps[aid] if x not in ok_eps]
                known_by={x['episode_id']:x['known_start'] for x in al}
                concurrent.update((aid,c['onset']) for c in cand if c['lead_days']==0 and known_by[c['episode_id']])
                for s in ss:
                    if s['episode_id'] not in eval_al:continue
                    alert=eval_al[s['episode_id']];av=date.fromisoformat(alert['alert_available_at'][:10])
                    if s['state']=='unmatched_evaluable' and any(av<=x<=av+30*DAY for x in unknown):s['state']='censored_or_unknown'
                    states.append(s);alert_rows.append(dict(alert,variant=v,min_prior_days=minimum,asset_id=aid,match_state=s['state'],formal_alerts_enabled=False))
                eligible.extend(ok_eps);matched.extend(mm)
                alert_by={x['episode_id']:x for x in al}
                for x in mm:
                    av=alert_by[x['episode_id']]['alert_available_at']
                    matches_rows.append(dict(x,variant=v,min_prior_days=minimum,asset_id=aid,alert_available_at=av,preperiod=av[:10]<'2024-01-01'))
            if minimum==300:original_support[v]=joint
            assert original_support[v]<=joint
            counts=Counter(s['state'] for s in states)
            row=dict(variant=v,min_prior_days=minimum,assets_with_exposure=len({a for a,d in supported}),exposure_days=len(supported),assets_with_threshold=len({a for a,d in threshold}),threshold_days=len(threshold),score_threshold_days=len(support),joint_days=len(joint),joint_coverage_pct=100*len(joint)/(48*366),joint_days_shared_with_300=len(joint&original_support[v]),evaluable_disruptions=len(eligible),reference_alerts=reference,known_start_alerts=known,evaluable_alerts=counts['matched']+counts['unmatched_evaluable'],unmatched_alerts=counts['unmatched_evaluable'],censored_alerts=counts['censored_or_unknown'],assets_with_joint_eligibility=len({a for a,d in joint}),matches=len(matched),matched_2024_alerts=counts['matched'])
            for r in metrics(eligible,matched,states,len(joint)):
                metric_rows.append(dict(r,variant=v,min_prior_days=minimum))
                if r['metric'] in ['disruption_recall','unmatched_alert_fraction','median_lead_days']:row[r['metric']]=r['estimate']
            metric_rows.append(dict(metric='concurrent_detection',variant=v,min_prior_days=minimum,numerator=len(concurrent),denominator=len(eligible),estimate=len(concurrent)/len(eligible) if eligible else None))
            row['lead_days_min']=min((x['lead_days'] for x in matched),default=None)
            row['lead_days_max']=max((x['lead_days'] for x in matched),default=None)
            if minimum==300:
                assert all(row[k]==original[v][k] for k in row.keys()&original[v].keys()), (v,row,original[v])
            coverage.append(row)
    for name,rr in [('coverage.csv',coverage),('asset_coverage.csv',asset_rows)]:
        with (a.output/name).open('w') as f:
            w=csv.DictWriter(f,fieldnames=list(rr[0]),lineterminator='\n');w.writeheader();w.writerows(rr)
    for name,rr in [('metrics',metric_rows),('reference_alerts',alert_rows),('matches',matches_rows),('episodes',episode_rows)]:jsonl(a.output/(name+'.jsonl'),rr)
    dump(a.output/'summary.json',dict(results=coverage,original_threshold_rows_exactly_reproduced=parity,original_summary_parity=True,formal_alerts_enabled=False,mode='exploratory retrospective; not as-published; no parameter selection or production changes',all_asset_days=48*366,disruptions_2024=sum(start<=date.fromisoformat(x['onset'])<end for aid in cohort for x in eps[aid])))
    dump(a.output/'manifest.json',dict(input_sha256={str(x):sha(x) for x in inputs},output_sha256={x.name:sha(x) for x in sorted(a.output.iterdir()) if x.is_file() and x.name!='manifest.json'},source_script_sha256=sha(Path(__file__))))
if __name__=='__main__':main()
