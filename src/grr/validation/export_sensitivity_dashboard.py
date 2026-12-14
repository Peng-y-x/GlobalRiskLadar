"""Partitioned, private retrospective dashboard tables; no upstream score publication."""
import argparse,csv,gzip,json
from collections import defaultdict,Counter
from datetime import date
from pathlib import Path
from grr.validation.evaluate_sensitivity import calibrate
from grr.validation.evaluate_comparisons import read,sha,dump
from grr.validation.core import dates,DAY,alerts

def write_rows(path, rows):
    n=0
    with path.open('w',encoding='utf-8') as f:
        for r in rows:
            f.write(json.dumps(r,separators=(',',':'),allow_nan=False)+'\n');n+=1
    return n

def main():
    p=argparse.ArgumentParser()
    for k in ('daily','evidence','results','output'):p.add_argument('--'+k,type=Path,required=True)
    p.add_argument('--all-configs',action='store_true',help='Export all 35 daily partitions rather than original 7 and 4 exploratory Core partitions')
    a=p.parse_args();a.output.mkdir(parents=True,exist_ok=False)
    src=date(2022,6,28);start=date(2024,1,1);end=date(2025,1,1)
    labels=defaultdict(set);weights=defaultdict(dict);group=defaultdict(lambda:defaultdict(dict))
    for r in read(a.evidence/'real-labels/labels_daily.jsonl'):
        if r['eligible']:labels[r['asset_id']].add(date.fromisoformat(r['day']))
    for r in read(a.evidence/'cohort/asset_cells.jsonl'):weights[r['asset_id']][r['cell_id']]=r['weight']
    assets={r['asset_id']:r['name'] for r in read(a.evidence/'cohort/assets.jsonl')}
    with gzip.open(a.daily,'rt') as f:
        for line in f:
            r=json.loads(line);group[r['variant']][r['asset_id']][date.fromisoformat(r['day'])]=r
    summary=json.loads((a.results/'summary.json').read_text())['results']
    lookup={(r['variant'],r['min_prior_days']):r for r in summary}
    def by_config(p):
        result=defaultdict(list)
        for r in read(p):result[(r['variant'],r['min_prior_days'])].append(r)
        return result
    indexed={k:by_config(a.results/(k+'.jsonl')) for k in ('reference_alerts','matches','episodes','metrics')}
    partitions=[]
    for (variant,minimum),stats in lookup.items():
        if not a.all_configs and minimum!=300 and variant!='core':continue
        unit='raw_event_count' if variant=='neighborhood_count' else ('empirical_rank_0_100' if variant=='count_rank' else 'score_0_100')
        dest=a.output/variant/f'prior_{minimum}';dest.mkdir(parents=True)
        out=[]; threshold=[]; pre=[]; actual_counts=Counter()
        m_by=defaultdict(list)
        for m in indexed['matches'][(variant,minimum)]:m_by[m['asset_id']].append(m)
        for aid,raw in sorted(group[variant].items()):
            rr=calibrate(raw,minimum)
            mapped_weight=sum(weights[aid].values())
            for d,r in rr.items():
                eligible=r['score'] is not None
                calibrated=r['threshold'] is not None
                joint=eligible and calibrated and d in labels[aid]
                status='eligible' if eligible else ('no_numeric_cell_scores' if r['observed_cells']==0 else r['support_status'])
                base=dict(asset_id=aid,day=d.isoformat(),variant=variant,min_prior_days=minimum)
                common=dict(threshold=r['threshold'],threshold_valid_days=r['threshold_valid_days'],threshold_status='eligible' if calibrated else 'insufficient_asset_history')
                out.append(dict(base,**common,score=r['score'],score_unit=unit,eligible=eligible,primary=True,primary_experiment=(variant=='core' and minimum==300),reason=None if eligible else 'insufficient_support',support_status=status,mapped_cells=len(weights[aid]),mapped_weight=mapped_weight,observed_cells=r['observed_cells'],coverage=r['coverage'],observed_weight=r['coverage']*mapped_weight,source_available_at=r['source_available_at'],traffic_label_eligible=d in labels[aid],joint_eligible=joint,reference_only=True,formal_alerts_enabled=False))
                threshold.append(dict(base,**common,quantile=.98,history_days=365,score_unit=unit,threshold_method='nearest_rank',formal_alerts_enabled=False))
                if start<=d<end:
                    actual_counts['exposure_days']+=eligible;actual_counts['threshold_days']+=calibrated;actual_counts['joint_days']+=joint;actual_counts['score_threshold_days']+=eligible and calibrated
            _,al=alerts(rr,src,end)
            by_id={x['episode_id']:x for x in al}
            for m in m_by[aid]:
                if m['preperiod']:
                    x=by_id[m['episode_id']]
                    pre.append(dict(x,asset_id=aid,variant=variant,min_prior_days=minimum,match_state='matched',reference_only=True,formal_alerts_enabled=False,scope='matched_preperiod; excluded from 2024 alert denominator'))
        assert len(out)==len(threshold)==48*len(list(dates(src,end)))
        assert all(actual_counts[k]==stats[k] for k in actual_counts)
        ref=[dict(r,reference_only=True,scope='2024_alert_availability') for r in indexed['reference_alerts'][(variant,minimum)]]
        ms=indexed['matches'][(variant,minimum)]
        assert len(ref)==stats['reference_alerts'] and len(ms)==stats['matches']
        assert sum(r['match_state']=='unmatched_evaluable' for r in ref)==stats['unmatched_alerts']
        assert sum(r['match_state']=='censored_or_unknown' for r in ref)==stats['censored_alerts']
        join={(r['asset_id'],r['episode_id']) for r in ref+pre}
        assert all((r['asset_id'],r['episode_id']) in join for r in ms)
        tables={'exposure.jsonl':out,'thresholds.jsonl':threshold,'reference_alerts.jsonl':ref,'matched_preperiod_alerts.jsonl':pre,'matches.jsonl':ms,'episode_eligibility.jsonl':indexed['episodes'][(variant,minimum)],'metrics.jsonl':indexed['metrics'][(variant,minimum)]}
        counts={name:write_rows(dest/name,rows) for name,rows in tables.items()}
        dump(dest/'summary.json',stats)
        manifest=dict(variant=variant,min_prior_days=minimum,score_unit=unit,primary_experiment=(variant=='core' and minimum==300),scope='provisional retrospective, frozen cohort only; no actual publication history',formal_alerts_enabled=False,source_start=str(src),evaluation_start=str(start),evaluation_end_exclusive=str(end),row_counts=counts,output_sha256={p.name:sha(p) for p in sorted(dest.iterdir()) if p.is_file()},input_sha256={'frozen_c08_daily':sha(a.daily),'sensitivity_summary':sha(a.results/'summary.json')},data_contract='asset_id + day within partition; add variant + min_prior_days across partitions; alerts join asset_id + episode_id plus config; threshold/score null means unknown; contributors not available in frozen C08 exposure export')
        dump(dest/'manifest.json',manifest)
        partitions.append(dict(variant=variant,min_prior_days=minimum,path=str(dest.relative_to(a.output)),score_unit=unit,primary_experiment=manifest['primary_experiment'],row_counts=counts))
        print(variant,minimum,counts,flush=True)
    dump(a.output/'catalog.json',dict(partitions=partitions,primary={'variant':'core','min_prior_days':300},all_config_aggregate='../results/coverage.csv',formal_alerts_enabled=False))
    with (a.output/'asset_lookup.csv').open('w') as f:
        w=csv.writer(f);w.writerow(['asset_id','name']);w.writerows((aid,assets[aid]) for aid in sorted(weights))
if __name__=='__main__':main()
