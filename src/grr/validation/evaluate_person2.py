"""Retrospective evaluation of Person 2's native score export, preserving frozen traffic and mapping.
The export filters to finite numeric real core cell scores; undelivered/null scores are unknown.
No formal alerts are enabled. This is not a point-in-time historical score publication.
"""
import argparse, csv, gzip, hashlib, json, math
from collections import defaultdict, Counter
from datetime import date, datetime, timezone
from pathlib import Path
from grr.validation.core import dates,DAY,labels,exposure,alerts,match,metrics
from grr.geo.mapping import mapping

def read(p):
 with p.open() as f:return [json.loads(l) for l in f if l.strip()]
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
 return h.hexdigest()
def dump(p,o):p.write_text(json.dumps(o,indent=2,sort_keys=True)+'\n')
def jsonl(p,rows):
 with p.open('w') as f:
  for r in rows:f.write(json.dumps(r,sort_keys=True)+'\n')
def main():
 import h3
 p=argparse.ArgumentParser()
 p.add_argument('--scores',type=Path,required=True);p.add_argument('--coverage',type=Path,required=True)
 p.add_argument('--evidence',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
 p.add_argument('--config',type=Path,default=Path('configs/validation/person3-v1.json'))
 p.add_argument('--cases',type=Path,default=Path('configs/validation/cases-v1.json'))
 a=p.parse_args();o=a.output;o.mkdir(parents=True,exist_ok=False);cfg=json.loads(a.config.read_text());cs=json.loads(a.cases.read_text())
 assert cfg['h3_resolution']==4 and cfg['radius_km']==150 and cfg['decay_km']==50
 start=date.fromisoformat(cfg['evaluation_start']);end=date.fromisoformat(cfg['evaluation_end_exclusive']);follow=date.fromisoformat(cfg['traffic_end_exclusive'])
 source_start=date(2022,6,28)
 assets={r['asset_id']:r for r in read(a.evidence/'cohort/assets.jsonl')}
 selected={r['asset_id'] for r in read(a.evidence/'cohort/cohort.jsonl') if r['selected']}
 caseids={x for c in cs for x in c['assets']}
 mapped=defaultdict(dict);maps=read(a.evidence/'cohort/asset_cells.jsonl')
 for x in maps:
  if x['cell_id'] in mapped[x['asset_id']]:raise ValueError('duplicate mapping')
  mapped[x['asset_id']][x['cell_id']]=x['weight']
 assert set(mapped)==selected
 for aid in sorted(caseids-selected):
  new=mapping(assets[aid],cfg['h3_resolution'],cfg['radius_km'],cfg['decay_km'])
  maps.extend(new);mapped[aid]={x['cell_id']:x['weight'] for x in new}
 jsonl(o/'case_and_cohort_mappings.jsonl',maps)
 allcells=set().union(*(set(v) for v in mapped.values()))
 byday=defaultdict(dict);seen=set();versions=set();counts=Counter();observed_cells=set();run_ids=set();mode=set();known_byday={}
 with gzip.open(a.scores,'rt') as f:
  for line in f:
   r=json.loads(line);d=date.fromisoformat(r['feature_day']);cid=r['region_id'];v=r['score']
   if r['region_kind']!='cell' or r['variant']!='core' or r['data_mode']!='real' or r['score_status']!='reference_available' or r['alerts_enabled'] is not False or r['methodology_status']!='draft_not_frozen':
    raise ValueError('unexpected score status')
   if not math.isfinite(v) or not 0<=v<=100 or not h3.is_valid_cell(cid) or h3.get_resolution(cid)!=cfg['h3_resolution']:raise ValueError('invalid score or cell')
   if d<source_start or d>=end:raise ValueError('outside release')
   k=(cid,d)
   if k in seen:raise ValueError('duplicate score key')
   seen.add(k);counts[r['feature_month']]+=1;versions.add(r['model_version']);run_ids.add(r['history_run_id']);mode.add(r['methodology_status']);observed_cells.add(cid)
   known=datetime.fromisoformat(r['known'].replace('Z','+00:00'))
   if known.tzinfo is None or known.astimezone(timezone.utc).date()!=d:raise ValueError('unexpected reference cutoff')
   if cid in allcells:byday[d][cid]=(v,known)
 coverage=json.loads(a.coverage.read_text())
 expected={r['feature_month']:r['numeric_scores'] for r in coverage if r['region_kind']=='cell' and r['variant']=='core'}
 if any(counts[m]!=n for m,n in expected.items()) or sum(expected.values())!=len(seen) or len(versions)!=1 or len(run_ids)!=1:raise ValueError('export reconciliation mismatch')
 if any(d in byday for d in [date(2024,7,3),date(2024,9,1)]):raise ValueError('partial day numeric score')
 traffic=defaultdict(dict)
 for r in read(a.evidence/'history/traffic.jsonl'):
  d=date.fromisoformat(r['day'])
  if d in traffic[r['asset_id']]:raise ValueError('duplicate traffic')
  traffic[r['asset_id']][d]=r['value']
 old_labels=read(a.evidence/'real-labels/labels_daily.jsonl');old_ep=read(a.evidence/'real-labels/disruptions.jsonl')
 labelday={(r['asset_id'],date.fromisoformat(r['day'])):r for r in old_labels}
 episodes=defaultdict(list)
 for x in old_ep:episodes[x['asset_id']].append(x)
 # Generate descriptive case traffic labels from same frozen rules, no score input.
 for aid in sorted(caseids-selected):
  ds,es=labels(traffic[aid],min(traffic[aid]),follow)
  labelday.update({(aid,date.fromisoformat(r['day'])):r for r in ds})
  episodes[aid]=[dict(r,asset_id=aid) for r in es]
 outrows=[];dailybyasset={};assetstats=[];eligible_episodes=[];episode_audit=[];alertrows=[];matched=[];states=[];candidates=[]
 for aid,weights in sorted(mapped.items()):
  hist={}; rows={}
  for d in dates(source_start,end):
   obs={c:byday[d][c] for c in weights if c in byday.get(d,{})}
   x=exposure(weights,{c:v[0] for c,v in obs.items()},cfg['minimum_cells'],cfg['minimum_weight_fraction'])
   eligible_hist=sorted(v for dd,v in hist.items() if d-365*DAY<=dd<d and v is not None)
   n=len(eligible_hist)
   x['threshold_valid_days']=n
   x['threshold']=eligible_hist[math.ceil(.98*n)-1] if n>=cfg['threshold_min_days'] else None
   hist[d]=x['score']
   known=max((v[1] for v in obs.values()),default=None)
   x['source_available_at']=known.isoformat() if known else None
   x['reference_only']=True
   x['formal_alerts_enabled']=False
   x['threshold_status']='eligible' if x['threshold'] is not None else 'insufficient_asset_history'
   x['support_status']='eligible' if x['eligible'] else ('no_numeric_cell_scores' if not obs else ('fewer_than_two_cells' if len(obs)<cfg['minimum_cells'] else 'mapped_weight_below_20_percent'))
   rows[d]=x
   outrows.append(dict(x,day=d.isoformat(),asset_id=aid,variant='core',primary=aid in selected,traffic_label_eligible=bool(labelday.get((aid,d),{}).get('eligible'))))
  dailybyasset[aid]=rows
  yr=[x for d,x in rows.items() if start<=d<end]
  joint=sum(x['score'] is not None and x['threshold'] is not None and bool(labelday.get((aid,d),{}).get('eligible')) for d,x in rows.items() if start<=d<end)
  assetstats.append(dict(asset_id=aid,name=assets[aid]['name'],primary=aid in selected,mapped_cells=len(weights),numeric_cells_ever=len(set(weights)&observed_cells),
   numeric_weight_fraction_ever=sum(w for c,w in weights.items() if c in observed_cells)/sum(weights.values()),
   days_with_any_numeric_cells_2024=sum(x['observed_cells']>0 for x in yr),exposure_eligible_days_2024=sum(x['score'] is not None for x in yr),
   threshold_eligible_days_2024=sum(x['threshold'] is not None for x in yr),joint_eligible_days_2024=joint,
   max_prior_valid_days_2024=max(x['threshold_valid_days'] for x in yr),max_daily_coverage_2024=max(x['coverage'] for x in yr)))
  if aid not in selected:continue
  _,al=alerts(rows,source_start,end)
  # Eligibility demands all 30 possible prior feature days for the retrospective next-day schedule.
  eps=[]
  for ep in episodes[aid]:
   onset=date.fromisoformat(ep['onset'])
   if not start<=onset<end:continue
   expected_days=list(dates(onset-31*DAY,onset-DAY))
   n=sum(rows.get(d,{}).get('score') is not None and rows.get(d,{}).get('threshold') is not None for d in expected_days)
   ok=n==30 and not ep.get('left_censored') and bool(labelday.get((aid,onset),{}).get('eligible'))
   episode_audit.append(dict(asset_id=aid,onset=ep['onset'],confirmation=ep['confirmation'],lead_window_eligible_days=n,required=30,evaluable=ok,
    reason=None if ok else 'insufficient_eligible_score_threshold_history'))
   if ok:eps.append(ep)
  valid_labels={d for (asset,d),v in labelday.items() if aid==asset and v['eligible']}
  c,m,s=match(eps,al,follow,valid_labels)
  # Alert false-positive denominator requires complete label follow-up and known start;
  # if any out-of-evaluation comparison remains, report as censored.
  ids={x['episode_id'] for x in al if start<=date.fromisoformat(x['alert_available_at'][:10])<end}
  for dest,rr in [(alertrows,[x for x in al if x['episode_id'] in ids]),(matched,m),(states,[x for x in s if x['episode_id'] in ids]),(candidates,c)]:
   dest.extend(dict(x,asset_id=aid) for x in rr)
  eligible_episodes.extend(eps)
 primary=[s for s in assetstats if s['primary']]
 primary_rows=[x for x in outrows if x['primary'] and start.isoformat()<=x['day']<end.isoformat()]
 joint=sum(s['joint_eligible_days_2024'] for s in primary)
 metric_rows=metrics(eligible_episodes,matched,states,joint)
 metric_rows.append(dict(metric='concurrent_detection',numerator=len({(x['asset_id'],x['onset']) for x in candidates if x['lead_days']==0}),denominator=len(eligible_episodes),estimate=None if not eligible_episodes else len({(x['asset_id'],x['onset']) for x in candidates if x['lead_days']==0})/len(eligible_episodes)))
 for r in metric_rows:r.update(variant='core',status='provisional_reference_only' if r['estimate'] is not None else 'not_estimable')
 for name,rr in [('exposure',outrows),('episode_eligibility',episode_audit),('reference_alerts',alertrows),('matches',matched),('match_states',states),('candidates',candidates),('evaluation',metric_rows)]:
  jsonl(o/(name+'.jsonl'),rr)
 with (o/'asset_coverage.csv').open('w') as f:
  w=csv.DictWriter(f,fieldnames=list(assetstats[0]),lineterminator='\n');w.writeheader();w.writerows(assetstats)
 summary=dict(source_rows=len(seen),source_cells=len(observed_cells),numeric_counts_by_month=dict(counts),source_status='draft_not_frozen',source_run_ids=sorted(run_ids),model_versions=sorted(versions),
   h3_version=h3.__version__,cohort_assets=len(selected),cohort_pairs=sum(len(mapped[k]) for k in selected),cohort_unique_cells=len(set().union(*(set(mapped[k]) for k in selected))),
   overlapping_cohort_cells=len(observed_cells&set().union(*(set(mapped[k]) for k in selected))),primary_asset_days=len(primary_rows),
   primary_days_any_numeric_cells=sum(x['observed_cells']>0 for x in primary_rows),primary_exposure_eligible_days=sum(x['eligible'] for x in primary_rows),
   primary_threshold_eligible_days=sum(x['threshold'] is not None for x in primary_rows),primary_joint_eligible_days=joint,
   assets_with_numeric_overlap=sum(s['numeric_cells_ever']>0 for s in primary),assets_with_exposure_2024=sum(s['exposure_eligible_days_2024']>0 for s in primary),
   assets_with_threshold_2024=sum(s['threshold_eligible_days_2024']>0 for s in primary),max_prior_valid_days_2024=max(s['max_prior_valid_days_2024'] for s in primary),
   support_status_2024=dict(Counter(x['support_status'] for x in primary_rows)),disruptions_2024=len(episode_audit),evaluable_disruptions=len(eligible_episodes),reference_alerts=len(alertrows),matches=len(matched),
   comparisons='not estimable: count-only and leave-one-out variants not supplied; GKG scores disabled',
   source_limitation='numeric-only retrospective cell export; missing/unexported cell-days unknown; no actual historical publication time; formal alerts disabled')
 dump(o/'summary.json',summary)
 # Case overlays preserve nulls; no fabricated score line for unavailable periods.
 import matplotlib
 matplotlib.use('Agg')
 import matplotlib.pyplot as plt
 import matplotlib.dates as mdates
 casesdir=o/'cases';casesdir.mkdir()
 for c in cs:
  astart=date.fromisoformat(c['start']);aend=date.fromisoformat(c['end_exclusive'])
  fig,axes=plt.subplots(len(c['assets']),2,figsize=(12,3.0*len(c['assets'])+1),squeeze=False)
  case_rows=[];case_stats=[]
  for aid,(ax,rx) in zip(c['assets'],axes):
   ds=list(dates(astart,aend));rlist=[dailybyasset[aid].get(d,{}) for d in ds];lab=[labelday.get((aid,d),{}) for d in ds]
   vs=[traffic[aid].get(d) for d in ds];qs=[r.get('q7') for r in lab]
   scores=[r.get('score') for r in rlist];th=[r.get('threshold') for r in rlist]
   ax.plot(ds,vs,label='Daily traffic',color='#263f72',lw=1.2);ax.plot(ds,qs,label='7-day mean',color='#c26a2b',lw=1.3)
   rx.set_ylim(0,100)
   if any(x is not None for x in scores):rx.plot(ds,scores,label='Supported core exposure',color='#007f7c',lw=1.4)
   if any(x is not None for x in th):rx.plot(ds,th,label='Asset P98',color='#a3313d',ls='--')
   if not any(x is not None for x in scores):rx.text(.5,.53,'No supported core exposure',ha='center',va='center',transform=rx.transAxes,color='#40566a')
   for ep in episodes[aid]:
    if c['start']<=ep['onset']<c['end_exclusive']:
     for aa in (ax,rx):aa.axvline(date.fromisoformat(ep['onset']),color='#a3313d',ls=':',lw=1)
   ax.set_title(assets[aid]['name']+' | traffic',loc='left',fontsize=10);rx.set_title('Core exposure (reference only)',loc='left',fontsize=10)
   ax.set_ylabel('calls/day' if aid.startswith('port:') else 'transits/day');rx.set_ylabel('score / 100')
   for aa in (ax,rx):
    aa.set_xlim(astart,aend-DAY);aa.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=4,maxticks=7));aa.xaxis.set_major_formatter(mdates.DateFormatter('%b %d'));aa.grid(alpha=.2)
    handles,ls=aa.get_legend_handles_labels()
    if handles:aa.legend(fontsize=8,loc='best')
   for d,v,l,r in zip(ds,vs,lab,rlist):
    case_rows.append(dict(asset_id=aid,day=d.isoformat(),traffic=v,q7=l.get('q7'),qualifying=l.get('qualifying'),exposure=r.get('score'),threshold=r.get('threshold'),numeric_cells=r.get('observed_cells',0),coverage=r.get('coverage',0),reason=r.get('support_status','outside_historical_source_window')))
   case_stats.append(dict(asset_id=aid,name=assets[aid]['name'],days=len(ds),exposure_days=sum(v is not None for v in scores),threshold_days=sum(v is not None for v in th),days_any_numeric_cells=sum(r.get('observed_cells',0)>0 for r in rlist),episodes=[ep for ep in episodes[aid] if c['start']<=ep['onset']<c['end_exclusive']]))
  fig.suptitle(c['name']+' | traffic and retrospective core exposure',weight='bold',fontsize=14)
  fig.text(.02,.015,'IMF PortWatch / UN Global Platform + Person 2 historical GDELT core export | UTC | draft, formal alerts disabled',fontsize=9)
  fig.tight_layout(rect=[0,.04,1,.94]);fig.savefig(casesdir/(c['id']+'.png'),dpi=150);plt.close(fig)
  with (casesdir/(c['id']+'.csv')).open('w') as f:
   w=csv.DictWriter(f,fieldnames=list(case_rows[0]),lineterminator='\n');w.writeheader();w.writerows(case_rows)
  dump(casesdir/(c['id']+'.json'),dict(case_id=c['id'],name=c['name'],window=[c['start'],c['end_exclusive']],summary=case_stats,formal_alerts_enabled=False))
 dump(o/'manifest.json',dict(input_hashes={str(p):sha(p) for p in [a.scores,a.coverage,a.config,a.cases,a.evidence/'cohort/asset_cells.jsonl',a.evidence/'cohort/cohort.jsonl',a.evidence/'history/traffic.jsonl',a.evidence/'real-labels/labels_daily.jsonl',a.evidence/'real-labels/disruptions.jsonl']},outputs={str(p.relative_to(o)):sha(p) for p in sorted(o.rglob('*')) if p.is_file()},scope='provisional real retrospective validation',formal_alerts_enabled=False))
 print(json.dumps(summary,indent=2))
if __name__=='__main__':main()
