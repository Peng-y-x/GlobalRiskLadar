"""Person 3 C08 retrospective comparisons on authorized cohort-filtered native exports."""
import argparse,bisect,csv,gzip,hashlib,json,math
from collections import defaultdict,deque,Counter
from datetime import date,datetime,timedelta,timezone
from pathlib import Path
from grr.validation.core import dates,DAY,exposure,alerts,match,metrics
from grr.validation.baseline import prior_rank

def read(p):
 with p.open() as f:return [json.loads(l) for l in f if l.strip()]
def gz(p):
 with gzip.open(p,'rt') as f:
  for line in f:yield json.loads(line)
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
 return h.hexdigest()
def dump(p,o):p.write_text(json.dumps(o,indent=2,sort_keys=True)+'\n')
def jsonl(p,rr):
 with p.open('w') as f:
  for r in rr:f.write(json.dumps(r,sort_keys=True)+'\n')

def rank_series(counts,minimum=300):
 """Exact empirical CDF over prior eligible calendar days, including ties."""
 days=sorted(counts);history=deque();ordered=[];out={}
 for d in days:
  v=counts[d]
  while history and history[0][0]<d-365*DAY:
   _,old=history.popleft();ordered.pop(bisect.bisect_left(ordered,old))
  if v is not None:
   if len(ordered)>=minimum:out[d]=100*bisect.bisect_right(ordered,v)/len(ordered)
   history.append((d,v));bisect.insort(ordered,v)
 return out
def stable_sigmoid(z):
 return 100/(1+math.exp(-z)) if z>=0 else 100*math.exp(z)/(1+math.exp(z))
def asset_rows(weights,byday,start,end,cfg,neighborhood=False):
 """Retrospective daily exposure; absent scores unknown. Threshold uses prior observations only."""
 rr={};history=deque();ordered=[]
 total=sum(weights.values())
 for d in dates(start,end):
  while history and history[0][0]<d-365*DAY:
   _,old=history.popleft();ordered.pop(bisect.bisect_left(ordered,old))
  src=byday.get(d,{})
  obs={c:src[c] for c in weights if c in src}
  x=exposure(weights,obs,cfg['minimum_cells'],cfg['minimum_weight_fraction'])
  if neighborhood and x['eligible']:x['score']=sum(obs.values())
  v=x['score'];n=len(ordered)
  threshold=ordered[math.ceil(.98*n)-1] if n>=cfg['threshold_min_days'] else None
  rr[d]=dict(score=v,threshold=threshold,threshold_valid_days=n,observed_cells=x['observed_cells'],coverage=x['coverage'],
             support_status='eligible' if v is not None else ('no_numeric_cells' if not obs else 'fewer_than_two_cells' if len(obs)<2 else 'mapped_weight_below_20_percent'),
             source_available_at=datetime.combine(d,datetime.max.time(),timezone.utc).isoformat() if obs else None)
  if v is not None:
   history.append((d,v));bisect.insort(ordered,v)
 return rr
def main():
 p=argparse.ArgumentParser();p.add_argument('--input',type=Path,required=True);p.add_argument('--core-scores',type=Path,required=True)
 p.add_argument('--evidence',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
 p.add_argument('--config',type=Path,default=Path('configs/validation/person3-v1.json'));p.add_argument('--recipes',type=Path,default=Path('configs/validation/c08-comparisons-v1.json'));a=p.parse_args()
 o=a.output;o.mkdir(parents=True,exist_ok=False);cfg=json.loads(a.config.read_text());recipes=json.loads(a.recipes.read_text())
 start=date.fromisoformat(cfg['evaluation_start']);end=date.fromisoformat(cfg['evaluation_end_exclusive']);source_start=date(2022,6,28);follow=date.fromisoformat(cfg['traffic_end_exclusive'])
 names={r['asset_id']:r['name'] for r in read(a.evidence/'cohort/assets.jsonl')};selected={r['asset_id'] for r in read(a.evidence/'cohort/cohort.jsonl') if r['selected']}
 weights=defaultdict(dict)
 for x in read(a.evidence/'cohort/asset_cells.jsonl'):
  if x['cell_id'] in weights[x['asset_id']]:raise ValueError('duplicate map key')
  weights[x['asset_id']][x['cell_id']]=x['weight']
 assert set(weights)==selected
 cells=set().union(*(set(x) for x in weights.values()))
 files={k:a.input/('person3_'+k+'.jsonl.gz') for k in ('features','core_baselines','persistence')}
 features={};components=defaultdict(dict);counts=defaultdict(dict)
 for r in gz(files['features']):
  d=date.fromisoformat(r['feature_day']);k=(r['region_id'],d)
  if k in features or k[0] not in cells or not source_start<=d<end:raise ValueError('unexpected feature key')
  known=datetime.fromisoformat(r['known'].replace('Z','+00:00'))
  if known.astimezone(timezone.utc).date()!=d:raise ValueError('unexpected cutoff')
  value=r['event_count']
  if not isinstance(value,int) or value<0 or type(r['data_complete']) is not bool:raise ValueError('invalid count or coverage')
  features[k]=r
  counts[k[0]][d]=value if r['data_complete'] else None
 seen=Counter()
 for key in ('core_baselines','persistence'):
  for r in gz(files[key]):
   d=date.fromisoformat(r['feature_day']);k=(r['region_id'],d);c=r['component']
   if k not in features or r['observation_id']!=features[k]['observation_id'] or r['known']!=features[k]['known']:raise ValueError('feature / baseline join mismatch')
   if c in components[k] or c not in ('VST' if key=='core_baselines' else 'P'):raise ValueError('duplicate or wrong component')
   z=r.get('z_value')
   if z is not None and (not math.isfinite(z) or r['current_support_eligible'] is not True or r['valid_days']<60 or not features[k]['data_complete']):raise ValueError('numeric component bypassed eligibility')
   components[k][c]=z;seen[key]+=1
 if set(features)!=set(components) or any(set(v)!=set('VSTP') for v in components.values()):raise ValueError('incomplete component join')
 if seen['core_baselines']!=3*len(features) or seen['persistence']!=len(features):raise ValueError('row counts differ')
 variants={name:defaultdict(dict) for name in recipes['variant_definitions']}
 variants.update(count_rank=defaultdict(dict),neighborhood_count=defaultdict(dict))
 for (c,d),zs in components.items():
  for name,required in recipes['variant_definitions'].items():
   if all(zs[x] is not None for x in required):
    variants[name][d][c]=stable_sigmoid(sum(zs[x] for x in required)/len(required))
 for c,count in counts.items():
  for d,v in count.items():
   if v is not None:variants['neighborhood_count'][d][c]=v
  ranks=rank_series(count)
  # Independent direct rank spot checks, chosen from sorted dates, incl endpoints.
  for d in sorted(ranks)[::max(1,len(ranks)//5)]:
   assert abs(ranks[d]-prior_rank(count,d))<1e-12
  for d,v in ranks.items():variants['count_rank'][d][c]=v
 actual={}
 for r in gz(a.core_scores):
  if r['region_id'] in cells:actual[(r['region_id'],date.fromisoformat(r['feature_day']))]=r['score']
 rebuilt={(c,d):v for d,by in variants['core'].items() for c,v in by.items()}
 if actual.keys()!=rebuilt.keys():raise ValueError('core numeric keys differ')
 delta=max(abs(actual[k]-rebuilt[k]) for k in actual) if actual else 0
 if delta>1e-9:raise ValueError('core score arithmetic parity failed')
 # Use original native core values, not recomputed roundoff, for exact historical replay.
 variants['core']=defaultdict(dict)
 for (c,d),v in actual.items():variants['core'][d][c]=v
 label_rows=read(a.evidence/'real-labels/labels_daily.jsonl')
 valid_labels=defaultdict(set)
 for row in label_rows:
  if row['eligible']:valid_labels[row['asset_id']].add(date.fromisoformat(row['day']))
 eps=defaultdict(list)
 for r in read(a.evidence/'real-labels/disruptions.jsonl'):eps[r['asset_id']].append(r)
 table=[];byvariant={};asset_summary=[];daily_output=o/'asset_daily.jsonl.gz'
 with gzip.open(daily_output,'wt') as fout:
  for name,byday in variants.items():
   save={}
   for aid,ws in sorted(weights.items()):
    rows=asset_rows(ws,byday,source_start,end,cfg,name=='neighborhood_count')
    save[aid]=rows
    yr={d:r for d,r in rows.items() if start<=d<end}
    joint=sum(r['score'] is not None and r['threshold'] is not None and d in valid_labels[aid] for d,r in yr.items())
    asset_summary.append(dict(variant=name,asset_id=aid,name=names[aid],numeric_cell_days=sum(len(set(ws)&byday.get(d,{}).keys())>0 for d in yr),exposure_days=sum(r['score'] is not None for r in yr.values()),threshold_days=sum(r['threshold'] is not None for r in yr.values()),score_threshold_days=sum(r['score'] is not None and r['threshold'] is not None for r in yr.values()),joint_days=joint,max_prior_days=max(r['threshold_valid_days'] for r in yr.values())))
    for d,r in rows.items():fout.write(json.dumps(dict(r,asset_id=aid,day=d.isoformat(),variant=name,formal_alerts_enabled=False))+'\n')
   byvariant[name]=save
 # Common-support intersection for paired analysis.
 def support(r):return r.get('score') is not None and r.get('threshold') is not None
 allsupport={name:{(aid,d) for aid,rr in by.items() for d,r in rr.items() if support(r)} for name,by in byvariant.items()}
 common=set.intersection(*allsupport.values())
 common_eval={(aid,d) for aid,d in common if start<=d<end and d in valid_labels[aid]}
 jsonl(o/'common_eligible_asset_days.jsonl',[dict(asset_id=a,day=d.isoformat()) for a,d in sorted(common_eval)])
 metric_rows=[];episode_rows=[];alert_rows=[];match_rows=[];preperiod_matches=[]
 # Real but retrospective: known-start crossings only; eligible disruptions require full 30-day prior observation window.
 for name,by in byvariant.items():
  for comparison in ['individual','paired_common']:
   support_set=allsupport[name] if comparison=='individual' else common
   joint={(aid,d) for aid,d in support_set if start<=d<end and d in valid_labels[aid]}
   d_all=[];m_all=[];s_all=[];concurrent=set();crossings=0
   for aid,rows in by.items():
    masked={d:(r if (aid,d) in support_set else dict(r,threshold=None)) for d,r in rows.items()}
    _,al=alerts(masked,source_start,end)
    eval_al=[x for x in al if start<=date.fromisoformat(x['alert_available_at'][:10])<end]
    eligible=[];all_target=[]
    for ep in eps[aid]:
     onset=date.fromisoformat(ep['onset'])
     if not start<=onset<end:continue
     all_target.append(ep)
     lead_days=list(dates(onset-31*DAY,onset-DAY))
     n=sum((aid,d) in support_set for d in lead_days)
     ok=n==30 and not ep.get('left_censored') and onset in valid_labels[aid]
     if ok:eligible.append(ep)
     episode_rows.append(dict(variant=name,comparison=comparison,asset_id=aid,onset=ep['onset'],eligible_lead_days=n,evaluable=ok))
    cand,mm,ss=match(eligible,al,follow,valid_labels[aid]);ids={x['episode_id'] for x in eval_al}
    known={x['episode_id']:x['known_start'] for x in al}
    for c in cand:
     if c['lead_days']==0 and known[c['episode_id']]:concurrent.add((aid,c['onset']))
    # Do not count an alert as false when its follow-up contains a disruption we could not evaluate.
    ineligible_onsets=[date.fromisoformat(x['onset']) for x in eps[aid] if x not in eligible]
    amap={x['episode_id']:x for x in eval_al}
    for s in ss:
     if s['episode_id'] not in ids:continue
     av=date.fromisoformat(amap[s['episode_id']]['alert_available_at'][:10])
     if s['state']=='unmatched_evaluable' and any(av<=onset<=av+30*DAY for onset in ineligible_onsets):s['state']='censored_or_unknown'
     s_all.append(s)
     alert_rows.append(dict(amap[s['episode_id']],variant=name,comparison=comparison,asset_id=aid,match_state=s['state'],formal_alerts_enabled=False))
    d_all.extend(eligible);m_all.extend(mm);crossings+=len(eval_al)
    match_rows.extend(dict(x,variant=name,comparison=comparison,asset_id=aid) for x in mm)
    matched_ids={x['episode_id'] for x in mm}
    preperiod_matches.extend(dict(x,variant=name,comparison=comparison,asset_id=aid,scope='pre-evaluation matched alert; excluded from 2024 alert-side denominator') for x in al if x['episode_id'] in matched_ids and x['episode_id'] not in ids)
   for r in metrics(d_all,m_all,s_all,len(joint)):
    metric_rows.append(dict(r,variant=name,comparison=comparison,eligible_asset_days=len(joint),status='provisional_reference_only' if r['estimate'] is not None else 'not_estimable',alert_denominator_scope='episodes available within 2024 only; recall may match prior-year episodes'))
   metric_rows.append(dict(metric='concurrent_detection',variant=name,comparison=comparison,numerator=len(concurrent),denominator=len(d_all),estimate=len(concurrent)/len(d_all) if d_all else None,status='provisional_reference_only' if d_all else 'not_estimable'))
   if comparison=='individual':
    aa=[x for x in asset_summary if x['variant']==name]
    table.append(dict(variant=name,numeric_cell_rows=sum(len(b) for b in variants[name].values()),numeric_cells=len(set().union(*(set(b) for b in variants[name].values()))),assets_with_exposure=sum(x['exposure_days']>0 for x in aa),exposure_days=sum(x['exposure_days'] for x in aa),
       assets_with_threshold=sum(x['threshold_days']>0 for x in aa),threshold_days=sum(x['threshold_days'] for x in aa),score_threshold_days=sum(x['score_threshold_days'] for x in aa),joint_days=len(joint),max_prior_days=max(x['max_prior_days'] for x in aa),evaluable_disruptions=len(d_all),reference_alerts=crossings,matches=len(m_all),evaluable_alerts=sum(s['state']!='censored_or_unknown' for s in s_all)))
 # Future injection check on earlier asset-day history and per-cell ranks; all source dates after cutoff changed.
 # This is a simulated prior-only invariance test, not proof of historical as-published vintages.
 cutoff=date(2024,7,1);aid='port:port1201';ws=weights[aid];passed=0
 for name,byday in variants.items():
  injected=dict(byday);injected[cutoff+DAY]={c:1000000 for c in ws}
  short=asset_rows(ws,injected,source_start,cutoff+2*DAY,cfg,name=='neighborhood_count')
  assert all(short[d]==byvariant[name][aid][d] for d in dates(source_start,cutoff+DAY));passed+=1
 for c,history in list(counts.items())[:30]:
  future=dict(history);future[cutoff+DAY]=1000000
  assert {d:v for d,v in rank_series(history).items() if d<=cutoff}=={d:v for d,v in rank_series(future).items() if d<=cutoff}
 audit=dict(feature_rows=len(features),core_component_rows=seen['core_baselines'],persistence_rows=seen['persistence'],feature_cells=len({k[0] for k in features}),mapped_cells=len(cells),duplicates=0,all_feature_component_keys_reconciled=True,core_numeric_keys=len(actual),core_score_max_abs_difference=delta,
   future_injection_variants_passed=passed,future_injection_count_cells_passed=min(30,len(counts)),future_injection_cutoff=str(cutoff),scope='retrospective prior-only reference check; historical as-published timestamps unavailable')
 dump(o/'audit.json',audit);dump(o/'summary.json',dict(variants=table,common_eligible_asset_days=len(common_eval),gkg='not available: unapproved theme dictionary',formal_alerts_enabled=False,review_status='provisional',uncertainty='No defensible paired performance bootstrap with zero common eligible asset-days; report denominators and individual coverage.'))
 for file,rows in [('coverage.csv',table),('asset_coverage.csv',asset_summary)]:
  with (o/file).open('w') as f:
   w=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator='\n');w.writeheader();w.writerows(rows)
 for file,rows in [('metrics.jsonl',metric_rows),('episodes.jsonl',episode_rows),('reference_alerts.jsonl',alert_rows),('matches.jsonl',match_rows),('matched_preperiod_alerts.jsonl',preperiod_matches)]:jsonl(o/file,rows)
 inputs=[*files.values(),a.core_scores,a.config,a.recipes,a.evidence/'cohort/asset_cells.jsonl',a.evidence/'cohort/cohort.jsonl',a.evidence/'real-labels/labels_daily.jsonl',a.evidence/'real-labels/disruptions.jsonl']
 dump(o/'manifest.json',dict(input_hashes={str(x):sha(x) for x in inputs},output_hashes={str(x.relative_to(o)):sha(x) for x in sorted(o.glob('*')) if x.is_file()},mode='provisional retrospective real',formal_alerts_enabled=False))
 print(json.dumps({'audit':audit,'variants':table,'common':len(common_eval)},indent=2))
if __name__=='__main__':main()
