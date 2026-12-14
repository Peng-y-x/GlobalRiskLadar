"""Read back all partitions; reconcile manifests, unique keys, threshold joins and alert states."""
import hashlib,json,sys
from pathlib import Path
from grr.validation.sensitivity_dashboard_loader import load_config
root=Path(sys.argv[1])
cat=json.loads((root/'catalog.json').read_text())
assert len(cat['partitions'])==35
total=0
for p in cat['partitions']:
    v,n=p['variant'],p['min_prior_days']
    data=load_config(root,v,n);man=data['manifest'];s=data['summary'];folder=root/p['path']
    for name,h in man['output_sha256'].items():
        assert hashlib.sha256((folder/name).read_bytes()).hexdigest()==h
    exposure=data['exposure']; thresholds=data['thresholds']
    assert len(exposure)==len(thresholds)==44064
    unique=set();joint=0;asset=set();threshold_days=0
    for e,t in zip(exposure,thresholds):
        key=(e['asset_id'],e['day']);assert key not in unique;unique.add(key)
        assert all(e[k]==t[k] for k in ('asset_id','day','variant','min_prior_days','threshold','threshold_valid_days','threshold_status','score_unit','formal_alerts_enabled'))
        assert (e['threshold'] is not None)==(e['threshold_valid_days']>=n)
        assert e['eligible']==(e['score'] is not None)
        assert e['joint_eligible']==(e['eligible'] and e['threshold'] is not None and e['traffic_label_eligible'])
        assert not e['formal_alerts_enabled'] and e['primary_experiment']==(v=='core' and n==300)
        if e['day'].startswith('2024'):
            threshold_days+=e['threshold'] is not None
            if e['joint_eligible']:joint+=1;asset.add(e['asset_id'])
    assert (joint,len(asset),threshold_days)==(s['joint_days'],s['assets_with_joint_eligibility'],s['threshold_days'])
    a=data['reference_alerts'];pre=data['matched_preperiod_alerts'];m=data['matches'];ep=data['episode_eligibility']
    assert len(a)==s['reference_alerts'] and len(m)==s['matches'] and len(ep)==41
    assert sum(r['evaluable'] for r in ep)==s['evaluable_disruptions']
    assert sum(r['match_state']=='unmatched_evaluable' for r in a)==s['unmatched_alerts']
    assert sum(r['match_state']=='censored_or_unknown' for r in a)==s['censored_alerts']
    k={(r['asset_id'],r['episode_id']):r for r in a+pre}
    assert len(k)==len(a)+len(pre)
    for r in m:
        assert k[(r['asset_id'],r['episode_id'])]['alert_available_at']==r['alert_available_at'] and 1<=r['lead_days']<=30
    total+=len(unique)
    print(f'PASS {v}/{n}: {len(unique)} daily keys, threshold join, alert join, hashes')
print(f'PASS {len(cat["partitions"])} partitions; {total} exposure rows + {total} threshold rows; no duplicate keys or join failures')
