"""Freeze a labelled B11 late-correction fixture and two immutable vintages."""
import argparse
from copy import deepcopy
from datetime import date,timedelta
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import digest
from grr.transform.baselines import load_resources
from grr.transform.intraday_store import atomic_record
from grr.transform.repair import calculate,plan_repair,diff_vintages
from grr.transform.repair_store import publish,read,sha


def fixture(project):
    first=date(2023,1,1);policy=digest(load_resources(project)[0]);rows=[]
    for i in range(600):
        day=first+timedelta(days=i)
        row=dict(region_kind='country',region_id='GB',day=day.isoformat(),known=(day+timedelta(days=1)).isoformat()+'T00:15:00Z',data_mode='fixture',
            values=dict(V=.85 if i%17==0 else .2+(i%5)/100,S=2+(i%7)/10,T=2+(i%11)/10,G=.1+(i%13)/100),
            source_feature_id=digest(['synthetic-b11',i]),baseline_policy_sha256=policy,projection='synthetic_B07_support_gated_fixture_only')
        row['observation_id']=digest(row);rows.append(row)
    original_cutoff=(first+timedelta(days=600)).isoformat()+'T00:15:00Z';cutoff=(first+timedelta(days=601)).isoformat()+'T00:15:00Z'
    revision=deepcopy(rows[300]);revision.update(known=cutoff,source_feature_id=digest(['late-correction',300]));revision['values'].update(V=.95,T=80)
    revision['observation_id']=digest({k:v for k,v in revision.items() if k!='observation_id'})
    change=dict(region_kind='country',region_id='GB',day=revision['day'],components=['V','T'],revision_id='synthetic-late-source-300',
        original_release_id='b11-as-published',old_observation_id=rows[300]['observation_id'],new_observation_id=revision['observation_id'])
    return rows,revision,change,original_cutoff,cutoff


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--project',type=Path,default=ROOT);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    a.output.mkdir(parents=True,exist_ok=False)
    rows,revision,change,old_cutoff,cutoff=fixture(a.project);policy=rows[0]['baseline_policy_sha256'];start=rows[0]['day'];end=rows[-1]['day']
    original=calculate(rows,start=start,end=end,cutoff=old_cutoff,policy_sha=policy)
    old=publish(a.output,'b11-as-published','as_published',original,rows)
    before={p.name:sha(p) for p in (a.output/'b11-as-published').iterdir()}
    # Read the parent from its committed artifact, rather than retaining a
    # privileged in-memory result that consumers cannot reconstruct.
    parent=read(a.output/'b11-as-published')
    plan=plan_repair([change],end=end,repair_cutoff=cutoff,baseline_policy_sha256=policy)
    full=calculate(rows+[revision],start=start,end=end,cutoff=cutoff,policy_sha=policy)
    repaired=calculate(rows+[revision],start=start,end=end,cutoff=cutoff,policy_sha=policy,base=parent['calculation'],plan=plan)
    if repaired['cells']!=full['cells']:raise AssertionError('Targeted/full mismatch')
    diff=diff_vintages(original,repaired)
    new=publish(a.output,'b11-restated','restated',repaired,rows+[revision],parent=old,plan=plan,differences=diff)
    if before!={p.name:sha(p) for p in (a.output/'b11-as-published').iterdir()}:raise AssertionError('Original bytes changed')
    changed_thresholds=[r for r in diff if r['stage']=='threshold_core' and r['before']['threshold'] is not None and r['after']['threshold'] is not None and r['before']['threshold']!=r['after']['threshold']]
    if not changed_thresholds:raise AssertionError('Late correction must alter a later valid threshold')
    untouched=sum(k[2]<change['day'] for k in original['cells'])
    if any(k[2]<change['day'] and v!=repaired['cells'][k] for k,v in original['cells'].items()):raise AssertionError('Unrelated earlier cell changed')
    counts={stage:sum(r['stage']==stage for r in diff) for stage in sorted({r['stage'] for r in diff})}
    report=dict(status='B11_REFERENCE_FIXTURE_VERIFIED',data_mode='fixture',alerts_enabled=False,math_policy_sha256=policy,
        methodology_status='draft; same policy in both vintages, scientific owner approval pending',
        original_manifest_sha256=old['manifest_sha256'],restated_manifest_sha256=new['manifest_sha256'],
        selected_input_rows=600,source_versions_after_correction=601,output_days=600,full_cells=len(full['cells']),
        targeted_recomputed_cells=sum(repaired['recomputed'].values()),full_recomputed_cells=sum(full['recomputed'].values()),
        exact_full_targeted_parity=True,original_files_unchanged=True,unchanged_earlier_cells=untouched,
        changed_cells=len(diff),changed_cells_by_stage=counts,changed_valid_later_core_thresholds=len(changed_thresholds),
        first_changed_valid_later_threshold=changed_thresholds[0],repair_plan_id=plan['plan_id'],
        source_revision=change,limits=['Synthetic daily sufficient-statistic fixture; no claim of real warm-up or real alert calibration',
            'Retrospective restated vintage uses source versions known at repair cutoff; preserve original vintage for historical evaluation',
            'Person 3 must accept exposure/episode repair and Person 4 must accept serving-pointer behavior before coordinated publication',
            'No shared serving pointer, production source or existing release was modified'])
    atomic_record(a.output/'verification.json',report)
    atomic_record(a.output/'downstream_request.json',dict(plan_id=plan['plan_id'],original_release=old['manifest'],restated_release=new['manifest'],
        updated_partitions=plan['partitions'],diff_file='b11-restated/diff.json',person_3='Review affected country/H3 dates; recompute exposure, asset thresholds and episode dependencies; report consumer read and acceptance',
        person_4='Read both immutable vintages, show vintage/cutoff/model, verify rollback; do not switch serving pointer until coordinated acceptance',
        acceptance=dict(person_3=None,person_4=None,scientific_owner=None),sent=False))
    print('GRR_B11_REPAIR_OK '+json.dumps({k:report[k] for k in ('full_cells','targeted_recomputed_cells','changed_cells','changed_valid_later_core_thresholds','original_manifest_sha256','restated_manifest_sha256')},sort_keys=True))


if __name__=='__main__':main()
