"""B11 calendar propagation, full/targeted parity and immutable vintage checks."""
from copy import deepcopy
from datetime import date,timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.as_of import digest
from grr.transform.repair import calculate,plan_repair,diff_vintages,project_daily
from grr.transform.repair_store import publish,read,sha
from grr.transform.baselines import load_resources

D=date(2023,1,1)


def observations(n=600):
    policy=digest(load_resources(ROOT)[0]);rows=[]
    for i in range(n):
        day=D+timedelta(days=i)
        # Deliberate rare V peaks exercise persistence, not only continuous tone.
        values=dict(V=0.85 if i%17==0 else 0.2+(i%5)/100,S=2+(i%7)/10,T=2+(i%11)/10,G=0.1+(i%13)/100)
        row=dict(region_kind='country',region_id='GB',day=day.isoformat(),known=(day+timedelta(days=1)).isoformat()+'T00:15:00Z',data_mode='fixture',
            values=values,source_feature_id=digest(['synthetic-b11',i]),baseline_policy_sha256=policy,projection='synthetic_B07_support_gated_fixture_only')
        row['observation_id']=digest(row);rows.append(row)
    return rows


class RepairTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows=observations();cls.end=(D+timedelta(days=599)).isoformat();cls.policy=cls.rows[0]['baseline_policy_sha256']
        cls.old_cutoff=(D+timedelta(days=600)).isoformat()+'T00:15:00Z';cls.cutoff=(D+timedelta(days=601)).isoformat()+'T00:15:00Z'
        cls.original=calculate(cls.rows,start=D.isoformat(),end=cls.end,cutoff=cls.old_cutoff,policy_sha=cls.policy)
        revision=deepcopy(cls.rows[300]);revision.update(known=cls.cutoff,source_feature_id=digest(['late-correction',300]))
        revision['values'].update(V=0.95,T=80)
        revision['observation_id']=digest({k:v for k,v in revision.items() if k!='observation_id'});cls.revision=revision
        cls.change=dict(region_kind='country',region_id='GB',day=revision['day'],components=['V','T'],revision_id='synthetic-late-source-300',
            original_release_id='b11-as-published',old_observation_id=cls.rows[300]['observation_id'],new_observation_id=revision['observation_id'])
        cls.plan=plan_repair([cls.change],end=cls.end,repair_cutoff=cls.cutoff,baseline_policy_sha256=cls.policy)
        cls.full=calculate(cls.rows+[revision],start=D.isoformat(),end=cls.end,cutoff=cls.cutoff,policy_sha=cls.policy)
        cls.targeted=calculate(cls.rows+[revision],start=D.isoformat(),end=cls.end,cutoff=cls.cutoff,policy_sha=cls.policy,base=cls.original,plan=cls.plan)

    def test_targeted_equals_full_at_every_owned_cell(self):self.assertEqual(self.targeted['cells'],self.full['cells'])

    def test_skips_unaffected_calculations(self):
        self.assertLess(sum(self.targeted['recomputed'].values()),sum(self.full['recomputed'].values()))
        self.assertEqual(self.targeted['recomputed']['z_V'],91)

    def test_exact_dependency_horizon(self):
        end=(D+timedelta(days=900)).isoformat();cutoff=(D+timedelta(days=901)).isoformat()+'T00:00:00Z'
        p=plan_repair([self.change],end=end,repair_cutoff=cutoff,baseline_policy_sha256=self.policy)['partitions'][0]['stages']
        changed=D+timedelta(days=300)
        self.assertEqual(p['z_V'][-1],(changed+timedelta(days=90)).isoformat())
        self.assertEqual(p['persistence_raw'][-1],(changed+timedelta(days=96)).isoformat())
        self.assertEqual(p['z_P'][-1],(changed+timedelta(days=186)).isoformat())
        self.assertEqual(p['threshold_core'][-1],(changed+timedelta(days=551)).isoformat())
        self.assertNotIn(changed.isoformat(),p['threshold_core'])

    def test_non_volume_change_does_not_repair_persistence(self):
        change=dict(self.change,components=['T']);p=plan_repair([change],end=self.end,repair_cutoff=self.cutoff,baseline_policy_sha256=self.policy)
        self.assertEqual(p['partitions'][0]['stages']['z_P'],[])

    def test_late_correction_changes_a_later_threshold(self):
        diff=diff_vintages(self.original,self.targeted)
        changed=[r for r in diff if r['stage']=='threshold_core' and r['before']['threshold'] is not None and r['after']['threshold'] is not None and r['before']['threshold']!=r['after']['threshold']]
        self.assertTrue(changed)
        self.assertTrue(all(r['day']>self.change['day'] for r in changed))

    def test_unaffected_dates_and_regions_stay_identical(self):
        for key,value in self.original['cells'].items():
            if key[2]<self.change['day']:self.assertEqual(value,self.targeted['cells'][key])

    def test_future_revision_is_invisible_before_knowledge_cutoff(self):
        result=calculate(self.rows+[self.revision],start=D.isoformat(),end=self.end,cutoff=self.old_cutoff,policy_sha=self.policy)
        self.assertEqual(result['cells'],self.original['cells'])

    def test_first_supported_dates_match_b07_warmup(self):
        for stage,field,offset in [('z_V','z_value',60),('persistence_raw','value',66),('z_P','z_value',126)]:
            first=min(k[2] for k,v in self.original['cells'].items() if k[3]==stage and v[field] is not None)
            self.assertEqual(first,(D+timedelta(days=offset)).isoformat())

    def test_immutable_two_vintages_remain_retrievable(self):
        with tempfile.TemporaryDirectory() as d:
            old=publish(d,'b11-as-published','as_published',self.original,self.rows)
            before={p.name:sha(p) for p in (Path(d)/'b11-as-published').iterdir()}
            new=publish(d,'restated','restated',self.targeted,self.rows+[self.revision],parent=old,plan=self.plan,differences=diff_vintages(self.original,self.targeted))
            self.assertEqual(read(Path(d)/'b11-as-published')['calculation']['cells'],self.original['cells'])
            self.assertEqual(new['manifest']['parent_manifest_sha256'],old['manifest_sha256'])
            self.assertEqual(before,{p.name:sha(p) for p in (Path(d)/'b11-as-published').iterdir()})
            with self.assertRaises(FileExistsError):publish(d,'b11-as-published','as_published',self.original,self.rows)

    def test_parent_release_identity_is_checked(self):
        with tempfile.TemporaryDirectory() as d:
            old=publish(d,'wrong-parent','as_published',self.original,self.rows)
            with self.assertRaisesRegex(ValueError,'identity differs'):
                publish(d,'bad-restatement','restated',self.targeted,self.rows+[self.revision],parent=old,plan=self.plan)

    def test_plan_policy_cutoff_mismatch_refused(self):
        bad=deepcopy(self.plan);bad['end']='2025-01-01'
        with self.assertRaises(ValueError):calculate(self.rows,start=D.isoformat(),end=self.end,cutoff=self.cutoff,policy_sha=self.policy,base=self.original,plan=bad)

    def test_undeclared_revision_cannot_silently_reuse_stale_cells(self):
        extra=deepcopy(self.rows[200]);extra['known']=self.cutoff;extra['values']['S']=8
        extra['observation_id']=digest({k:v for k,v in extra.items() if k!='observation_id'})
        with self.assertRaisesRegex(ValueError,'Unplanned'):
            calculate(self.rows+[self.revision,extra],start=D.isoformat(),end=self.end,cutoff=self.cutoff,policy_sha=self.policy,base=self.original,plan=self.plan)

    def test_incorrect_revision_identity_refused(self):
        change=dict(self.change,new_observation_id='wrong')
        plan=plan_repair([change],end=self.end,repair_cutoff=self.cutoff,baseline_policy_sha256=self.policy)
        with self.assertRaisesRegex(ValueError,'selected source'):
            calculate(self.rows+[self.revision],start=D.isoformat(),end=self.end,cutoff=self.cutoff,policy_sha=self.policy,base=self.original,plan=plan)

    def test_revision_before_output_start_must_be_declared(self):
        start=(D+timedelta(days=100)).isoformat()
        base=calculate(self.rows,start=start,end=self.end,cutoff=self.old_cutoff,policy_sha=self.policy)
        extra=deepcopy(self.rows[99]);extra['known']=self.cutoff;extra['values']['S']=8
        extra['observation_id']=digest({k:v for k,v in extra.items() if k!='observation_id'})
        with self.assertRaisesRegex(ValueError,'Unplanned'):
            calculate(self.rows+[self.revision,extra],start=start,end=self.end,cutoff=self.cutoff,policy_sha=self.policy,base=base,plan=self.plan)

    def test_changed_components_must_be_declared(self):
        change=dict(self.change,components=['V'])
        plan=plan_repair([change],end=self.end,repair_cutoff=self.cutoff,baseline_policy_sha256=self.policy)
        with self.assertRaisesRegex(ValueError,'Undeclared'):
            calculate(self.rows+[self.revision],start=D.isoformat(),end=self.end,cutoff=self.cutoff,policy_sha=self.policy,base=self.original,plan=plan)

    def test_nonfinite_projection_and_changed_policy_refused(self):
        bad=deepcopy(self.rows[0]);bad['values']['T']=float('inf')
        with self.assertRaises(ValueError):calculate([bad],start=D.isoformat(),end=self.end,cutoff=self.cutoff,policy_sha=self.policy)
        other=deepcopy(self.full);other['policy_sha256']='different'
        with self.assertRaises(ValueError):diff_vintages(self.original,other)

    def test_b07_reference_projection_math_parity(self):
        import test_baselines as fixtures
        from grr.transform.baselines import build_reference
        fixtures.BaselineTests.setUpClass();obs=fixtures.BaselineTests.history(count=200)
        resource=load_resources(ROOT);projections=project_daily(obs,resource)
        first=min(r['day'] for r in projections);last=max(r['day'] for r in projections)
        cutoff=max(r['known'] for r in projections)
        own=calculate(projections,start=first,end=last,cutoff=cutoff,policy_sha=digest(resource[0]))
        begin=(date.fromisoformat(last)-timedelta(days=4)).isoformat()+'T00:00:00Z'
        finish=(date.fromisoformat(last)+timedelta(days=1)).isoformat()+'T00:00:00Z'
        ref=build_reference(obs,start=begin,end=finish,cutoff=cutoff,data_mode='fixture',resources=resource)
        for row in ref['baselines']:
            value=own['cells'][(row['region_kind'],row['region_id'],row['feature_day'],'z_'+row['component'])]
            self.assertEqual(value['valid_days'],row['valid_days'])
            for field in ('mean','sample_sd','z_value'):
                if row[field] is None:self.assertIsNone(value[field])
                else:self.assertAlmostEqual(value[field],row[field],places=9)


if __name__=='__main__':unittest.main()
