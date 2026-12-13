"""B08 golden checks: drivers, stable sigmoid, prior quantiles and version grains."""
from copy import deepcopy
from datetime import date,timedelta
import json
import gzip
import math
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.as_of import digest
from grr.transform.risk import build_reference,load_resources,stable_score,combine,calibrate,crossing
from build_risk_scores import validate,verify
import test_baselines

D=date(2026,11,28)


class RiskTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_baselines.BaselineTests.setUpClass();factory=test_baselines.BaselineTests()
        cls.template=factory.component(factory.history()+[factory.observation()]);cls.resources=load_resources(ROOT)

    @classmethod
    def rows(cls,day=D,values=(0,0,0,0,1),region='GB',kind='country',known=None,mode='fixture'):
        known=known or (day+timedelta(days=1)).isoformat()+'T00:15:00Z'
        feature_id=digest(['B08_fixture_feature',kind,region,day.isoformat(),known,list(values)])
        source_id=digest(['B08_fixture_source',feature_id]);result=[]
        support=dict(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20,gkg_article_count=20)
        for component,value in zip(('V','S','T','P','G'),values):
            row=deepcopy(cls.template)
            mean,sd=(0.2,0.01) if component in ('V','G') else (3,0.5) if component=='P' else (0,1)
            history_days=[(day-timedelta(days=i)).isoformat() for i in range(90,0,-1)]
            row.update(region_kind=kind,region_id=region,region_key=kind+':'+region,feature_day=day.isoformat(),component=component,
                data_mode=mode,as_of_cutoff=known,source_feature_id=feature_id,source_observation_id=source_id,
                history_start=(day-timedelta(days=90)).isoformat(),history_end_exclusive=day.isoformat(),
                observed_history_days=90,missing_calendar_days=0,ineligible_history_days=0,valid_days=90,
                valid_history_days=history_days,valid_history_observation_ids=[digest(['B08_fixture_history',kind,region,d,component]) for d in history_days],
                current_raw=mean+sd*value if value is not None else None,current_support_eligible=value is not None,
                mean=mean,sample_sd=sd,z_value=value,quality_reasons=['methodology_not_frozen'] if value is not None else ['methodology_not_frozen','insufficient_history'])
            if component=='P':
                count=round(row['current_raw']) if value is not None else None
                row['persistence_volume_observation_ids']=[digest(['B08_fixture_P',day.isoformat(),i]) for i in range(7)]
                row['persistence_volume_z_values']=[3.0]*count+[0.0]*(7-count) if count is not None else [None]*7
            row['baseline_id']=digest({k:v for k,v in row.items() if k!='baseline_id'})
            result.append(dict(baseline=row,support=deepcopy(support)))
        return result

    @classmethod
    def history(cls,count=300,**changes):
        return [row for i in range(count,0,-1) for row in cls.rows(D-timedelta(days=i),**changes)]

    def snapshot(self,rows,**changes):
        args=dict(start=D.isoformat()+'T00:00:00Z',end=(D+timedelta(days=1)).isoformat()+'T00:00:00Z',
            cutoff='2026-12-10T00:00:00Z',data_mode='fixture',resources=self.resources)
        args.update(changes);result=build_reference(rows,**args);validate(result);return result

    def score(self,rows,variant='core',**changes):return next(r for r in self.snapshot(rows,**changes)['scores'] if r['variant']==variant)

    def test_four_zero_components_give_score_50_and_zero_drivers(self):
        row=self.score(self.rows())
        self.assertEqual((row['u'],row['score'],row['component_mask']),(0,50,'1111'))
        self.assertEqual([d['contribution_to_u'] for d in row['drivers']],[0]*4)

    def test_stable_sigmoid_extremes_monotonicity_and_no_overflow(self):
        self.assertEqual((stable_score(-1000),stable_score(0),stable_score(1000)),(0,50,100))
        values=[stable_score(x) for x in (-10,-1,0,1,10)];self.assertEqual(values,sorted(values))
        self.assertEqual(combine([1e308]*4)['score'],100)
        self.assertEqual(combine([1e308,-1e308,1e308,-1e308])['score'],50)

    def test_missing_component_suppresses_score_without_reweighting(self):
        row=self.score(self.rows(values=(4,4,4,None,1)))
        self.assertEqual(row['component_mask'],'1110');self.assertIsNone(row['score']);self.assertIsNone(row['u'])
        self.assertEqual([d['contribution_to_u'] for d in row['drivers']],[1,1,1,None])

    def test_GKG_requires_G_and_does_not_change_core_requirements(self):
        rows=self.rows(values=(0,0,0,0,None));result=self.snapshot(rows)
        self.assertEqual(next(r['score'] for r in result['scores'] if r['variant']=='core'),50)
        self.assertIsNone(next(r['score'] for r in result['scores'] if r['variant']=='gkg'))
        self.assertAlmostEqual(self.score(self.rows(values=(0,0,0,0,4)),'gkg')['u'],0.8)

    def test_drivers_sum_to_u_and_use_fixed_required_count(self):
        row=self.score(self.rows(values=(1,2,3,4,5)))
        self.assertEqual(row['u'],2.5);self.assertEqual(math.fsum(d['contribution_to_u'] for d in row['drivers']),2.5)
        self.assertEqual(row['score'],stable_score(2.5))

    def test_quantile_exact_order_statistic_and_unsorted_input(self):
        values=[i*100/299 for i in range(300)]
        row=calibrate(values[::-1]);self.assertEqual(row['order_statistic_rank'],294)
        self.assertEqual(row['threshold'],values[293])

    def test_299_vs_300_days_and_empty_threshold_history(self):
        self.assertIsNone(calibrate([50]*299)['threshold']);self.assertEqual(calibrate([50]*300)['threshold'],50)
        self.assertEqual(calibrate([])['order_statistic_rank'],None)

    def test_threshold_equality_is_not_crossing(self):
        self.assertFalse(crossing(50,50));self.assertTrue(crossing(50.000001,50));self.assertIsNone(crossing(50,None))

    def test_score_present_threshold_absent(self):
        row=self.score(self.rows());self.assertEqual(row['score'],50);self.assertIsNone(row['threshold']);self.assertIsNone(row['reference_crossing'])
        self.assertIn('insufficient_threshold_history',row['quality_reasons'])

    def test_365_calendar_boundaries_exclude_current_and_d_minus_366(self):
        rows=self.history(365)+self.rows(D-timedelta(days=366),values=(4,4,4,4,4))+self.rows(values=(4,4,4,4,4))
        row=self.score(rows)
        self.assertEqual(row['threshold_valid_days'],365)
        self.assertEqual((row['threshold_history_days'][0],row['threshold_history_days'][-1]),((D-timedelta(days=365)).isoformat(),(D-timedelta(days=1)).isoformat()))
        self.assertNotIn(D.isoformat(),row['threshold_history_days']);self.assertEqual(row['threshold'],50)

    def test_identical_day_cannot_supply_the_300th_prior_score(self):
        row=self.score(self.history(299)+self.rows(values=(4,4,4,4,1)))
        self.assertEqual(row['threshold_valid_days'],299);self.assertIsNone(row['threshold'])

    def test_missing_calendar_day_does_not_add_a_zero_score(self):
        history=self.history();history=[r for r in history if r['baseline']['feature_day']!=(D-timedelta(days=3)).isoformat()]
        row=self.score(history+self.rows())
        self.assertEqual((row['threshold_valid_days'],row['threshold_missing_calendar_days']),(299,66));self.assertIsNone(row['threshold'])

    def test_variants_have_separate_threshold_histories(self):
        rows=self.history(values=(0,0,0,0,2))+self.rows(values=(4,4,4,4,2));result=self.snapshot(rows)
        core=next(r for r in result['scores'] if r['variant']=='core');gkg=next(r for r in result['scores'] if r['variant']=='gkg')
        self.assertEqual(core['threshold'],50);self.assertEqual(gkg['threshold'],stable_score(0.4))
        self.assertEqual((core['threshold_valid_days'],gkg['threshold_valid_days']),(300,300))
        self.assertTrue(core['reference_crossing']);self.assertTrue(gkg['reference_crossing']);self.assertFalse(gkg['alerts_enabled'])

    def test_region_partition_does_not_borrow_history(self):
        result=self.snapshot(self.history()+self.rows(region='FR'))
        self.assertTrue(all(r['threshold_valid_days']==0 for r in result['scores']))

    def test_latest_null_historical_version_does_not_fall_back(self):
        revised=self.rows(D-timedelta(days=1),values=(0,0,0,None,1),known='2026-11-28T23:00:00Z')
        row=self.score(self.history()+revised+self.rows())
        self.assertEqual((row['threshold_valid_days'],row['threshold_ineligible_days']),(299,1));self.assertIsNone(row['threshold'])

    def test_later_unknown_revision_cannot_change_earlier_threshold(self):
        rows=self.history()+self.rows();base=self.score(rows)
        revised=self.rows(D-timedelta(days=1),values=(0,0,0,None,1),known='2026-12-02T00:00:00Z')
        self.assertEqual(base['score_id'],self.score(rows+revised)['score_id'])

    def test_future_day_and_future_knowledge_and_replay_preserve_snapshot(self):
        rows=self.rows();base=self.snapshot(rows)
        future=self.rows(D+timedelta(days=1));unknown=dict(baseline=dict(as_of_cutoff='2027-01-01T00:00:00Z'))
        result=self.snapshot(rows[::-1]+future+[unknown,deepcopy(rows[0])])
        self.assertEqual(base['snapshot_id'],result['snapshot_id']);self.assertEqual(result['counts']['replay_rows'],1)

    def test_components_from_different_feature_versions_are_not_combined(self):
        a=self.rows(values=(0,0,0,None,1));b=self.rows(values=(None,None,None,0,1))
        row=self.score(a[:3]+b[3:4]);self.assertIsNone(row['score'])

    def test_source_hash_and_conflicting_component_are_rejected(self):
        rows=self.rows();bad=deepcopy(rows[0]);bad['baseline']['z_value']=9
        with self.assertRaisesRegex(ValueError,'identity'):self.snapshot([bad])
        bad['baseline']['baseline_id']=digest({k:v for k,v in bad['baseline'].items() if k!='baseline_id'})
        with self.assertRaisesRegex(ValueError,'Conflicting component'):self.snapshot(rows+[bad])

    def test_real_GKG_stays_disabled_even_if_a_component_is_supplied(self):
        result=self.snapshot(self.rows(mode='real'),data_mode='real')
        row=next(r for r in result['scores'] if r['variant']=='gkg')
        self.assertIsNone(row['score']);self.assertIn('gkg_disabled_pending_theme_freeze',row['quality_reasons'])

    def test_invalid_numbers_and_empty_input(self):
        for value in (float('inf'),float('nan')):
            with self.assertRaises(ValueError):stable_score(value)
            with self.assertRaises(ValueError):combine([0,value])
        self.assertEqual(self.snapshot([])['scores'],[])

    def test_saved_golden_examples_counts_and_abstentions(self):
        folder=ROOT/'tests/fixtures/b08'
        with gzip.open(folder/'history.jsonl.gz','rt',encoding='utf-8') as source:
            rows=[json.loads(line) for line in source]
        expected=json.loads((folder/'expected.json').read_text())
        result=self.snapshot(rows)
        for key in ('score_rows','numeric_scores','numeric_thresholds','reference_crossings'):
            self.assertEqual(result['counts'][key],expected[key])
        core={r['region_id']:r for r in result['scores'] if r['variant']=='core'}
        self.assertEqual((core['US']['score'],core['US']['threshold'],core['US']['reference_crossing']),(50,50,False))
        self.assertEqual(core['FR']['score'],50);self.assertIsNone(core['FR']['threshold'])
        self.assertIsNone(core['DE']['score']);self.assertTrue(core['GB']['reference_crossing'])
        self.assertTrue(all(not r['alerts_enabled'] for r in result['scores']))

    def test_cli_readback_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp);source=folder/'source.jsonl.gz';out=folder/'out'
            with gzip.open(source,'wt',encoding='utf-8') as stream:
                stream.write(''.join(json.dumps(row)+'\n' for row in self.rows()))
            args=[sys.executable,str(ROOT/'scripts/build_risk_scores.py'),'--fixture-jsonl',str(source),'--output',str(out),
                '--start','2026-11-28T00:00:00Z','--end','2026-11-29T00:00:00Z','--cutoff','2026-11-29T00:15:00Z']
            run=subprocess.run(args,capture_output=True,text=True);self.assertEqual(run.returncode,0,run.stderr)
            check=subprocess.run([sys.executable,str(ROOT/'scripts/build_risk_scores.py'),'--verify',str(out)],capture_output=True,text=True)
            self.assertEqual(check.returncode,0,check.stderr)
            (out/'scores.jsonl').write_text('{}\n')
            with self.assertRaisesRegex(ValueError,'digest'):verify(out)


if __name__=='__main__':unittest.main()
