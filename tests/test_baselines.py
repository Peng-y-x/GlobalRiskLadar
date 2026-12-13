"""B07 scientific acceptance: calendar history, support, knowledge and persistence."""
from copy import deepcopy
from datetime import date,timedelta
import json
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.as_of import digest
from grr.transform.baselines import build_reference,load_resources,standardize,persistence,supported
from build_baselines import validate,verify
import test_daily_features

D=date(2026,11,28)


class BaselineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_daily_features.DailyTests.setUpClass();factory=test_daily_features.DailyTests()
        cls.template=factory.snapshot(*factory.handbook())['features'][0]
        cls.resources=load_resources(ROOT)

    @classmethod
    def observation(cls,day=D,volume=0.2,severity=2,tone=2,**changes):
        f=deepcopy(cls.template)
        f.update(feature_day=day.isoformat(),window_start=day.isoformat()+'T00:00:00Z',window_end=(day+timedelta(days=1)).isoformat()+'T00:00:00Z',
            as_of_cutoff=(day+timedelta(days=1)).isoformat()+'T00:15:00Z',latest_input_available_at=day.isoformat()+'T23:59:00Z',
            event_count=100,conflict_event_count=round(volume*100),invalid_quad_class_count=0,invalid_goldstein_event_count=0,
            events_without_documents=0,event_document_count=100,document_count=20,matched_mention_count=100,
            severity_event_count=100,severity_numerator=severity*100,severity_denominator=100,
            tone_sum=-tone*20,tone_document_count=20,tone_missing_document_count=0,
            volume_raw=volume,severity_raw=severity,tone_raw=tone)
        f.update(changes);f['feature_id']=digest({k:v for k,v in f.items() if k!='feature_id'})
        return dict(feature=f,severity_document_count=min(20,f['document_count'],f['severity_denominator']),gkg=None)

    @classmethod
    def history(cls,count=90,**changes):
        return [cls.observation(D-timedelta(days=i),**changes) for i in range(count,0,-1)]

    def snapshot(self,rows,**changes):
        args=dict(start=D.isoformat()+'T00:00:00Z',end=(D+timedelta(days=1)).isoformat()+'T00:00:00Z',
            cutoff='2026-12-10T00:00:00Z',data_mode='fixture',resources=self.resources)
        args.update(changes);result=build_reference(rows,**args);validate(result);return result

    def component(self,rows,component='V',**changes):return next(r for r in self.snapshot(rows,**changes)['baselines'] if r['component']==component)

    def test_sample_standard_deviation_ddof_one(self):
        row=standardize(4,[1,2,3],minimum=2)
        self.assertEqual((row['mean'],row['sample_sd'],row['valid_days'],row['z_value']),(2,1,3,2))

    def test_empty_and_single_history_keep_explicit_nulls(self):
        for values in ([],[1]):
            row=standardize(1,values)
            self.assertIsNone(row['sample_sd']);self.assertIsNone(row['z_value']);self.assertIn('insufficient_history',row['quality_reasons'])

    def test_zero_variance_exact_equality_and_fixed_tolerance(self):
        for value in (1,1+5e-13):self.assertEqual(standardize(value,[1]*60)['z_value'],0)
        result=standardize(1+2e-12,[1]*60)
        self.assertIsNone(result['z_value']);self.assertIn('zero_variance_new_value',result['quality_reasons'])

    def test_59_vs_60_valid_prior_days(self):
        for count in (59,60):
            row=self.component(self.history(count)+[self.observation()])
            self.assertEqual(row['valid_days'],count)
            self.assertEqual(row['z_value'],None if count==59 else 0)

    def test_exact_calendar_boundaries_and_current_day_exclusion(self):
        history=self.history();history[0]=self.observation(D-timedelta(days=90),volume=0.1);history[-1]=self.observation(D-timedelta(days=1),volume=0.3)
        row=self.component([self.observation(D-timedelta(days=91),volume=0.9)]+history+[self.observation(volume=0.8)])
        self.assertEqual(row['valid_days'],90);self.assertAlmostEqual(row['mean'],0.2)
        self.assertEqual((row['valid_history_days'][0],row['valid_history_days'][-1]),((D-timedelta(days=90)).isoformat(),(D-timedelta(days=1)).isoformat()))

    def test_missing_day_is_absent_not_an_added_zero(self):
        history=self.history();history.pop(10);row=self.component(history+[self.observation()])
        self.assertEqual((row['valid_days'],row['missing_calendar_days'],row['ineligible_history_days']),(89,1,0))
        self.assertEqual(row['mean'],0.2)

    def test_country_support_exact_boundaries(self):
        for events,docs,eligible in [(19,10,False),(20,9,False),(20,10,True)]:
            obs=self.observation(event_count=events,document_count=docs)
            raw,reasons=supported(obs,'V',self.resources[0]);self.assertEqual(raw is not None,eligible)

    def test_cell_support_exact_boundaries(self):
        for events,docs,eligible in [(4,3,False),(5,2,False),(5,3,True)]:
            obs=self.observation(region_kind='cell',region_id='fixture:cell',region_key='cell:fixture:cell',event_count=events,document_count=docs)
            self.assertEqual(supported(obs,'V',self.resources[0])[0] is not None,eligible)

    def test_severity_requires_distinct_valid_severity_document_support(self):
        obs=self.observation();obs['severity_document_count']=9
        self.assertIsNone(supported(obs,'S',self.resources[0])[0])
        obs['severity_document_count']=10
        self.assertEqual(supported(obs,'S',self.resources[0])[0],2)
        obs['feature']['severity_event_count']=19
        self.assertIsNone(supported(obs,'S',self.resources[0])[0])

    def test_tone_support_counts_valid_tone_documents(self):
        obs=self.observation(tone_document_count=9,tone_missing_document_count=11)
        self.assertIsNone(supported(obs,'T',self.resources[0])[0]);self.assertEqual(supported(obs,'V',self.resources[0])[0],0.2)

    def test_incomplete_history_days_are_not_valid_baseline_values(self):
        rows=self.history();rows[0]=self.observation(D-timedelta(days=90),data_complete=False,coverage_status='partial_or_unverified')
        row=self.component(rows+[self.observation()])
        self.assertEqual((row['observed_history_days'],row['valid_days'],row['ineligible_history_days']),(90,89,1))

    def test_partial_current_day_keeps_raw_but_suppresses_z(self):
        row=self.component(self.history()+[self.observation(data_complete=False,coverage_status='partial_or_unverified')])
        self.assertEqual(row['current_raw'],0.2);self.assertFalse(row['current_support_eligible']);self.assertIsNone(row['z_value'])

    def test_synthetic_GKG_three_article_gate_and_real_disabled(self):
        obs=self.observation();obs['gkg']=dict(status='fixture_only',raw=0.2,article_count=2)
        self.assertIsNone(supported(obs,'G',self.resources[0])[0]);obs['gkg']['article_count']=3
        self.assertEqual(supported(obs,'G',self.resources[0])[0],0.2)
        obs['feature']['data_mode']='real';obs['feature']['feature_id']=digest({k:v for k,v in obs['feature'].items() if k!='feature_id'})
        with self.assertRaisesRegex(ValueError,'Real GKG'):self.snapshot([obs],data_mode='real')

    def test_persistence_handbook_strict_threshold_and_all_seven(self):
        self.assertEqual(persistence([2.1,2.0,-1,3,0,0.5,2.2]),3)
        self.assertIsNone(persistence([2.1,2.0,None,3,0,0.5,2.2]));self.assertIsNone(persistence([3]*6))

    def test_missing_recent_day_suppresses_persistence(self):
        rows=[r for r in self.history(100) if r['feature']['feature_day']!=(D-timedelta(days=3)).isoformat()]
        row=self.component(rows+[self.observation()],'P')
        self.assertIsNone(row['current_raw']);self.assertIn('persistence_requires_seven_valid_volume_days',row['quality_reasons'])

    def test_warmup_first_valid_stages_and_prior_P_baseline(self):
        first=D-timedelta(days=140);rows=[self.observation(first+timedelta(days=i)) for i in range(141)]
        result=self.snapshot(rows);warmup=result['warmup'][0]
        self.assertEqual(warmup['first_standardized_day']['V'],(first+timedelta(days=60)).isoformat())
        self.assertEqual(warmup['first_supported_raw_day']['P'],(first+timedelta(days=66)).isoformat())
        self.assertEqual(warmup['first_standardized_day']['P'],(first+timedelta(days=126)).isoformat())
        p=next(r for r in result['baselines'] if r['component']=='P')
        self.assertEqual((p['current_raw'],p['valid_days'],p['z_value']),(0,74,0))

    def test_future_day_injection_and_exact_replay_preserve_snapshot(self):
        rows=self.history()+[self.observation()];base=self.snapshot(rows)
        future=self.observation(D+timedelta(days=1),volume=0.9)
        result=self.snapshot(rows[::-1]+[future,deepcopy(rows[0])])
        self.assertEqual(base['snapshot_id'],result['snapshot_id']);self.assertEqual(result['counts']['replay_rows'],1)

    def test_late_revision_unknown_at_target_does_not_enter_its_history(self):
        rows=self.history()+[self.observation()]
        revised=self.observation(D-timedelta(days=1),volume=0.9,as_of_cutoff='2026-12-02T00:00:00Z')
        base=self.component(rows);later=self.component(rows+[revised])
        self.assertEqual(base['baseline_id'],later['baseline_id'])

    def test_future_knowledge_contents_ignored_before_validation(self):
        rows=self.history()+[self.observation()]
        future=dict(feature=dict(as_of_cutoff='2027-01-01T00:00:00Z'))
        self.assertEqual(self.snapshot(rows)['snapshot_id'],self.snapshot(rows+[future])['snapshot_id'])

    def test_input_identity_mismatch_and_conflicting_support_fail(self):
        obs=self.observation();bad=deepcopy(obs);bad['feature']['tone_raw']=9
        with self.assertRaisesRegex(ValueError,'identity'):self.snapshot([bad])
        changed=deepcopy(obs);changed['severity_document_count']=19
        with self.assertRaisesRegex(ValueError,'Conflicting'):self.snapshot([obs,changed])

    def test_empty_input_and_invalid_floats(self):
        self.assertEqual(self.snapshot([])['baselines'],[])
        for value in (float('nan'),float('inf')):
            with self.assertRaises(ValueError):standardize(value,[1]*60)

    def test_saved_200_day_fixture_warmup_and_final_counts(self):
        folder=ROOT/'tests/fixtures/b07'
        rows=[json.loads(line) for line in (folder/'history.jsonl').read_text().splitlines()]
        expected=json.loads((folder/'expected.json').read_text())
        result=self.snapshot(rows,start=expected['query_start'],end=expected['query_end'],cutoff=expected['cutoff'])
        self.assertEqual(result['counts']['baseline_rows'],100)
        self.assertEqual(set(result['counts']['standardized_rows_by_component'].values()),{20})
        for warmup in result['warmup']:
            self.assertEqual(warmup['first_standardized_day']['V'],expected['first_standardized_V'])
            self.assertEqual(warmup['first_supported_raw_day']['P'],expected['first_supported_P'])
            self.assertEqual(warmup['first_standardized_day']['P'],expected['first_standardized_P'])

    def test_cli_saved_fixture_readback_and_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp);source=folder/'source.jsonl';out=folder/'out'
            source.write_text(''.join(json.dumps(r)+'\n' for r in self.history(60)+[self.observation()]))
            args=[sys.executable,str(ROOT/'scripts/build_baselines.py'),'--fixture-jsonl',str(source),'--output',str(out),
                '--start','2026-11-28T00:00:00Z','--end','2026-11-29T00:00:00Z','--cutoff','2026-12-10T00:00:00Z']
            run=subprocess.run(args,capture_output=True,text=True);self.assertEqual(run.returncode,0,run.stderr)
            check=subprocess.run([sys.executable,str(ROOT/'scripts/build_baselines.py'),'--verify',str(out)],capture_output=True,text=True)
            self.assertEqual(check.returncode,0,check.stderr)
            (out/'baselines.jsonl').write_text('{}\n')
            with self.assertRaisesRegex(ValueError,'digest'):verify(out)


if __name__=='__main__':unittest.main()
