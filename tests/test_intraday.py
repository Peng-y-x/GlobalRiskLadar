"""B10 boundary, knowledge, rollover, arithmetic and durable replay acceptance."""
from copy import deepcopy
from datetime import timedelta
import json
from pathlib import Path
import statistics
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.as_of import digest,instant,utc
from grr.transform.intraday import rolling_features,load_resources,make_baseline,score_feature,endpoint
from grr.transform.intraday_store import publish_snapshot,run_batch,read_snapshots,atomic_record
from intraday_batch import verify_checkpoint
import test_daily_features as daily_tests
import test_baselines as baseline_tests

END='2026-11-29T00:00:00Z'
COVERAGE=dict(intervals=[dict(start='2026-08-01T00:00:00Z',end='2026-12-02T00:00:00Z')],
 evidence='synthetic contiguous intervals only',complete_claim_allowed=True)


class IntradayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        daily_tests.DailyTests.setUpClass();baseline_tests.BaselineTests.setUpClass();cls.factory=daily_tests.DailyTests;cls.resources=load_resources(ROOT)

    def rows(self,events=None,mentions=None,end=END,**changes):
        e,m=self.factory.handbook();args=dict(end=end,cutoff=end,data_mode='fixture',resources=self.resources,coverage=deepcopy(COVERAGE))
        args.update(changes);return rolling_features(e if events is None else events,m if mentions is None else mentions,**args)

    def feature(self,**changes):return self.rows(**changes)[0]

    @staticmethod
    def rehash(row,key):row[key]=digest({k:v for k,v in row.items() if k!=key});return row

    def history(self,end=END,count=90):
        f=self.feature();result=[];t=instant(end)
        f['utc_slot']=endpoint(end).strftime('%H:%M')
        for i in range(count,0,-1):
            r=deepcopy(f);prior=t-timedelta(days=i)
            r.update(window_start=utc(prior-timedelta(days=1)),window_end=utc(prior),as_of_cutoff=utc(prior),
                volume_raw=(i%10)/10,severity_raw=(i%7)+1,tone_raw=(i%5)+1,data_complete=True,
                support=dict(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20),
                conflict_event_count=(i%10)*10,severity_numerator=((i%7)+1)*100,severity_denominator=100,tone_sum=-((i%5)+1)*20)
            result.append(self.rehash(r,'feature_id'))
        return result

    def daily_p(self,end=END):
        # Explicit synthetic B07-shaped persistence record; B07 calculation itself
        # has independent tests. The driver is never presented as real history.
        t=instant(end);row=dict(schema_version='grr.baseline_reference.v1.b07.proposed',data_mode='fixture',
            region_kind='country',region_id='GB',feature_day=(t.date()-timedelta(days=1)).isoformat(),component='P',
            as_of_cutoff=utc(t),baseline_policy_sha256=digest(self.resources[1]),current_raw=0,z_value=0.0,
            persistence_volume_z_values=[0.0]*7)
        return self.rehash(row,'baseline_id')

    def snapshot(self,end=END,history=None,daily=None,**changes):
        args=dict(region_kind='country',region_id='GB',end=end,known_at=end,available_at=end,data_mode='fixture',resources=self.resources)
        args.update(changes)
        return make_baseline(self.history(end) if history is None else history,[self.daily_p(end)] if daily is None else daily,**args)

    def score(self,f=None,snapshots=None,cutoff=END):
        return score_feature(f or self.feature(),[self.snapshot()] if snapshots is None else snapshots,cutoff=cutoff,resources=self.resources)

    def test_handbook_and_daily_midnight_parity(self):
        r=self.feature();self.assertEqual((r['volume_raw'],r['severity_raw'],r['tone_raw']),(0.5,2,2))
        daily=self.factory().snapshot(*self.factory.handbook())['features'][0]
        for k in ('volume_raw','severity_raw','tone_raw','severity_numerator','severity_denominator','tone_sum'):self.assertEqual(r[k],daily[k])

    def test_start_included_end_excluded(self):
        e=[self.factory.row('events',11,event='11',time='20261128000000'),self.factory.row('events',12,event='12',time='20261129000000')]
        self.assertEqual(self.feature(events=e,mentions=[])['support']['event_count'],1)

    def test_revision_at_endpoint_cannot_erase_prior_window_event(self):
        e,m=self.factory.handbook();future=self.factory.row('events',99,event='1',time='20261129000000')
        self.assertEqual(self.rows(e,m),self.rows(e+[future],m))

    def test_future_input_and_operational_cutoff_invariant(self):
        e,m=self.factory.handbook();f=self.factory.row('events',99,event='999',time='20261130000000')
        self.assertEqual(self.rows(e,m),self.rows(e+[f],m,cutoff='2026-12-01T00:00:00Z'))

    def test_quarter_hour_and_utc_required(self):
        for value in ['2026-11-29T00:01:00Z','2026-11-29T00:15:01Z','2026-11-29T00:00:00-05:00']:
            with self.assertRaises(ValueError):endpoint(value)

    def test_source_availability_is_not_occurrence(self):
        e,m=self.factory.handbook();self.assertEqual(self.feature(events=e,mentions=m)['support']['event_count'],2)
        self.assertTrue(all(r['event_occurrence_day']=='2025-01-01' for r in e))

    def test_file_gap_keeps_diagnostic_features_but_null_score(self):
        coverage=deepcopy(COVERAGE);coverage['intervals']=[dict(start='2026-11-28T00:00:00Z',end='2026-11-28T23:00:00Z')]
        f=self.feature(coverage=coverage);s=self.score(f)
        self.assertEqual(f['volume_raw'],0.5);self.assertFalse(f['data_complete']);self.assertIsNone(s['score'])

    def test_shared_document_tone_across_midnight_is_once(self):
        e=[self.factory.row('events',1,time='20261128230000'),self.factory.row('events',2,event='2',time='20261129010000')]
        m=[self.factory.row('mentions',3,time='20261128230000',MentionDocTone='-2'),self.factory.row('mentions',4,event='2',time='20261129010000',MentionDocTone='-4')]
        r=self.feature(events=e,mentions=m,end='2026-11-29T12:00:00Z')
        self.assertEqual((r['support']['document_count'],r['tone_raw'],r['severity_denominator']),(1,4,2))

    def test_snapshots_exact_same_slot_and_prior90_not_rows(self):
        history=self.history();wrong=self.history(end='2026-11-29T00:15:00Z')
        extra=deepcopy(history[-1]);extra.update(window_start='2026-08-28T00:00:00Z',window_end='2026-08-29T00:00:00Z',as_of_cutoff='2026-08-29T00:00:00Z',volume_raw=99)
        self.rehash(extra,'feature_id');s=self.snapshot(history=history+wrong+[extra])
        self.assertEqual(s['statistics']['V']['valid_days'],90)
        self.assertAlmostEqual(s['statistics']['V']['mean'],0.45)

    def test_knowledge_filter_and_latest_eligible_revision(self):
        h=self.history();r=deepcopy(h[-1]);r.update(as_of_cutoff='2026-11-30T00:00:00Z',volume_raw=999);self.rehash(r,'feature_id')
        self.assertEqual(self.snapshot(history=h),self.snapshot(history=h+[r]))

    def test_59_vs_60_history_days(self):
        for n in (59,60):
            f=self.feature();f.update(support=dict(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20));self.rehash(f,'feature_id')
            s=self.score(f,[self.snapshot(history=self.history(count=n))])
            self.assertEqual(s['score'] is not None,n==60)

    def test_distinct_valid_severity_document_gate(self):
        f=self.feature();f['support'].update(event_count=100,document_count=100,severity_event_count=100,severity_document_count=1,tone_document_count=100);self.rehash(f,'feature_id')
        s=self.score(f);self.assertIsNone(s['score']);self.assertIn('insufficient_component_documents',s['drivers'][1]['quality_reasons'])

    def test_independent_numeric_standardization_and_sigmoid(self):
        f=self.feature();f['support'].update(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20);self.rehash(f,'feature_id')
        s=self.score(f);h=self.history();values=[]
        for field in ('volume_raw','severity_raw','tone_raw'):
            raw=[r[field] for r in h];values.append((f[field]-statistics.mean(raw))/statistics.stdev(raw))
        import math
        self.assertAlmostEqual(s['score'],100/(1+math.exp(-sum(values)/4)),places=12)
        self.assertIsNone(s['threshold']);self.assertFalse(s['alerts_enabled'])

    def test_last_seven_completed_dates_and_not_intraday_volume(self):
        s=self.snapshot();self.assertEqual(s['persistence_dates'],['2026-11-22','2026-11-23','2026-11-24','2026-11-25','2026-11-26','2026-11-27','2026-11-28'])
        self.assertEqual(s['persistence_day'],'2026-11-28')

    def test_unavailable_completed_day_p_does_not_fall_back(self):
        p=self.daily_p();p['as_of_cutoff']='2026-11-29T00:15:00Z';self.rehash(p,'baseline_id')
        self.assertIsNone(self.snapshot(daily=[p])['persistence_z'])

    def test_missing_and_stale_snapshots_are_explicit(self):
        self.assertEqual(self.score(snapshots=[])['baseline_status'],'missing')
        yesterday=self.snapshot(end='2026-11-28T00:00:00Z')
        s=self.score(snapshots=[yesterday]);self.assertEqual(s['baseline_status'],'stale');self.assertIsNone(s['score'])

    def test_date_rollover_selects_new_version(self):
        old=self.snapshot(end='2026-11-28T00:00:00Z');new=self.snapshot()
        s=self.score(snapshots=[new,old]);self.assertEqual(s['baseline_snapshot_id'],new['snapshot_id'])

    def test_future_publication_not_visible_until_cutoff(self):
        snap=self.snapshot(available_at='2026-11-29T00:15:00Z')
        self.assertEqual(self.score(snapshots=[snap])['baseline_status'],'missing')
        self.assertEqual(self.score(snapshots=[snap],cutoff='2026-11-29T00:15:00Z')['baseline_status'],'fresh')

    def test_wrong_slot_and_mode_cannot_fill_missing(self):
        self.assertEqual(self.score(snapshots=[self.snapshot(end='2026-11-29T00:15:00Z')])['baseline_status'],'missing')

    def test_snapshot_immutable_and_tamper_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            s=self.snapshot();publish_snapshot(d,s,self.resources);publish_snapshot(d,s,self.resources)
            p=next(Path(d).glob('*.json'));bad=json.loads(p.read_text());bad['persistence_z']=999;p.write_text(json.dumps(bad))
            with self.assertRaises(ValueError):read_snapshots(d,self.resources)

    def batch(self,folder,registry,number,e,m,ends):
        return run_batch(folder,batch_id=number,events=e,mentions=m,endpoints=ends,coverage=COVERAGE,
            data_mode='fixture',resources=self.resources,snapshot_folder=registry)

    def test_replay_batch_parity_restart_retry_and_rollover(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);reg=root/'registry';reg.mkdir();end2='2026-11-30T00:00:00Z'
            publish_snapshot(reg,self.snapshot(),self.resources)
            e,m=self.factory.handbook();first=self.batch(root/'replay',reg,0,e,m,[END])
            retry=self.batch(root/'replay',reg,0,e,m,[END]);self.assertEqual(first,retry)
            # Simulate restart with a new registry listing after publication.
            publish_snapshot(reg,self.snapshot(end=end2),self.resources)
            e2=[self.factory.row('events',300,event='300',time='20261129230000')]
            m2=[self.factory.row('mentions',301,event='300',time='20261129230000')]
            second=self.batch(root/'replay',reg,1,e2,m2,[end2])
            batch=self.batch(root/'batch',reg,0,e+e2,m+m2,[END,end2])
            self.assertEqual(first['scores']+second['scores'],batch['scores'])
            self.assertEqual(len(second['scores']),1)
            self.assertEqual(second['scores'][0]['baseline_status'],'fresh')
            self.assertNotEqual(second['scores'][0]['baseline_snapshot_id'],first['scores'][0]['baseline_snapshot_id'])
            self.assertEqual(verify_checkpoint(root/'replay',self.resources)['batches'],2)
            self.assertEqual(verify_checkpoint(root/'batch',self.resources)['batches'],1)

    def test_conflicting_retry_and_checkpoint_gap_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);reg=root/'registry';reg.mkdir();e,m=self.factory.handbook()
            self.batch(root/'cp',reg,0,e,m,[END])
            with self.assertRaises(ValueError):self.batch(root/'cp',reg,0,[],[],[END])
            with self.assertRaises(ValueError):self.batch(root/'cp',reg,2,[],[],['2026-11-30T00:00:00Z'])

    def test_uncommitted_temp_ignored_and_endpoint_rewind_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);reg=root/'registry';reg.mkdir();cp=root/'cp';cp.mkdir();(cp/'.pending-crash').write_text('partial')
            e,m=self.factory.handbook();self.batch(cp,reg,0,e,m,[END])
            with self.assertRaises(ValueError):self.batch(cp,reg,1,[],[],[END])

    def test_zero_variance_same_value_and_new_value(self):
        h=self.history()
        for r in h:r.update(volume_raw=0.5);self.rehash(r,'feature_id')
        f=self.feature();f['support'].update(event_count=100,document_count=20,severity_event_count=100,severity_document_count=20,tone_document_count=20);self.rehash(f,'feature_id')
        snap=self.snapshot(history=h);self.assertEqual(self.score(f,[snap])['drivers'][0]['z_value'],0)
        f['volume_raw']=0.6;self.rehash(f,'feature_id');self.assertIsNone(self.score(f,[snap])['drivers'][0]['z_value'])

    def test_schema_rejects_daily_threshold_reuse(self):
        from jsonschema import Draft202012Validator
        validator=Draft202012Validator(json.loads((ROOT/'contracts/parsing-scoring/b10_intraday.schema.json').read_text()))
        row=self.score();validator.validate(row);row['threshold']=50
        self.assertFalse(validator.is_valid(row))

    def test_atomic_collision_preserves_original_commit(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'fixed.json';atomic_record(p,dict(value=1));original=p.read_bytes()
            with self.assertRaises(ValueError):atomic_record(p,dict(value=2))
            self.assertEqual(p.read_bytes(),original)

    def test_missing_calendar_days_are_not_backfilled(self):
        h=self.history();h=h[:-5];snapshot=self.snapshot(history=h)
        self.assertEqual(snapshot['statistics']['V']['valid_days'],85)
        self.assertEqual(len(snapshot['statistics']['V']['history_dates']),85)

    def test_future_snapshot_target_is_not_selected(self):
        snap=self.snapshot(end='2026-11-30T00:00:00Z')
        self.assertEqual(self.score(snapshots=[snap],cutoff='2026-11-30T00:15:00Z')['baseline_status'],'missing')

    def test_unicode_checkpoint_roundtrip_retry_and_source_readback(self):
        from grr.transform.intraday_store import read_commit
        from intraday_batch import lines
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'unicode.json';value=dict(name='Côte d’Ivoire / 北京',previous_commit_id=None)
            value['commit_id']=digest(value);atomic_record(p,value)
            self.assertEqual(read_commit(p),value)
            self.assertEqual(lines(p),[value])
            atomic_record(p,value)


if __name__=='__main__':unittest.main()
