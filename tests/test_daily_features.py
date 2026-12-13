"""B06 acceptance of arithmetic, analytical grains, clocks and missingness."""
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.daily_features import build_reference,load_resources
from grr.transform.parser import parse_record
from build_daily_features import validate,verify
import test_parsers

START='2026-11-28T00:00:00Z';END='2026-11-29T00:00:00Z';CUTOFF='2026-11-29T00:15:00Z'
COVERAGE=dict(intervals=[dict(start=START,end=END)],evidence='synthetic complete-day fixture only',complete_claim_allowed=True)


class DailyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_parsers.ParserTests.setUpClass();cls.factory=test_parsers.ParserTests();cls.resources=load_resources(ROOT)

    @classmethod
    def row(cls,feed,number,event='1',time='20261128230000',available=None,**changes):
        fields=dict(GLOBALEVENTID=event)
        if feed=='events':fields.update(DATEADDED=time,GoldsteinScale='-4',QuadClass='4',ActionGeo_Type='1',
            ActionGeo_CountryCode='UK',ActionGeo_Lat='51.5074',ActionGeo_Long='-0.1278',SQLDATE='20250101')
        else:fields.update(MentionTimeDate=time,MentionIdentifier='fixture://doc-A',MentionDocTone='-3')
        fields.update(changes)
        available=available or time[:4]+'-'+time[4:6]+'-'+time[6:8]+'T'+time[8:10]+':'+time[10:12]+':'+time[12:14]+'Z'
        source=replace(cls.factory.source(feed,cls.factory.mutate(feed,**fields),number),available_utc=available)
        out=parse_record(source,release_id='synthetic-b06',run_id='fixture',data_mode='fixture',config_sha256=cls.resources[0]['input_methodology_sha256'])
        assert out.accepted,out.row
        return out.row

    @classmethod
    def handbook(cls):
        events=[cls.row('events',101),cls.row('events',102,event='2',GoldsteinScale='2',QuadClass='1')]
        mentions=[cls.row('mentions',201),cls.row('mentions',202,MentionIdentifier='fixture://doc-B',MentionDocTone='1'),
                  cls.row('mentions',203,event='2',MentionIdentifier='fixture://doc-C',MentionDocTone='-4')]
        return events,mentions

    def snapshot(self,events,mentions,**changes):
        args=dict(start=START,end=END,cutoff=CUTOFF,data_mode='fixture',resources=self.resources,coverage=deepcopy(COVERAGE))
        args.update(changes);result=build_reference(events,mentions,**args);validate(result,ROOT);return result

    def feature(self,events,mentions,**changes):return self.snapshot(events,mentions,**changes)['features'][0]

    def test_handbook_exact_features_and_sufficient_statistics(self):
        row=self.feature(*self.handbook())
        self.assertEqual((row['volume_raw'],row['severity_raw'],row['tone_raw']),(0.5,2,2))
        self.assertEqual((row['event_count'],row['conflict_event_count'],row['document_count']),(2,1,3))
        self.assertEqual((row['severity_numerator'],row['severity_denominator'],row['tone_sum'],row['tone_document_count']),(6,3,-6,3))
        self.assertTrue(row['data_complete']);self.assertFalse(row['scoring_enabled'])

    def test_shared_article_across_events_is_once_for_region_tone(self):
        events,mentions=self.handbook();mentions[2]=self.row('mentions',203,event='2',MentionDocTone='-3')
        row=self.feature(events,mentions)
        self.assertEqual((row['event_document_count'],row['document_count']),(3,2))
        self.assertEqual(row['severity_raw'],2);self.assertEqual(row['tone_raw'],1)

    def test_zero_events_explicit_region_returns_null_features(self):
        row=self.feature([],[],requested_regions=[dict(region_kind='country',region_id='GB')])
        self.assertEqual(row['event_count'],0)
        self.assertTrue(all(row[k] is None for k in ('volume_raw','severity_raw','tone_raw')))
        self.assertIn('zero_events',row['quality_reasons'])

    def test_missing_regions_days_are_not_implicitly_filled(self):
        self.assertEqual(self.snapshot([],[])['features'],[])
        result=self.snapshot(*self.handbook(),end='2026-11-30T00:00:00Z')
        self.assertEqual({r['feature_day'] for r in result['features']},{'2026-11-28'})

    def test_valid_zero_goldstein_and_tone_remain_observations(self):
        row=self.feature([self.row('events',1,GoldsteinScale='0',QuadClass='1')],[self.row('mentions',2,MentionDocTone='0')])
        self.assertEqual((row['volume_raw'],row['severity_raw'],row['tone_raw']),(0,0,0))
        self.assertEqual((row['severity_denominator'],row['tone_document_count']),(1,1))

    def test_latest_invalid_tone_is_omitted_without_fallback(self):
        events,mentions=self.handbook()
        mentions.append(self.row('mentions',204,time='20261128230100',MentionDocTone='invalid'))
        row=self.feature(events,mentions)
        self.assertEqual((row['tone_sum'],row['tone_document_count'],row['tone_missing_document_count']),(-3,2,1))
        self.assertEqual(row['tone_raw'],1.5)
        self.assertEqual(row['severity_denominator'],3)

    def test_invalid_goldstein_excludes_only_its_severity_weight(self):
        events,mentions=self.handbook();events[0]=self.row('events',101,GoldsteinScale='invalid')
        row=self.feature(events,mentions)
        self.assertEqual((row['severity_raw'],row['severity_denominator'],row['invalid_goldstein_event_count']),(-2,1,1))
        self.assertEqual((row['volume_raw'],row['tone_raw']),(0.5,2))

    def test_missing_quadclass_remains_in_all_events_denominator(self):
        events,mentions=self.handbook();events[0]=self.row('events',101,QuadClass='')
        row=self.feature(events,mentions)
        self.assertEqual((row['volume_raw'],row['event_count'],row['invalid_quad_class_count']),(0,2,1))
        self.assertIn('events_missing_quadclass_in_volume_denominator',row['quality_reasons'])

    def test_no_documents_or_only_orphan_mentions(self):
        row=self.feature([self.row('events',1)],[self.row('mentions',2,event='99')])
        self.assertEqual(row['volume_raw'],1)
        self.assertIsNone(row['severity_raw']);self.assertIsNone(row['tone_raw'])
        self.assertEqual(row['events_without_documents'],1)

    def test_tone_resolves_after_region_membership(self):
        events=[self.row('events',1),self.row('events',2,event='2',ActionGeo_CountryCode='FR')]
        mentions=[self.row('mentions',3,MentionDocTone='-2'),self.row('mentions',4,event='2',time='20261128230100',MentionDocTone='-8')]
        result=self.snapshot(events,mentions)
        self.assertEqual({r['region_id']:r['tone_raw'] for r in result['features']},{'FR':8,'GB':2})

    def test_future_sources_and_exact_replays_do_not_change_earlier_features(self):
        events,mentions=self.handbook();base=self.snapshot(events,mentions)
        future=self.row('mentions',210,time='20261130000000',MentionDocTone='100')
        replay=deepcopy(mentions[0]);replay['run_id']='retry'
        result=self.snapshot(events*2,mentions+[replay,future])
        self.assertEqual(result['snapshot_id'],base['snapshot_id'])
        self.assertEqual(result['features'],base['features'])
        self.assertEqual(result['counts']['b02']['mentions']['after_cutoff_rows'],1)

    def test_late_file_uses_availability_and_exact_cutoff(self):
        event=self.row('events',1);late=self.row('mentions',2,available='2026-11-28T23:10:00Z')
        before=self.feature([event],[late],cutoff='2026-11-28T23:09:59.999999Z')
        at=self.feature([event],[late],cutoff='2026-11-28T23:10:00Z')
        self.assertIsNone(before['severity_raw']);self.assertEqual(at['severity_raw'],4)
        self.assertEqual(at['latest_input_available_at'],'2026-11-28T23:10:00Z')

    def test_day_boundary_same_document_is_separate_each_day(self):
        events=[self.row('events',1,time='20261128235959'),self.row('events',2,event='2',time='20261129000000')]
        mentions=[self.row('mentions',3,time='20261128235959',MentionDocTone='-2'),
                  self.row('mentions',4,event='2',time='20261129000000',MentionDocTone='-8'),
                  self.row('mentions',5,time='20261129000000',MentionIdentifier='fixture://wrong-day')]
        result=self.snapshot(events,mentions,end='2026-11-30T00:00:00Z',cutoff='2026-11-30T00:15:00Z')
        self.assertEqual([r['tone_raw'] for r in result['features']],[2,8])
        self.assertEqual([r['document_count'] for r in result['features']],[1,1])
        self.assertEqual(result['counts']['b02']['orphan_reasons'],{'different_UTC_availability_day':1})

    def test_occurrence_day_retained_but_does_not_group_feature_day(self):
        result=self.snapshot(*self.handbook())
        self.assertEqual({r['event_occurrence_day'] for r in result['event_support']},{'2025-01-01'})
        self.assertEqual(result['features'][0]['feature_day'],'2026-11-28')

    def test_latest_event_revision_is_selected_before_daily_grouping(self):
        old=self.row('events',1)
        revision=self.row('events',2,time='20261129000000',GoldsteinScale='2')
        result=self.snapshot([old,revision],[],end='2026-11-30T00:00:00Z',cutoff='2026-11-30T00:15:00Z')
        self.assertEqual([r['feature_day'] for r in result['features']],['2026-11-29'])
        self.assertEqual(result['event_support'][0]['goldstein'],2)

    def test_saved_handbook_and_shared_document_fixtures(self):
        for case in ('handbook','shared-document'):
            folder=ROOT/'tests/fixtures/b06'/case
            events=[json.loads(line) for line in (folder/'events.jsonl').read_text().splitlines()]
            mentions=[json.loads(line) for line in (folder/'mentions.jsonl').read_text().splitlines()]
            expected=json.loads((folder/'expected.json').read_text())
            row=self.feature(events,mentions)
            for name,value in expected.items():self.assertEqual(row[name],value,case+':'+name)

    def test_window_end_is_exclusive(self):
        events,mentions=self.handbook();events.append(self.row('events',7,event='3',time='20261129000000'))
        self.assertEqual(self.feature(events,mentions)['event_count'],2)

    def test_reversed_inputs_are_exactly_equal(self):
        events,mentions=self.handbook()
        self.assertEqual(self.snapshot(events,mentions),self.snapshot(events[::-1],mentions[::-1]))

    def test_coverage_gaps_and_early_cutoff_never_claim_complete_day(self):
        partial=dict(intervals=[dict(start='2026-11-28T23:00:00Z',end='2026-11-28T23:15:00Z')],evidence='fixture partial',complete_claim_allowed=True)
        for changes in (dict(coverage=partial),dict(cutoff='2026-11-28T23:10:00Z')):
            row=self.feature(*self.handbook(),**changes)
            self.assertFalse(row['data_complete']);self.assertIn('incomplete_day_coverage',row['quality_reasons'])
            self.assertEqual(row['volume_raw'],0.5)

    def test_invalid_window_and_mixed_mode_fail(self):
        for changes in (dict(start='2026-11-28T01:00:00Z'),dict(end=START),dict(end='2027-01-01T00:00:00Z')):
            with self.assertRaises(ValueError):self.snapshot(*self.handbook(),**changes)
        events,mentions=self.handbook();events[0]['data_mode']='real'
        with self.assertRaises(ValueError):self.snapshot(events,mentions)

    def test_fixture_roundtrip_cli_and_tamper_detection(self):
        events,mentions=self.handbook()
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp);output=folder/'out'
            for name,rows in [('events',events),('mentions',mentions)]:
                (folder/(name+'.jsonl')).write_text(''.join(json.dumps(r)+'\n' for r in rows),encoding='utf-8')
            (folder/'coverage.json').write_text(json.dumps(COVERAGE))
            args=[sys.executable,str(ROOT/'scripts/build_daily_features.py'),'--fixture-directory',str(folder),
                  '--fixture-coverage',str(folder/'coverage.json'),'--output',str(output),'--start',START,'--end',END,'--cutoff',CUTOFF]
            result=subprocess.run(args,capture_output=True,text=True);self.assertEqual(result.returncode,0,result.stderr)
            check=subprocess.run([sys.executable,str(ROOT/'scripts/build_daily_features.py'),'--verify',str(output)],capture_output=True,text=True)
            self.assertEqual(check.returncode,0,check.stderr)
            self.assertEqual(json.loads(check.stdout)['status'],'B06_READBACK_OK')
            (output/'features.jsonl').write_text('{}\n')
            with self.assertRaisesRegex(ValueError,'digest'):verify(output)


if __name__=='__main__':unittest.main()
