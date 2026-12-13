"""B02 acceptance: distinct analytical grains and invariance to arrival/future data."""
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'src'))
from grr.transform.as_of import build_snapshot, resolve_region_documents, event_key, instant
from grr.transform.parser import identity, parse_record
import test_parsers

START, END = '2026-11-28T00:00:00Z', '2026-11-29T00:00:00Z'
CUTOFF = '2026-11-28T23:10:00Z'


def snapshot(events, mentions, **kwargs):
    return build_snapshot(events, mentions, start=kwargs.get('start',START),
                          end=kwargs.get('end',END), cutoff=kwargs.get('cutoff',CUTOFF))


def analytical(result):
    return {k:v for k,v in result.items() if k not in ('counts','event_observations','mention_observations')}


class AsOfTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_parsers.ParserTests.setUpClass()
        cls.factory = test_parsers.ParserTests()

    @classmethod
    def row(cls, feed, number, event='1', time='20261128230000', doc='fixture://doc-A', tone='-2', goldstein='-4'):
        fields = (dict(GLOBALEVENTID=event, DATEADDED=time, GoldsteinScale=goldstein) if feed=='events' else
                  dict(GLOBALEVENTID=event, MentionTimeDate=time, MentionIdentifier=doc, MentionDocTone=tone))
        raw = cls.factory.mutate(feed, **fields)
        original = cls.factory.source(feed, raw, line_no=number)
        source = replace(original, record_id=identity(original.file_id, original.archive_member, number))
        outcome = parse_record(source, release_id='synthetic-b02',run_id='fixture',data_mode='fixture',config_sha256='a'*64)
        assert outcome.accepted, outcome.row
        return outcome.row

    def setUp(self):
        self.events = [self.row('events',101), self.row('events',102,time='20261128231000',goldstein='-8'),
                       self.row('events',201,event='2',goldstein='-2')]
        self.mentions = [self.row('mentions',301,time='20261128230100'),
                         self.row('mentions',302,time='20261128230200',tone='-4'),
                         self.row('mentions',303,time='20261128230300',doc='fixture://doc-B',tone='-6'),
                         self.row('mentions',304,event='2',time='20261128230400',tone='-8'),
                         self.row('mentions',305,event='99',time='20261128230500',doc='fixture://orphan'),
                         self.row('mentions',306,time='20261128233000',doc='fixture://future')]

    def test_exact_fixture_counts_and_values(self):
        result = snapshot(self.events,self.mentions)
        self.assertEqual({k:result['counts'][k] for k in (
            'selected_events','window_mentions','matched_mentions','orphan_mentions','event_documents','distinct_documents')},
            dict(selected_events=2,window_mentions=5,matched_mentions=4,orphan_mentions=1,event_documents=3,distinct_documents=2))
        self.assertEqual(result['counts']['mentions']['after_cutoff_rows'],1)
        self.assertEqual([r['goldstein'] for r in result['events']],[-8,-2])
        self.assertEqual({r['source_document_id']:r['tone'] for r in result['documents']},
                         {'fixture://doc-A':-8,'fixture://doc-B':-6})
        # Explicit downstream sufficient-statistic examples; B06 itself remains separate.
        selected = {r['event_key']:r for r in result['events']}
        severity = sum(-selected[r['event_key']]['goldstein'] for r in result['event_documents']) / len(result['event_documents'])
        tone = -sum(r['tone'] for r in result['documents']) / len(result['documents'])
        self.assertEqual((severity,tone),(6,7))
        self.assertEqual(result['orphans'][0]['join_reason'],'no_eligible_event_at_cutoff')
        self.assertEqual(result['overlapping_diagnostics'],dict(event_keys_with_multiple_observations=1,
            event_keys_with_revisions=1,same_time_event_conflicts=0,event_document_tone_conflicts=1,document_tone_conflicts=1))

    def test_source_order_does_not_change_any_output(self):
        self.assertEqual(snapshot(self.events,self.mentions),snapshot(self.events[::-1],self.mentions[::-1]))

    def test_exact_replays_preserve_analytical_result_and_locations(self):
        baseline = snapshot(self.events,self.mentions)
        replay = deepcopy(self.mentions[0])
        replay.update(run_id='retry',release_id='retry-release',raw_pointer='fixture://retry')
        result = snapshot(self.events*2,self.mentions+[replay])
        self.assertEqual(analytical(result),analytical(baseline))
        self.assertEqual(result['counts']['events']['replay_rows'],3)
        self.assertEqual(result['counts']['mentions']['replay_rows'],1)
        repeated = next(r for r in result['mention_observations'] if r['record_id']==replay['record_id'])
        self.assertEqual(len(repeated['source_references']),2)
        self.assertEqual(repeated['replay_count'],1)
        self.assertEqual(len(result['event_observations']),3)

    def test_later_versions_and_cutoff_boundary(self):
        before=snapshot(self.events,self.mentions,cutoff='2026-11-28T23:09:59.999999Z')
        at=snapshot(self.events,self.mentions)
        self.assertEqual(before['events'][0]['goldstein'],-4)
        self.assertEqual(at['events'][0]['goldstein'],-8)
        self.assertEqual(len(at['event_observations']),3)
        self.assertEqual(at['events'][0]['first_available_at'],'2026-11-28T23:00:00Z')
        self.assertEqual(len(at['events'][0]['observation_ids']),2)

    def test_tie_uses_record_id_not_arrival(self):
        a=self.row('events',401,time='20261128230000',goldstein='-3')
        b=self.row('events',402,time='20261128230000',goldstein='-9')
        expected=max((a,b),key=lambda r:r['record_id'])
        self.assertEqual(snapshot([a,b],[])['events'][0]['goldstein'],expected['goldstein'])
        self.assertEqual(snapshot([a,b],[]),snapshot([b,a],[]))

    def test_future_injection_changes_no_earlier_id_or_feature_value(self):
        baseline=snapshot(self.events,self.mentions)
        future_event=self.row('events',403,event='99',time='20261128232000')
        future_revision=self.row('events',404,time='20261128233000',goldstein='10')
        future_mention=self.row('mentions',405,time='20261128233000',tone='100')
        result=snapshot(self.events+[future_event,future_revision],self.mentions+[future_mention])
        self.assertEqual(analytical(result),analytical(baseline))
        self.assertEqual(result['event_observations'],baseline['event_observations'])
        self.assertEqual(result['mention_observations'],baseline['mention_observations'])

    def test_orphan_reconciliation_does_not_mutate_earlier_vintage(self):
        event=self.row('events',403,event='99',time='20261128232000')
        earlier=snapshot(self.events+[event],self.mentions)
        frozen=deepcopy(earlier)
        later=snapshot(self.events+[event],self.mentions,cutoff='2026-11-28T23:20:00Z')
        self.assertEqual(earlier,frozen)
        self.assertEqual(earlier['counts']['orphan_mentions'],1)
        self.assertEqual(later['counts']['orphan_mentions'],0)
        self.assertEqual(later['counts']['matched_mentions'],5)
        self.assertEqual(earlier,snapshot(self.events+[event],self.mentions))

    def test_same_identifier_in_different_collections_is_two_documents(self):
        second=deepcopy(self.mentions[0])
        raw=self.factory.mutate('mentions',GLOBALEVENTID='1',MentionType='2',MentionIdentifier='fixture://doc-A')
        source=self.factory.source('mentions',raw,line_no=500)
        second=parse_record(source,release_id='synthetic',run_id='fixture',data_mode='fixture',config_sha256='a'*64).row
        result=snapshot(self.events,[self.mentions[0],second])
        self.assertEqual(result['counts']['distinct_documents'],2)
        self.assertEqual(result['counts']['event_documents'],2)

    def test_region_tone_resolves_after_event_membership(self):
        result=snapshot(self.events,self.mentions)
        assignments=[dict(event_key=event_key('1'),region_kind='country',region_id='fixture:A'),
                     dict(event_key=event_key('2'),region_kind='country',region_id='fixture:B')]
        regions=resolve_region_documents(result['event_documents'],assignments*2)
        self.assertEqual(len(regions),3)
        a=[r for r in regions if r['region_id']=='fixture:A']
        self.assertEqual(-sum(r['tone'] for r in a)/len(a),5)
        self.assertEqual(next(r['tone'] for r in regions if r['region_id']=='fixture:B'),-8)
        self.assertEqual(regions,resolve_region_documents(result['event_documents'][::-1],assignments[::-1]))
        shared=[{**r,'region_id':'fixture:shared'} for r in assignments]
        shared_docs=resolve_region_documents(result['event_documents'],shared)
        self.assertEqual(len(shared_docs),2)
        self.assertEqual(-sum(r['tone'] for r in shared_docs)/2,7)

    def test_region_namespaces_are_separate(self):
        result=snapshot(self.events,self.mentions)
        rows=resolve_region_documents(result['event_documents'],[
            dict(event_key=event_key('1'),region_kind=k,region_id='fixture:A') for k in ('country','cell')])
        self.assertEqual(len(rows),4)

    def test_latest_null_tone_is_missing_without_fallback(self):
        null=self.row('mentions',502,time='20261128230600',tone='')
        result=snapshot(self.events,[self.mentions[0],null])
        self.assertIsNone(result['documents'][0]['tone'])
        self.assertTrue(result['documents'][0]['tone_conflict'])

    def test_half_open_window_and_same_day_join(self):
        result=snapshot(self.events,self.mentions,start='2026-11-28T23:02:00Z',end='2026-11-28T23:05:00Z')
        self.assertEqual(result['counts']['window_mentions'],3)
        self.assertEqual(result['counts']['selected_events'],0)  # select latest before window filtering
        self.assertEqual(result['counts']['matched_mentions'],0)
        next_day=self.row('mentions',503,time='20261129000000')
        later=snapshot(self.events,[next_day],end='2026-11-30T00:00:00Z',cutoff='2026-11-29T00:00:00Z')
        self.assertEqual(later['orphans'][0]['join_reason'],'different_UTC_availability_day')

    def test_bad_source_and_same_version_conflict_fail(self):
        for field,value in [('payload_sha256','b'*64),('goldstein',7)]:
            changed=deepcopy(self.events[0]); changed[field]=value
            with self.assertRaisesRegex(ValueError,'conflict|Conflicting'):
                snapshot(self.events+[changed],self.mentions)
        bad=deepcopy(self.mentions[0]);bad['document_id']='b'*64
        with self.assertRaisesRegex(ValueError,'Document identity'):
            snapshot(self.events,[bad])

    def test_version_keys_preserve_cross_release_provenance(self):
        republished=deepcopy(self.events[0])
        republished['input_release_id']='another-input-release'
        result=snapshot([self.events[0],republished],[])
        self.assertEqual(result['counts']['events']['unique_source_versions'],2)
        self.assertEqual(result['counts']['events']['replay_rows'],0)
        self.assertEqual(result['counts']['selected_events'],1)
        self.assertEqual(len(result['events'][0]['observation_ids']),2)
        self.assertEqual(result,snapshot([republished,self.events[0]],[]))

    def test_document_tone_tie_uses_same_order(self):
        a=self.row('mentions',701,time='20261128230400',tone='-1')
        b=self.row('mentions',702,time='20261128230400',tone='-9')
        expected=max((a,b),key=lambda r:r['record_id'])
        result=snapshot(self.events,[a,b])
        self.assertEqual(result['documents'][0]['tone'],expected['tone'])
        self.assertEqual(result['counts']['event_documents'],1)
        self.assertEqual(result['counts']['matched_mentions'],2)

    def test_invalid_numerics_rejected_before_selection(self):
        for name,bad in [('goldstein',float('nan')),('goldstein',11),('quad_class',True)]:
            changed=deepcopy(self.events[0]);changed[name]=bad
            with self.assertRaisesRegex(ValueError,'Invalid B01'):
                snapshot([changed],[])
        changed=deepcopy(self.mentions[0]);changed['tone']=float('inf')
        with self.assertRaisesRegex(ValueError,'Invalid B01'):
            snapshot(self.events,[changed])

    def test_checked_in_fixture_expected_counts(self):
        folder=ROOT/'tests/fixtures/b02'
        expected=json.loads((folder/'expected.json').read_text())
        rows=lambda name:[json.loads(line) for line in (folder/(name+'.jsonl')).read_text().splitlines()]
        result=build_snapshot(rows('events'),rows('mentions'),start=expected['start'],end=expected['end'],cutoff=expected['cutoff'])
        self.assertEqual({k:result['counts'][k] for k in expected['counts']},expected['counts'])
        self.assertEqual([r['event_id'] for r in result['events']],expected['event_ids'])

    def test_mixed_mode_or_methodology_rejected(self):
        for field,value in [('data_mode','real'),('config_sha256','b'*64)]:
            changed=deepcopy(self.mentions[0]);changed[field]=value
            with self.assertRaisesRegex(ValueError,'Cannot mix'):
                snapshot(self.events,[changed])

    def test_inputs_unchanged_and_empty_snapshot_supported(self):
        old=deepcopy((self.events,self.mentions))
        snapshot(self.events,self.mentions)
        self.assertEqual((self.events,self.mentions),old)
        self.assertEqual(snapshot([],[])['counts']['selected_events'],0)
        for bad in ('2026-11-28','2026-11-28T23:00:00','2026-11-28T18:00:00-05:00'):
            with self.assertRaises(ValueError):
                snapshot([],[],cutoff=bad)


class AsOfRunnerTests(unittest.TestCase):
    def setUp(self):
        AsOfTests.setUpClass()
        fixture = AsOfTests()
        fixture.setUp()
        self.events, self.mentions = fixture.events, fixture.mentions

    # The CLI checks run in child processes, separate from fixture construction.
    def test_cli_readback_and_corruption_detection(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name,rows in (('events',self.events),('mentions',self.mentions)):
                (root/(name+'.jsonl')).write_text(''.join(json.dumps(r)+'\n' for r in rows),encoding='utf-8')
            command=[sys.executable,str(ROOT/'scripts/select_as_of.py')]
            args=['--events',str(root/'events.jsonl'),'--mentions',str(root/'mentions.jsonl'),
                  '--start',START,'--end',END,'--cutoff',CUTOFF,'--output',str(root/'out')]
            subprocess.run(command+args,check=True,capture_output=True,text=True)
            verify=command+['--verify',str(root/'out'),'--schemas',str(ROOT/'contracts/parsing-scoring')]
            readback=json.loads(subprocess.check_output(verify,text=True))
            self.assertEqual(readback['status'],'B02_READBACK_OK')
            self.assertTrue(readback['json_schema_validated'])
            self.assertNotEqual(subprocess.run(command+args,capture_output=True).returncode,0)
            (root/'out/mentions.jsonl').write_text('',encoding='utf-8')
            failed=subprocess.run(verify,capture_output=True,text=True)
            self.assertNotEqual(failed.returncode,0)
            self.assertIn('Output digest mismatch',failed.stderr)

    def test_cli_bounds(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name,rows in (('events',self.events),('mentions',self.mentions)):
                (root/(name+'.jsonl')).write_text(''.join(json.dumps(r)+'\n' for r in rows),encoding='utf-8')
            result=subprocess.run([sys.executable,str(ROOT/'scripts/select_as_of.py'),
                '--events',str(root/'events.jsonl'),'--mentions',str(root/'mentions.jsonl'),
                '--start',START,'--end',END,'--cutoff',CUTOFF,'--output',str(root/'out'),'--max-rows','1'],
                capture_output=True,text=True)
            self.assertNotEqual(result.returncode,0)
            self.assertFalse((root/'out').exists())


if __name__=='__main__':
    unittest.main()
