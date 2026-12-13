"""B04 acceptance: persisted types, exact keys, immutable commit and readback gates."""
from copy import deepcopy
from datetime import date
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
import pyarrow as pa
from grr.transform.silver_prepare import collapse_sources,prepare,PRIMARY_KEYS
from grr.transform.silver_schema import schemas
from grr.transform.silver_store import build_release,verify_release,read_table,write_table,sha,exclusive_json,safe_path
from silver_fixture import make_fixture


class SilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder=tempfile.TemporaryDirectory()
        cls.base=Path(cls.folder.name)
        cls.b01,cls.b02,cls.b03=make_fixture(cls.base/'input')
        cls.ready=cls.base/'ready'
        cls.args=dict(b01=cls.b01,b02=cls.b02,b03=cls.b03,release_id='fixture-silver-v1',run_id='fixture-run',
            root=ROOT,base_commit='0'*40)
        cls.build=build_release(output=cls.ready,**cls.args)
        cls.manifest=json.loads((cls.ready/'release.json').read_text())
        cls.entries={entry['dataset']:entry for entry in cls.manifest['outputs']}

    @classmethod
    def tearDownClass(cls):cls.folder.cleanup()

    def copy_release(self,base):
        target=Path(base)/'copy';shutil.copytree(self.ready,target);return target

    def test_complete_private_release_and_reconciliation(self):
        result=verify_release(self.ready)
        self.assertEqual(result['status'],'SILVER_READBACK_OK')
        self.assertEqual(result['table_rows']['events'],2)
        self.assertEqual(result['table_rows']['selected_events'],1)
        self.assertEqual(result['table_rows']['mentions'],2)
        self.assertEqual(result['table_rows']['gkg_articles'],1)
        self.assertEqual(result['table_rows']['quarantine'],1)
        self.assertEqual(result['table_rows']['orphan_mentions'],1)
        self.assertEqual(self.manifest['data_mode'],'fixture')
        self.assertFalse(self.manifest['data_complete'])
        self.assertEqual(self.manifest['code_state'],'uncommitted_worktree')
        self.assertEqual(self.manifest['consumer_read_check'],'passed')
        q=json.loads((self.ready/'quality_report.json').read_text())
        self.assertEqual((q['input_rows'],q['accepted_rows'],q['rejected_rows']),(6,5,1))
        self.assertIsNone(q['late_data']['late_rows'])

    def test_source_values_identifiers_unicode_tabs_and_times_survive(self):
        rows=read_table(self.ready,self.entries['events'])
        source=next(row['source_record'] for row in rows if row['source_record']['source_values']['EventCode']=='010')
        self.assertEqual(source['event_id'],'9223372036854775807')
        self.assertEqual(source['source_values']['Actor1Name'],'Caf\u00e9 \u6771\u4eac')
        self.assertEqual(source['cameo_code'],'010')
        self.assertEqual(source['date_added'].utcoffset().total_seconds(),0)
        self.assertIs(type(source['event_occurrence_day']),date)
        mention=read_table(self.ready,self.entries['mentions'])[0]
        self.assertEqual(mention['source_record']['source_fields'][-2:],['',''])
        gkg=read_table(self.ready,self.entries['gkg_articles'])[0]
        self.assertIsNone(gkg['report_time'])
        self.assertIsNone(gkg['source_record']['source_values']['DATE'])
        self.assertEqual(gkg['nested_semantics_status'],'B05_article_region_semantics_pending')

    def test_partitioning_is_by_date_and_not_cell(self):
        for entry in self.entries.values():
            self.assertEqual(entry['partition_by'],['available_day'])
            for name in entry['parquet_files']:
                self.assertNotIn('h3_cell=',name)
                self.assertIn('available_day=2026-11-28',name)
            schema=pa.ipc.read_schema(pa.BufferReader((self.ready/entry['schema_uri']).read_bytes()))
            self.assertEqual(schema.field('available_day').type,pa.date32())
            self.assertEqual(schema.field('available_at').type,pa.timestamp('us',tz='UTC'))

    def test_fragmented_and_coalesced_files_have_identical_logical_outputs(self):
        tables,_,_=prepare(self.b01,self.b02,self.b03,release_id='fixture-compaction',run_id='fixture-run',root=ROOT)
        schema=schemas(ROOT)['events']
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            fragmented=write_table(root/'fragmented','events',tables['events'],schema,PRIMARY_KEYS['events'],max_rows=1)
            coalesced=write_table(root/'coalesced','events',tables['events'],schema,PRIMARY_KEYS['events'])
            self.assertEqual(fragmented['file_count'],2)
            self.assertEqual(coalesced['file_count'],1)
            self.assertEqual(fragmented['content_sha256'],coalesced['content_sha256'])
            self.assertEqual(read_table(root/'fragmented',fragmented),read_table(root/'coalesced',coalesced))

    def test_empty_quarantine_has_an_explicit_readable_schema(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            entry=write_table(root,'quarantine',[],schemas(ROOT)['quarantine'],PRIMARY_KEYS['quarantine'])
            self.assertEqual(read_table(root,entry),[])
            self.assertEqual(entry['file_count'],1)

    def test_missing_commit_marker_is_not_a_release(self):
        with tempfile.TemporaryDirectory() as folder:
            root=self.copy_release(folder)
            (root/'_SUCCESS').unlink()
            with self.assertRaises(OSError):verify_release(root)

    def test_parquet_corruption_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=self.copy_release(folder)
            path=root/self.entries['events']['parquet_files'][0]
            with path.open('ab') as stream:stream.write(b'corruption')
            with self.assertRaisesRegex(ValueError,'artifact digest mismatch'):verify_release(root)

    def test_manifest_tampering_and_unlisted_files_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=self.copy_release(folder)
            manifest=json.loads((root/'release.json').read_text());manifest['accepted_rows']=99
            (root/'release.json').write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError,'manifest digest changed'):verify_release(root)
        with tempfile.TemporaryDirectory() as folder:
            root=self.copy_release(folder);(root/'unexpected.txt').write_text('x')
            with self.assertRaisesRegex(ValueError,'file inventory'):verify_release(root)

    def test_paths_cannot_escape_the_release(self):
        with tempfile.TemporaryDirectory() as folder:
            for relative in ('../elsewhere','/absolute','C:/elsewhere','a\\b'):
                with self.assertRaises(ValueError):safe_path(folder,relative)

    def test_existing_release_cannot_be_overwritten(self):
        with self.assertRaises(FileExistsError):build_release(output=self.ready,**self.args)
        self.assertEqual(verify_release(self.ready)['status'],'SILVER_READBACK_OK')

    def test_source_packet_mismatch_fails_before_creating_output(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source=root/'bad-input';shutil.copytree(self.b01,source)
            (source/'events.jsonl').write_text('',encoding='utf-8')
            args={**self.args,'b01':source}
            with self.assertRaisesRegex(ValueError,'B01 output digest mismatch'):build_release(output=root/'out',**args)
            self.assertFalse((root/'out').exists())

    def test_failed_separate_consumer_never_commits(self):
        with tempfile.TemporaryDirectory() as folder:
            output=Path(folder)/'rejected'
            failure=subprocess.CompletedProcess([],1,stdout='',stderr='fixture consumer rejection')
            with patch('grr.transform.silver_store.subprocess.run',return_value=failure):
                with self.assertRaisesRegex(ValueError,'fixture consumer rejection'):build_release(output=output,**self.args)
            self.assertTrue((output/'candidate_release.json').exists())
            self.assertFalse((output/'release.json').exists())
            self.assertFalse((output/'_SUCCESS').exists())

    def test_source_replays_collapse_with_provenance_and_conflicts_fail(self):
        source=json.loads((self.b01/'events.jsonl').read_text(encoding='utf-8').splitlines()[0])
        replay={**deepcopy(source),'run_id':'retry','raw_pointer':'fixture://retry'}
        result=collapse_sources([source,replay])
        self.assertEqual(len(result),1)
        self.assertEqual(result[0]['replay_count'],1)
        self.assertEqual(len(result[0]['references']),2)
        conflict={**source,'goldstein':0}
        with self.assertRaisesRegex(ValueError,'Conflicting immutable'):collapse_sources([source,conflict])

    def test_standalone_reader_uses_archived_code_after_move(self):
        with tempfile.TemporaryDirectory() as folder:
            root=self.copy_release(folder)
            output=subprocess.check_output([sys.executable,str(root/'handoff/read_silver_release.py'),str(root)],
                                           cwd=folder,text=True)
            self.assertEqual(json.loads(output)['status'],'SILVER_READBACK_OK')


if __name__=='__main__':unittest.main()
