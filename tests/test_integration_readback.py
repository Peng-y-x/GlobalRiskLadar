"""Independent readback must detect corruption, wrong keys, and wrong context."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from readback_parser_outputs import verify


class ReadbackTests(unittest.TestCase):
    def prepare(self,folder):
        row=dict(record_id='a'*64,feed='events',input_release_id='input-v1',config_sha256='b'*64,
                 input_delta_version=0,input_format='bronze_delta')
        for name in ('events','mentions','gkg_articles','quarantine'):
            (folder/(name+'.jsonl')).write_text(json.dumps(row)+'\n' if name=='events' else '',encoding='utf-8')
        counts={feed:dict(input_rows=1 if feed=='events' else 0,accepted_rows=1 if feed=='events' else 0,rejected_rows=0)
                for feed in ('events','mentions','gkg')}
        report=dict(counts=counts,input_release_id='input-v1',input_delta_version=0,config_sha256='b'*64,
                    application_id='fixture-application',output_files_sha256={name:hashlib.sha256((folder/(name+'.jsonl')).read_bytes()).hexdigest()
                    for name in ('events','mentions','gkg_articles','quarantine')})
        (folder/'quality_report.json').write_text(json.dumps(report))
        (folder/'source_record_ids.json').write_text(json.dumps(['a'*64]))
        return row,report

    def rewrite_event(self,folder,row,report):
        (folder/'events.jsonl').write_text(json.dumps(row)+'\n',encoding='utf-8')
        report['output_files_sha256']['events']=hashlib.sha256((folder/'events.jsonl').read_bytes()).hexdigest()
        (folder/'quality_report.json').write_text(json.dumps(report))

    def test_independent_readback(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);self.prepare(folder)
            result=verify(folder)
            self.assertEqual(result['status'],'READBACK_OK')
            self.assertEqual(result['rows'],1)
            self.assertFalse(result['json_schema_validated'])

    def test_corrupted_output(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);self.prepare(folder)
            with (folder/'events.jsonl').open('a') as stream:stream.write(' ')
            with self.assertRaisesRegex(ValueError,'digest mismatch'):verify(folder)

    def test_wrong_input_or_config_or_delta(self):
        for field,value in [('input_release_id','other'),('config_sha256','c'*64),('input_delta_version',1),('input_format','verified_archive')]:
            with tempfile.TemporaryDirectory() as temp:
                folder=Path(temp);row,report=self.prepare(folder)
                row[field]=value;self.rewrite_event(folder,row,report)
                with self.assertRaises(ValueError):verify(folder)

    def test_source_inventory_mismatch(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);self.prepare(folder)
            (folder/'source_record_ids.json').write_text(json.dumps(['c'*64]))
            with self.assertRaisesRegex(ValueError,'identities do not reconcile'):verify(folder)

    def test_repeated_key(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);row,report=self.prepare(folder)
            (folder/'events.jsonl').write_text((json.dumps(row)+'\n')*2)
            report['output_files_sha256']['events']=hashlib.sha256((folder/'events.jsonl').read_bytes()).hexdigest()
            (folder/'quality_report.json').write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError,'Repeated'):verify(folder)


if __name__=='__main__':unittest.main()
