"""Distributed parser projection preserves raw bytes, versions and ActionGeo."""
from dataclasses import asdict
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.stream_records import project_bronze
from grr.transform.intraday import load_resources
import test_daily_features as fixtures

class StreamRecordTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):fixtures.DailyTests.setUpClass();cls.resources=load_resources(ROOT)

    def bronze(self,**changes):
        factory=fixtures.DailyTests.factory
        payload=factory.mutate('events',ActionGeo_Type='1',ActionGeo_CountryCode='UK',SQLDATE='20250101',DATEADDED='20261128230000')
        source=factory.source('events',payload,1);row=asdict(source)
        row.update(schema_version='grr.bronze.v1',release_id='fixture-upstream',_commit_version=3,_change_type='insert')
        row.update(changes);return row

    def project(self,row):return project_bronze(row,source_uri='/private/query/bronze',resources=self.resources,release_id='fixture-query',run_id='fixture-query',data_mode='fixture')

    def test_exact_source_version_raw_bytes_and_country(self):
        row=self.bronze();result=self.project(row)
        self.assertTrue(result['accepted']);self.assertEqual(result['input_delta_version'],3)
        self.assertEqual(result['raw_payload'],row['raw_payload'])
        self.assertEqual(result['assignments'],[dict(region_kind='country',region_id='GB')])
        self.assertEqual(result['event_occurrence_day'],'2025-01-01')

    def test_source_update_requires_explicit_repair(self):
        for kind in ('update_postimage','update_preimage','delete'):
            with self.assertRaisesRegex(ValueError,'repair'):self.project(self.bronze(_change_type=kind))

    def test_missing_cdf_version_refused(self):
        with self.assertRaises(ValueError):self.project(self.bronze(_commit_version=None))

    def test_provenance_conflict_stops_processing(self):
        row=self.bronze();row['payload_sha256']='0'*64
        with self.assertRaises(ValueError):self.project(row)

    def test_raw_parse_rejection_retained_for_audit(self):
        import hashlib
        row=self.bronze(raw_payload=b'bad\twidth\n');row['payload_sha256']=hashlib.sha256(row['raw_payload']).hexdigest()
        result=self.project(row)
        self.assertFalse(result['accepted']);self.assertIsNone(result['typed_json']);self.assertIn('field_width',result['quarantine_json'])

if __name__=='__main__':unittest.main()
