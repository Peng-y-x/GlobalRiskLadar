"""Historical distributed projection keeps provenance and quarantine evidence."""
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import sys
import unittest
ROOT=Path(__file__).resolve().parents[1];sys.path[:0]=[str(ROOT/'src'),str(ROOT/'tests')]
from grr.transform.historical import parse_partition
import test_daily_features as fixtures


class HistoricalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):fixtures.DailyTests.setUpClass();cls.factory=fixtures.DailyTests.factory
    def bronze(self,feed='events',**changes):
        payload=self.factory.mutate(feed,**changes);source=self.factory.source(feed,payload,1);row=asdict(source)
        row.update(schema_version='grr.bronze.v1',release_id='fixture-upstream',_source_uri='/private/fixture/bronze',_source_day='20261128')
        return row
    def project(self,row):return next(parse_partition([row],ROOT,'fixture-history',data_mode='fixture'))
    def test_accepted_payload_uses_exact_pinned_pointer(self):
        result=self.project(self.bronze(ActionGeo_Type='1',ActionGeo_CountryCode='UK'))
        self.assertTrue(result['accepted']);self.assertIsNone(result['raw_payload'])
        typed=json.loads(result['typed_json']);self.assertEqual(typed['input_delta_version'],0)
        self.assertEqual(typed['raw_pointer'],'/private/fixture/bronze@0#'+result['record_id'])
        self.assertEqual(result['assignments'],[dict(region_kind='country',region_id='GB')])
        self.assertEqual(json.loads(result['geography_json'])['country_code'],'GB')
        self.assertEqual(result['line_no'],1)
    def test_bad_width_keeps_raw_bytes_and_source_day(self):
        row=self.bronze();row['raw_payload']=b'bad\twidth\n';row['payload_sha256']=hashlib.sha256(row['raw_payload']).hexdigest()
        result=self.project(row);self.assertFalse(result['accepted']);self.assertEqual(result['raw_payload'],row['raw_payload'])
        self.assertEqual(result['source_day'],'20261128');self.assertIn('field_width',result['quarantine_json'])
    def test_month_uses_effective_availability(self):
        result=self.project(self.bronze(DATEADDED='20261201000000'))
        self.assertEqual(result['available_month'],'2026-12');self.assertEqual(result['source_day'],'20261128')
    def test_payload_conflict_stops_partition(self):
        row=self.bronze();row['payload_sha256']='0'*64
        with self.assertRaises(ValueError):self.project(row)
    def test_gkg_nested_geography_stays_separate(self):
        result=self.project(self.bronze('gkg'))
        self.assertTrue(result['accepted']);parsed=json.loads(result['gkg_parsed_json'])
        expected={(r['region_kind'],r['region_id']) for p in parsed['locations']['locations'] if p['preferred_source'] for r in p['regions']}
        self.assertEqual(expected,{(r['region_kind'],r['region_id']) for r in result['gkg_assignments']})
        self.assertEqual(result['assignments'],[])


if __name__=='__main__':unittest.main()
