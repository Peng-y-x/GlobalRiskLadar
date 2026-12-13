from dataclasses import asdict
from pathlib import Path
import sys,unittest
PROJECT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(PROJECT/'src'),str(PROJECT/'tests')]
from grr.transform.derived_gkg_json import render,resource_fingerprint
from grr.transform.historical import parse_partition
import test_daily_features as fixtures


class DerivedGKGTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):fixtures.DailyTests.setUpClass();cls.factory=fixtures.DailyTests.factory

    def test_reconstruction_matches_original_parser_across_edge_cases(self):
        for changes in ({},{'DATE':'0'},{'V2Locations':'bad'},
                        {'V2Locations':'3#Port#US#USMD#x#39.28#-76.58#123#0;','Locations':''},
                        {'Themes':'TEST_THEME;','V2Themes':'TEST_THEME,bad;'}):
            with self.subTest(changes=changes):
                payload=self.factory.mutate('gkg',**changes);source=self.factory.source('gkg',payload,1);row=asdict(source)
                row.update(schema_version='grr.bronze.v1',release_id='fixture-upstream',_source_uri='/private/fixture/bronze',_source_day='20261128')
                projected=next(parse_partition([row],PROJECT,'derived-test',data_mode='fixture'))
                self.assertTrue(projected['accepted'])
                self.assertEqual(render(True,projected['typed_json'],projected['observation_id'],str(PROJECT)),projected['gkg_parsed_json'])

    def test_quarantine_preserves_null_derived_field(self):self.assertIsNone(render(False,None,'rejected',str(PROJECT)))

    def test_accepted_missing_input_is_not_silently_null(self):
        with self.assertRaises(ValueError):render(True,None,'id',str(PROJECT))

    def test_wrong_decoder_fingerprint_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'code/resources changed'):render(True,'{}','id',str(PROJECT),'0'*64)


if __name__=='__main__':unittest.main()
