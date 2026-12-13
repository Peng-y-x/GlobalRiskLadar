"""B03 acceptance: direct country mapping, precision gates and WGS84 boundaries."""
from copy import deepcopy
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
import h3
from grr.transform.as_of import build_snapshot,digest
from grr.transform.geography import load_resources,country_lookup,normalize_event,normalize_snapshot
from grr.transform.parser import parse_record
from build_country_crosswalk import build
import test_parsers


class GeographyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_parsers.ParserTests.setUpClass()
        cls.factory=test_parsers.ParserTests()
        cls.policy,cls.crosswalk=load_resources(ROOT)

    @classmethod
    def row(cls,number=801,**changes):
        fields=dict(GLOBALEVENTID=str(number),ActionGeo_Type='4',ActionGeo_CountryCode='UK',
            ActionGeo_Lat='51.5074',ActionGeo_Long='-0.1278',ActionGeo_FeatureID='fixture-london',
            Actor1CountryCode='USA',Actor1Geo_CountryCode='US')
        fields.update(changes)
        raw=cls.factory.mutate('events',**fields)
        source=cls.factory.source('events',raw,line_no=number)
        outcome=parse_record(source,release_id='synthetic-b03',run_id='fixture',data_mode='fixture',
                             config_sha256=cls.policy['input_methodology_sha256'])
        assert outcome.accepted,outcome.row
        return outcome.row

    def geo(self,**changes):
        return normalize_event(self.row(**changes),self.policy,self.crosswalk)

    def test_crosswalk_regenerates_from_pinned_source(self):
        self.assertEqual(build(ROOT/'configs/geo/sources/geonames-countryInfo-20261207.txt'),self.crosswalk)
        self.assertEqual(self.crosswalk['mapping_rows'],246)
        self.assertEqual(self.crosswalk['excluded_rows'],3)
        self.assertFalse(self.crosswalk['policy']['iso_identity_fallback'])

    def test_FIPS_is_not_ISO_identity(self):
        for source,target in dict(UK='GB',GM='DE',IS='IL',NI='NG',NG='NE',AS='AU',KS='KR',RS='RU',
                                  AN='AD',CS='CR',JA='JP',PO='PT',US='US').items():
            self.assertEqual(country_lookup(source,self.crosswalk),(target,'mapped'))
        self.assertEqual(country_lookup('DE',self.crosswalk),(None,'unmapped_country_code'))

    def test_unknown_retired_and_nonstandard_codes_remain_unresolved(self):
        for code,status in [('KV','nonstandard_ISO_code_requires_owner_review'),('YI','retired_ISO_code'),
                            ('NT','retired_ISO_code'),('ZZ','unmapped_country_code'),('uk','invalid_country_code'),
                            (' UK','invalid_country_code'),(None,'missing_country')]:
            self.assertEqual(country_lookup(code,self.crosswalk),(None,status))

    def test_action_location_overrides_actor_nationality(self):
        result=self.geo()
        self.assertEqual(result['source_country_code'],'UK')
        self.assertEqual(result['country_code'],'GB')
        self.assertTrue(result['country_eligible'])
        missing=self.geo(ActionGeo_CountryCode='')
        self.assertIsNone(missing['country_code'])
        self.assertEqual(missing['geo_status'],'unknown_country')
        self.assertIsNotNone(missing['h3_cell'])

    def test_broad_country_and_state_centroids_never_receive_H3(self):
        for kind in ('1','2','5'):
            result=self.geo(ActionGeo_Type=kind)
            self.assertEqual(result['geo_status'],'country_only')
            self.assertEqual(result['country_code'],'GB')
            self.assertIsNone(result['h3_cell'])
            self.assertIn('broad_centroid_no_cell',result['geo_reasons'])

    def test_only_local_precision_three_and_four_receive_cells(self):
        for kind in ('3','4'):
            result=self.geo(ActionGeo_Type=kind)
            self.assertEqual(result['geo_status'],'cell_eligible')
            self.assertIsInstance(result['h3_cell'],str)
            self.assertTrue(h3.is_valid_cell(result['h3_cell']))
            self.assertEqual(h3.get_resolution(result['h3_cell']),4)

    def test_missing_feature_is_diagnostic_and_does_not_invent_precision(self):
        result=self.geo(ActionGeo_FeatureID='')
        self.assertEqual(result['feature_id_status'],'missing')
        self.assertIn('missing_feature_id',result['geo_reasons'])
        self.assertIsNotNone(result['h3_cell'])
        self.assertIsNone(self.geo(ActionGeo_FeatureID='',ActionGeo_Type='1')['h3_cell'])

    def test_missing_and_invalid_coordinates_preserve_country_support(self):
        for changes in ({'ActionGeo_Lat':''},{'ActionGeo_Long':''}):
            result=self.geo(**changes)
            self.assertTrue(result['country_eligible'])
            self.assertEqual(result['coordinate_status'],'missing_coordinates')
            self.assertEqual(result['geo_status'],'country_only')
            self.assertIsNone(result['h3_cell'])
        for changes in ({'ActionGeo_Lat':'91'},{'ActionGeo_Lat':'-91'},
                        {'ActionGeo_Long':'181'},{'ActionGeo_Long':'-181'},
                        {'ActionGeo_Lat':'NaN'},{'ActionGeo_Long':'inf'}):
            result=self.geo(**changes)
            self.assertTrue(result['country_eligible'])
            self.assertEqual(result['coordinate_status'],'invalid_coordinates')
            self.assertEqual(result['geo_status'],'invalid_coordinates')
            self.assertIsNone(result['h3_cell'])

    def test_zero_is_valid_and_not_missing(self):
        result=self.geo(ActionGeo_Lat='0',ActionGeo_Long='0')
        self.assertEqual(result['coordinate_status'],'valid_coordinates')
        self.assertIsNotNone(result['h3_cell'])
        self.assertEqual(result['point_geojson']['coordinates'],[0.0,0.0])

    def test_poles_and_antimeridian_are_canonical(self):
        for pole in ('-90','90'):
            cells=[self.geo(ActionGeo_Lat=pole,ActionGeo_Long=lon)['h3_cell'] for lon in ('-180','0','180')]
            self.assertEqual(len(set(cells)),1)
        east=self.geo(ActionGeo_Lat='10',ActionGeo_Long='180')
        west=self.geo(ActionGeo_Lat='10',ActionGeo_Long='-180')
        self.assertEqual(east['h3_cell'],west['h3_cell'])
        self.assertEqual(east['input_longitude'],180.0)
        self.assertEqual(east['longitude'],-180.0)

    def test_official_SF_reference_cell_and_coordinate_order(self):
        result=self.geo(ActionGeo_CountryCode='US',ActionGeo_Type='3',ActionGeo_Lat='37.769377',ActionGeo_Long='-122.388903')
        # h3-py official example supplies the resolution-9 reference; parent is pinned at r4.
        self.assertEqual(h3.cell_to_parent('89283082e73ffff',4),'8428309ffffffff')
        self.assertEqual(result['h3_cell'],'8428309ffffffff')
        self.assertEqual(result['point_geojson']['coordinates'],[-122.388903,37.769377])

    def test_second_official_H3_reference_parent(self):
        result=self.geo(ActionGeo_Lat='45',ActionGeo_Long='40')
        self.assertEqual(h3.cell_to_parent(result['h3_cell'],2),'822d57fffffffff')

    def test_missing_or_invalid_geography_type_does_not_create_assignments(self):
        for kind in ('0','','6','bad'):
            result=self.geo(ActionGeo_Type=kind)
            self.assertEqual(result['geo_status'],'missing_location')
            self.assertFalse(result['country_eligible'])
            self.assertIsNone(result['h3_cell'])

    def test_input_immutability_and_projection_integrity(self):
        row=self.row();before=deepcopy(row)
        normalize_event(row,self.policy,self.crosswalk)
        self.assertEqual(row,before)
        row['latitude']=0
        with self.assertRaisesRegex(ValueError,'projection mismatch'):
            normalize_event(row,self.policy,self.crosswalk)

    def test_resources_and_H3_runtime_are_pinned(self):
        with patch('h3.versions',return_value={'python':'0','c':'0'}):
            with self.assertRaisesRegex(ValueError,'runtime versions'):
                load_resources(ROOT)
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            shutil.copytree(ROOT/'configs',base/'configs')
            path=base/'configs/geo/geography.v1.proposed.json'
            policy=json.loads(path.read_text());policy['h3_resolution']=5
            path.write_text(json.dumps(policy))
            path.with_suffix('.sha256').write_text(digest(policy))
            with self.assertRaisesRegex(ValueError,'Unsupported geography'):
                load_resources(base)

    def test_country_and_cell_keys_have_distinct_namespaces(self):
        b02=build_snapshot([self.row()],[],start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:00:00Z')
        result=normalize_snapshot(b02,self.policy,self.crosswalk)
        self.assertEqual(len(result['event_regions']),2)
        for row in result['event_regions']:
            self.assertEqual(row['region_key'],row['region_kind']+':'+row['region_id'])
            self.assertIsInstance(row['region_id'],str)
        self.assertEqual(result['counts']['country_assignments'],1)
        self.assertEqual(result['counts']['cell_assignments'],1)

    def test_snapshot_order_and_empty_inputs(self):
        rows=[self.row(801),self.row(802,ActionGeo_Type='1')]
        options=dict(start='2026-11-28T00:00:00Z',end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:00:00Z')
        a=build_snapshot(rows,[],**options)
        b=build_snapshot(rows[::-1],[],**options)
        self.assertEqual(normalize_snapshot(a,self.policy,self.crosswalk),normalize_snapshot(b,self.policy,self.crosswalk))
        empty=normalize_snapshot(build_snapshot([],[],**options),self.policy,self.crosswalk)
        self.assertEqual(empty['counts']['geography_rows'],0)

    def test_checked_in_edge_case_fixtures(self):
        folder=ROOT/'tests/fixtures/b03'
        cases=json.loads((folder/'cases.json').read_text())['cases']
        inputs=[json.loads(line) for line in (folder/'events.jsonl').read_text().splitlines()]
        expected=json.loads((folder/'expected.json').read_text())
        result=normalize_snapshot(build_snapshot(inputs,[],start='2026-11-28T00:00:00Z',
            end='2026-11-29T00:00:00Z',cutoff='2026-11-29T00:00:00Z'),self.policy,self.crosswalk)
        indexed={row['event_id']:row for row in result['geography']}
        for case in cases:
            row=indexed[case['event_id']]
            self.assertEqual({k:row[k] for k in case['expected']},case['expected'],case['name'])
            self.assertEqual(row['h3_cell'] is not None,case['cell_expected'],case['name'])
        for name in ('selected_events','geography_rows','country_assignments','cell_assignments','primary_status_counts'):
            self.assertEqual(result['counts'][name],expected[name])


class GeographyRunnerTests(unittest.TestCase):
    def test_cli_mismatched_methodology_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            b02=base/'b02'
            fixtures=ROOT/'tests/fixtures/b02'
            common=[sys.executable]
            subprocess.run(common+[str(ROOT/'scripts/select_as_of.py'),
                '--events',str(fixtures/'events.jsonl'),'--mentions',str(fixtures/'mentions.jsonl'),
                '--start','2026-11-28T00:00:00Z','--end','2026-11-29T00:00:00Z','--cutoff','2026-11-28T23:10:00Z',
                '--output',str(b02)],check=True,capture_output=True,text=True)
            # B02 fixtures deliberately use their own method marker: reject unaligned input.
            command=common+[str(ROOT/'scripts/normalize_geography.py'),'--input-b02',str(b02),'--output',str(base/'geo')]
            failed=subprocess.run(command,capture_output=True,text=True)
            self.assertNotEqual(failed.returncode,0)
            self.assertIn('methodology hash',failed.stderr)
            self.assertFalse((base/'geo').exists())

    def test_cli_readback_existing_output_and_corruption(self):
        GeographyTests.setUpClass()
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            events=[GeographyTests.row(801),GeographyTests.row(802,ActionGeo_Type='1')]
            (base/'events.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in events),encoding='utf-8')
            (base/'mentions.jsonl').write_text('',encoding='utf-8')
            b02=base/'b02'
            subprocess.run([sys.executable,str(ROOT/'scripts/select_as_of.py'),
                '--events',str(base/'events.jsonl'),'--mentions',str(base/'mentions.jsonl'),
                '--start','2026-11-28T00:00:00Z','--end','2026-11-29T00:00:00Z','--cutoff','2026-11-29T00:00:00Z',
                '--output',str(b02)],check=True,capture_output=True,text=True)
            command=[sys.executable,str(ROOT/'scripts/normalize_geography.py')]
            args=['--input-b02',str(b02),'--output',str(base/'geo'),'--schemas',str(ROOT/'contracts/parsing-scoring')]
            subprocess.run(command+args,check=True,capture_output=True,text=True)
            verification=command+['--verify',str(base/'geo'),'--schemas',str(ROOT/'contracts/parsing-scoring')]
            readback=json.loads(subprocess.check_output(verification,text=True))
            self.assertEqual(readback['status'],'B03_READBACK_OK')
            self.assertTrue(readback['json_schema_validated'])
            self.assertEqual(readback['counts']['cell_assignments'],1)
            self.assertNotEqual(subprocess.run(command+args,capture_output=True).returncode,0)
            (base/'geo/geography.jsonl').write_text('{}\n',encoding='utf-8')
            failed=subprocess.run(verification,capture_output=True,text=True)
            self.assertNotEqual(failed.returncode,0)
            self.assertIn('digest mismatch',failed.stderr)


if __name__=='__main__':
    unittest.main()
