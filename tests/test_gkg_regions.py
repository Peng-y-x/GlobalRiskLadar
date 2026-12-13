"""B05 semantic acceptance: independent nested fields and bounded article counts."""
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.gkg_regions import build_snapshot,load_resources,parse_article
from grr.transform.parser import parse_record
from parse_gkg_regions import validate,verify
import test_parsers

LONDON='4#London#UK#UK00#001#51.5074#-0.1278#london#123'
PARIS='4#Paris#FR#FR11#002#48.8566#2.3522#paris#456'


class GkgTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        test_parsers.ParserTests.setUpClass();cls.factory=test_parsers.ParserTests()
        cls.resources=load_resources(ROOT)
        cls.dictionary=json.loads((ROOT/'configs/gkg/theme_dictionary.fixture.json').read_text())

    @classmethod
    def row(cls,number=1,document='https://fixture.test/a',available='2026-11-28T23:00:00Z',**changes):
        fields=dict(DocumentIdentifier=document,Themes='ARMEDCONFLICT;ARMEDCONFLICT;',V2Themes='ARMEDCONFLICT,1;TERROR,7;',
                    Locations='',V2Locations=LONDON+';'+LONDON+';',V2Tone='-1,2,3,5,6,7,100')
        fields.update(changes)
        source=replace(cls.factory.source('gkg',cls.factory.mutate('gkg',**fields),number),available_utc=available)
        out=parse_record(source,release_id='synthetic-b05',run_id='fixture',data_mode='fixture',
                         config_sha256=cls.resources[3]['input_methodology_sha256'])
        assert out.accepted,out.row
        return out.row

    def snapshot(self,rows,approved=True,**changes):
        args=dict(start='2026-11-28T23:00:00Z',end='2026-11-28T23:15:00Z',cutoff='2026-11-28T23:14:59Z',
                  data_mode='fixture',resources=self.resources,dictionary_override=self.dictionary if approved else None)
        args.update(changes)
        result=build_snapshot(rows,**args);validate(result,ROOT);return result

    def test_repeated_themes_and_locations_are_not_a_cartesian_product(self):
        result=self.snapshot([self.row()])
        self.assertEqual(len(result['article_regions']),2)
        parsed=result['article_observations'][0]['parsed']
        self.assertEqual(parsed['themes']['theme_ids'],['ARMEDCONFLICT','TERROR'])
        self.assertEqual(len(parsed['themes']['theme_mentions']),4)
        self.assertEqual([t['character_offset'] for t in parsed['themes']['theme_mentions']], [None,None,1,7])
        self.assertEqual(len(result['article_regions'][0]['location_token_ids']),2)
        for row in result['region_coverage']:self.assertEqual((row['numerator'],row['denominator']),(1,1))

    def test_multi_region_article_is_once_per_region_and_denominator(self):
        result=self.snapshot([self.row(V2Locations=LONDON+';'+PARIS),self.row(2,document='https://fixture.test/b',Themes='',V2Themes='')])
        self.assertEqual(len(result['article_regions']),6)
        self.assertEqual({r['region_id'] for r in result['article_regions'] if r['region_kind']=='country'},{'GB','FR'})
        for row in result['region_coverage']:
            self.assertLessEqual(row['numerator'],row['denominator'])
            if row['region_id']=='GB':self.assertEqual((row['numerator'],row['denominator'],row['theme_fraction']),(1,2,0.5))

    def test_versions_select_before_window_and_remove_obsolete_regions(self):
        old=self.row(V2Locations=LONDON)
        new=self.row(2,available='2026-11-28T23:05:00Z',V2Locations=PARIS)
        result=self.snapshot([old,new])
        self.assertEqual(len(result['article_observations']),2)
        self.assertEqual(len(result['articles']),1)
        self.assertEqual({r['region_id'] for r in result['article_regions'] if r['region_kind']=='country'},{'FR'})
        self.assertEqual(self.snapshot([old,new],end='2026-11-28T23:03:00Z')['articles'],[])
        self.assertEqual(self.snapshot([old,new],cutoff='2026-11-28T23:00:00Z')['articles'][0]['record_id'],old['record_id'])

    def test_replay_and_source_order_do_not_change_analytics(self):
        rows=[self.row(),self.row(2,document='https://fixture.test/b',V2Locations=PARIS)]
        baseline=self.snapshot(rows)
        replay=deepcopy(rows[0]);replay['run_id']='replay'
        result=self.snapshot([rows[1],replay,rows[0]])
        self.assertEqual(baseline['snapshot_id'],result['snapshot_id'])
        self.assertEqual(result['counts']['source_replay_rows'],1)
        self.assertEqual(baseline['article_regions'],result['article_regions'])

    def test_future_injection_ignored_before_source_contents(self):
        row=self.row();future=dict(available_at='2026-11-29T00:00:00Z',invalid='do not inspect')
        self.assertEqual(self.snapshot([row])['snapshot_id'],self.snapshot([future,row])['snapshot_id'])

    def test_bad_tone_does_not_drop_geography_or_theme(self):
        result=self.snapshot([self.row(V2Tone='broken')])
        self.assertIsNone(result['articles'][0]['tone'])
        self.assertTrue(result['articles'][0]['approved_theme_match'])
        self.assertEqual(len(result['article_regions']),2)
        self.assertIsNotNone(result['article_observations'][0]['parsed']['tone_reason'])

    def test_bad_theme_does_not_drop_geography_or_tone(self):
        result=self.snapshot([self.row(V2Themes='bad')])
        self.assertEqual(result['articles'][0]['theme_evaluation_status'],'malformed_themes')
        self.assertIsNone(result['articles'][0]['approved_theme_match'])
        self.assertEqual(result['articles'][0]['tone'],-1)
        self.assertEqual(len(result['article_regions']),2)
        self.assertTrue(all(r['denominator']==0 and r['theme_fraction'] is None for r in result['region_coverage']))

    def test_bad_offset_retains_valid_theme_identifier_and_country(self):
        result=self.snapshot([self.row(V2Themes='ARMEDCONFLICT,bad',V2Locations=LONDON.rsplit('#',1)[0]+'#bad')])
        parsed=result['article_observations'][0]['parsed']
        self.assertEqual(parsed['themes']['theme_quality'],'parsed')
        self.assertTrue(result['articles'][0]['approved_theme_match'])
        self.assertIn('invalid_location_offset',parsed['locations']['locations'][0]['quality_reasons'])
        self.assertEqual(len(result['article_regions']),2)

    def test_bad_coordinate_preserves_country_and_other_fields(self):
        for latitude in ('bad','NaN','91',''):
            result=self.snapshot([self.row(V2Locations=LONDON.replace('51.5074',latitude))])
            self.assertEqual([(r['region_kind'],r['region_id']) for r in result['article_regions']],[('country','GB')])
            self.assertTrue(result['articles'][0]['approved_theme_match'])

    def test_country_only_broad_locations_never_get_cells(self):
        for kind in ('1','2','5'):
            result=self.snapshot([self.row(V2Locations=kind+LONDON[1:])])
            self.assertEqual([(r['region_kind'],r['region_id']) for r in result['article_regions']],[('country','GB')])

    def test_unknown_country_preserves_independent_local_cell(self):
        result=self.snapshot([self.row(V2Locations=LONDON.replace('#UK#','#ZZ#'))])
        self.assertEqual([r['region_kind'] for r in result['article_regions']],['cell'])
        self.assertIn('unmapped_country_code',result['article_regions'][0]['quality_reasons'])

    def test_v1_fallback_only_when_v2_absent(self):
        v1='4#London#UK#UK00#51.5074#-0.1278#london'
        self.assertEqual(len(self.snapshot([self.row(Locations=v1,V2Locations='')])['article_regions']),2)
        result=self.snapshot([self.row(Locations=v1,V2Locations='broken')])
        self.assertEqual(result['article_regions'],[])
        self.assertEqual(result['articles'][0]['preferred_location_field'],'V2Locations')
        self.assertEqual(result['counts']['selected_articles_without_regions'],1)

    def test_trailing_separator_versus_interior_empty_token(self):
        good=self.snapshot([self.row(Themes='ARMEDCONFLICT;',V2Themes='')])
        bad=self.snapshot([self.row(Themes='ARMEDCONFLICT;;',V2Themes='')])
        self.assertEqual(good['articles'][0]['theme_quality'],'parsed')
        self.assertEqual(bad['articles'][0]['theme_quality'],'malformed')

    def test_pending_dictionary_is_null_never_false_or_zero(self):
        result=self.snapshot([self.row()],approved=False)
        self.assertTrue(all(r['approved_theme_match'] is None for r in result['article_regions']))
        self.assertTrue(all(r['numerator'] is None and r['denominator'] is None and r['theme_fraction'] is None for r in result['region_coverage']))
        self.assertFalse(result['context']['scoring_enabled'])

    def test_fixture_dictionary_cannot_be_used_for_real_data_or_different_catalog(self):
        with self.assertRaisesRegex(ValueError,'cannot be used'):self.snapshot([],data_mode='real')
        wrong=deepcopy(self.dictionary);wrong['source_catalog_sha256']='0'*64
        with self.assertRaisesRegex(ValueError,'catalog'):self.snapshot([],dictionary_override=wrong)

    def test_nested_projection_mismatch_fails(self):
        row=self.row();row['source_values']['Themes']='changed'
        with self.assertRaisesRegex(ValueError,'projection'):self.snapshot([row])

    def test_empty_packet_has_no_division_by_zero(self):
        result=self.snapshot([])
        self.assertEqual(result['article_regions'],[])
        self.assertIsNone(result['counts']['association_rows_per_selected_article'])

    def test_checked_in_semantic_fixture(self):
        folder=ROOT/'tests/fixtures/b05'
        rows=[json.loads(line) for line in (folder/'gkg-semantic-cases.jsonl').read_text(encoding='utf-8').splitlines()]
        expected=json.loads((folder/'expected.json').read_text())
        result=self.snapshot(rows)
        self.assertEqual(result['snapshot_id'],expected['snapshot_id'])
        self.assertEqual(result['counts'],expected['counts'])
        self.assertEqual(result['region_coverage'],expected['region_coverage'])

    def test_cli_separate_process_readback_and_tamper_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp);source=folder/'source.jsonl';out=folder/'out'
            source.write_text(json.dumps(self.row())+'\n',encoding='utf-8')
            command=[sys.executable,str(ROOT/'scripts/parse_gkg_regions.py'),'--fixture-jsonl',str(source),'--fixture-dictionary',
                     '--output',str(out),'--start','2026-11-28T23:00:00Z','--end','2026-11-28T23:15:00Z','--cutoff','2026-11-28T23:14:59Z']
            run=subprocess.run(command,capture_output=True,text=True)
            self.assertEqual(run.returncode,0,run.stderr)
            check=subprocess.run([sys.executable,str(ROOT/'scripts/parse_gkg_regions.py'),'--verify',str(out)],capture_output=True,text=True)
            self.assertEqual(check.returncode,0,check.stderr)
            self.assertEqual(json.loads(check.stdout)['status'],'B05_READBACK_OK')
            (out/'articles.jsonl').write_text('{}\n',encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'digest'):verify(out)


if __name__=='__main__':unittest.main()
