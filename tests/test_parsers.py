"""B01 acceptance: byte boundaries, source mappings, types, and reconciliation."""
import base64
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from grr.transform.layouts import LAYOUTS
from grr.transform.parser import SourceRecord, ProvenanceError, identity, parse_record
from grr.transform.parse_release import main, load_sources

MANIFEST = ROOT / 'Role_A_Project_Files/lastupdate.txt'
FIXTURES = ROOT / 'Role_A_Project_Files/B-fixtures'
CONFIG = ROOT / 'configs/model/methodology.v1.proposed.json'


class ParserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = {s['feed']: s for s in load_sources(MANIFEST)}
        cls.lines = {feed: (FIXTURES / ('first-5-' + s['archive_member'] + '.tsv')).read_bytes().splitlines(keepends=True)
                     for feed, s in cls.sources.items()}

    def source(self, feed='events', payload=None, line_no=1):
        s = self.sources[feed]
        raw = self.lines[feed][0] if payload is None else payload
        return SourceRecord(feed=feed, file_id=s['file_id'], record_id=identity(s['file_id'], s['archive_member'], line_no),
                            archive_member=s['archive_member'], line_no=line_no, available_utc=s['available_utc'],
                            canonical_url=s['canonical_url'], manifest_md5=s['manifest_md5'],
                            payload_sha256=hashlib.sha256(raw).hexdigest(), raw_payload=raw,
                            raw_pointer='fixture://sample#record=' + str(line_no), input_release_id='fixture-five-lines-v1',
                            input_format='source_fixture')

    def parse(self, feed='events', payload=None, **changes):
        source = replace(self.source(feed, payload), **changes)
        return parse_record(source, release_id='fixture-parser-v1', run_id='fixture', data_mode='fixture', config_sha256='a'*64)

    def mutate(self, feed, **replacements):
        fields = self.lines[feed][0].removesuffix(b'\n').removesuffix(b'\r').decode().split('\t')
        index = {s.name: i for i, s in enumerate(LAYOUTS[feed])}
        for name, value in replacements.items():
            fields[index[name]] = value
        return ('\t'.join(fields) + '\n').encode('utf-8')

    def test_fifteen_original_rows_and_layouts(self):
        self.assertEqual({k:len(v) for k,v in LAYOUTS.items()}, {'events':61, 'mentions':16, 'gkg':27})
        for feed, lines in self.lines.items():
            self.assertEqual(len(lines),5)
            for number, raw in enumerate(lines,1):
                out = self.parse(feed,raw,line_no=number,
                                 record_id=identity(self.sources[feed]['file_id'],self.sources[feed]['archive_member'],number))
                self.assertTrue(out.accepted, out.row)
                self.assertEqual(len(out.row['source_values']),len(LAYOUTS[feed]))

    def test_event_exact_mapping_and_source_precision(self):
        row = self.parse().row
        self.assertEqual(row['event_id'],'1335498365')
        self.assertEqual(row['goldstein'],-10)
        self.assertEqual(row['quad_class'],4)
        self.assertEqual(row['date_added'],'2026-11-28T23:00:00Z')
        self.assertEqual(row['latitude'],37.7273)
        self.assertEqual(row['source_values']['ActionGeo_ADM2Code'],'IL077')
        self.assertTrue(row['source_values']['SOURCEURL'].startswith('https://'))
        self.assertIsNone(row['country_code'])
        self.assertIsNone(row['h3_cell'])
        self.assertEqual(row['geo_status'],'not_normalized')

    def test_mentions_trailing_blanks_and_source_tone(self):
        row = self.parse('mentions').row
        self.assertEqual(row['source_fields'][-2:],['',''])
        self.assertIsNone(row['source_values']['Extras'])
        self.assertAlmostEqual(row['tone'],8.37209302325582)
        self.assertEqual(row['join_status'],'not_evaluated')
        self.assertIsNone(row['source_values']['Actor2CharOffset'])
        self.assertEqual(row['field_reasons']['Actor2CharOffset'],['source_missing_sentinel'])

    def test_ids_above_javascript_precision_and_leading_zero_codes(self):
        raw = self.mutate('events',GLOBALEVENTID='9223372036854775807',EventCode='010',EventBaseCode='010',EventRootCode='01')
        out = self.parse(payload=raw)
        self.assertTrue(out.accepted)
        self.assertEqual(out.row['event_id'],'9223372036854775807')
        self.assertEqual(out.row['cameo_code'],'010')

    def test_required_identifier_overflow(self):
        out=self.parse(payload=self.mutate('events',GLOBALEVENTID='9223372036854775808'))
        self.assertFalse(out.accepted)
        self.assertEqual(out.row['field'],'GLOBALEVENTID')

    def test_required_timestamp_and_calendar_date(self):
        for changes in ({'DATEADDED':'20261128246000'},{'SQLDATE':'20260229'},{'DATEADDED':''}):
            self.assertFalse(self.parse(payload=self.mutate('events',**changes)).accepted)

    def test_occurrence_and_availability_are_separate(self):
        row=self.parse(payload=self.mutate('events',SQLDATE='20250101')).row
        self.assertEqual(row['event_occurrence_day'],'2025-01-01')
        self.assertEqual(row['available_at'],'2026-11-28T23:00:00Z')

    def test_fractional_bronze_availability_compared_as_time(self):
        row=self.parse(available_utc='2026-11-28T23:00:00.100000Z').row
        self.assertEqual(row['available_at'],'2026-11-28T23:00:00.100000Z')

    def test_byte_terminators_preserve_fields_and_original_hash(self):
        body=self.lines['mentions'][0].removesuffix(b'\n').removesuffix(b'\r')
        for ending in (b'',b'\n',b'\r',b'\r\n'):
            raw=body+ending
            out=self.parse('mentions',raw)
            self.assertTrue(out.accepted)
            self.assertEqual(out.row['source_fields'][-1],'')
            self.assertEqual(out.row['payload_sha256'],hashlib.sha256(raw).hexdigest())

    def test_invalid_width_utf8_and_embedded_control(self):
        cases=[(b'one\ttwo\n','field_width'),(b'\xff\n','invalid_utf8'),
               (self.lines['events'][0]+b'\n','embedded_record_control'),
               (self.lines['events'][0].replace(b'POLICE',b'POL\x00ICE'),'embedded_record_control')]
        for raw,rule in cases:
            out=self.parse(payload=raw)
            self.assertFalse(out.accepted)
            self.assertEqual(out.row['rule'],rule)

    def test_unicode_and_whitespace_text_preserved(self):
        row=self.parse(payload=self.mutate('events',Actor1Name='  Caf\u00e9 \u6771\u4eac  ')).row
        self.assertEqual(row['source_values']['Actor1Name'],'  Caf\u00e9 \u6771\u4eac  ')

    def test_optional_numeric_failures_retained_with_reasons(self):
        for value in ('NaN','Infinity','1e309','11','','1.2bad'):
            row=self.parse(payload=self.mutate('events',GoldsteinScale=value)).row
            self.assertIsNone(row['goldstein'])
            self.assertIn('GoldsteinScale',row['field_reasons'])
        row=self.parse(payload=self.mutate('events',NumMentions='9223372036854775808')).row
        self.assertIsNone(row['source_values']['NumMentions'])

    def test_bad_coordinate_does_not_erase_valid_country(self):
        row=self.parse(payload=self.mutate('events',ActionGeo_Lat='91',ActionGeo_Long='0',ActionGeo_CountryCode='US')).row
        self.assertIsNone(row['latitude'])
        self.assertEqual(row['longitude'],0)
        self.assertEqual(row['source_country_code'],'US')
        zero=self.parse(payload=self.mutate('events',ActionGeo_Lat='0',ActionGeo_Long='0')).row
        self.assertEqual((zero['latitude'],zero['longitude']),(0,0))

    def test_gkg_mapping_and_tone_vector(self):
        row=self.parse('gkg').row
        self.assertEqual(row['gkg_record_id'],'20261128230000-0')
        self.assertAlmostEqual(row['tone'],-4.52616690240453)
        self.assertEqual(row['source_values']['V2Tone']['word_count'],649)
        self.assertTrue(row['source_values']['Extras'].startswith('<PAGE_TITLE>'))

    def test_gkg_unknown_date_is_documented_sentinel(self):
        row=self.parse('gkg',self.mutate('gkg',DATE='0')).row
        self.assertIsNone(row['report_time'])
        self.assertEqual(row['available_at'],'2026-11-28T23:00:00Z')
        self.assertEqual(row['field_reasons']['DATE'],['source_missing_sentinel'])
        self.assertFalse(self.parse('gkg',self.mutate('gkg',DATE='20260229000000')).accepted)

    def test_gkg_translated_id_and_optional_malformed_tone(self):
        row=self.parse('gkg',self.mutate('gkg',GKGRECORDID='20261128230000-T7',V2Tone='bad,vector')).row
        self.assertEqual(row['gkg_record_id'],'20261128230000-T7')
        self.assertIsNone(row['tone'])
        self.assertIn('V2Tone',row['field_reasons'])

    def test_gkg_repeated_tokens_do_not_expand_records(self):
        row=self.parse('gkg',self.mutate('gkg',Themes='THEME;THEME;SECOND;',V2Locations='same;same;')).row
        self.assertEqual(row['theme_ids'],['THEME','SECOND'])
        self.assertEqual(row['location_tokens'],['same','same'])

    def test_document_identity_matches_collections_not_hostnames(self):
        mention=self.parse('mentions',self.mutate('mentions',MentionIdentifier='https://example.org/a',MentionSourceName='example.org')).row
        gkg=self.parse('gkg',self.mutate('gkg',DocumentIdentifier='https://example.org/a',SourceCommonName='other-display')).row
        self.assertEqual(mention['document_id'],gkg['document_id'])
        other=self.parse('mentions',self.mutate('mentions',MentionIdentifier='https://example.org/a',MentionType='2')).row
        self.assertNotEqual(mention['document_id'],other['document_id'])

    def test_integrity_errors_stop_instead_of_quarantining_bad_keys(self):
        for changes in ({'payload_sha256':'0'*64},{'record_id':'0'*64},{'file_id':'0'*64},
                        {'available_utc':'2026-11-28T23:00:00-05:00'},{'feed':'unknown'}):
            with self.assertRaises(ProvenanceError):
                parse_record(replace(self.source(),**changes),release_id='fixture',run_id='fixture',
                             data_mode='fixture',config_sha256='a'*64)

    def test_source_snippets_cannot_be_labelled_real(self):
        with self.assertRaises(ValueError):
            parse_record(self.source(),release_id='fixture',run_id='fixture',data_mode='real',config_sha256='a'*64)


class RunnerTests(unittest.TestCase):
    setUpClass=classmethod(ParserTests.setUpClass.__func__)
    source=ParserTests.source
    def synthetic_archive(self, folder, payload, *, extra_member=False):
        path=folder/'20261128230000.export.CSV.zip'
        with zipfile.ZipFile(path,'w') as archive:
            archive.writestr('20261128230000.export.CSV',payload)
            if extra_member:
                archive.writestr('unexpected','bad')
        manifest=folder/'manifest.txt'
        manifest.write_text(f'{path.stat().st_size} {hashlib.md5(path.read_bytes()).hexdigest()} https://data.gdeltproject.org/gdeltv2/{path.name}\n')
        return manifest,path

    def args(self, output):
        return ['--config',str(CONFIG),'--output',str(output),'--input-release-id','synthetic-source-v1',
                '--release-id','fixture-parser-smoke','--run-id','fixture-test','--data-mode','fixture']

    def test_cli_reconciles_rejected_rows_and_keeps_duplicates(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            raw=self.lines['events'][0]
            manifest,_=self.synthetic_archive(folder,raw+raw+b'bad\twidth\n')
            rc=main(self.args(folder/'out')+['--archive-dir',str(folder),'--manifest',str(manifest),'--fail-on-rejected'])
            self.assertEqual(rc,2)
            report=json.loads((folder/'out/quality_report.json').read_text())
            self.assertEqual(report['counts']['events'],{'input_rows':3,'accepted_rows':2,'rejected_rows':1})
            rows=[json.loads(x) for x in (folder/'out/events.jsonl').read_text().splitlines()]
            self.assertEqual(rows[0]['event_id'],rows[1]['event_id'])
            self.assertNotEqual(rows[0]['record_id'],rows[1]['record_id'])
            self.assertIsNone(rows[0]['input_delta_version'])

    def test_cli_fixtures_forces_fixture_mode(self):
        with tempfile.TemporaryDirectory() as temp:
            output=Path(temp)/'out'
            self.assertEqual(main(self.args(output)+['--source-fixtures',str(FIXTURES),'--manifest',str(MANIFEST)]),0)
            report=json.loads((output/'quality_report.json').read_text())
            self.assertEqual(report['data_mode'],'fixture')
            self.assertEqual([report['counts'][k]['input_rows'] for k in ('events','mentions','gkg')],[5,5,5])

    def test_cli_archive_integrity_and_shape_failure(self):
        for extra_member in (False,True):
            with tempfile.TemporaryDirectory() as temp:
                folder=Path(temp)
                manifest,path=self.synthetic_archive(folder,self.lines['events'][0],extra_member=extra_member)
                if not extra_member:
                    path.write_bytes(path.read_bytes()+b'tampered')
                with self.assertRaises(SystemExit) as ctx:
                    main(self.args(folder/'out')+['--archive-dir',str(folder),'--manifest',str(manifest)])
                self.assertEqual(ctx.exception.code,1)
                self.assertFalse((folder/'out/quality_report.json').exists())

    def test_cli_refuses_existing_output(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            sentinel=folder/'keep.txt'
            sentinel.write_text('keep')
            with self.assertRaises(SystemExit):
                main(self.args(folder)+['--source-fixtures',str(FIXTURES),'--manifest',str(MANIFEST)])
            self.assertEqual(sentinel.read_text(),'keep')

    def test_cli_refuses_unsupported_policy_without_outputs(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            config=json.loads(CONFIG.read_text())
            config['parsing']['preserve_empty_and_trailing_fields']=False
            changed=folder/'changed.json'
            changed.write_text(json.dumps(config))
            args=self.args(folder/'out')+['--source-fixtures',str(FIXTURES),'--manifest',str(MANIFEST),'--config',str(changed)]
            with self.assertRaises(SystemExit):
                main(args)
            self.assertFalse((folder/'out').exists())

    def test_cli_reads_bronze_export_and_checks_payload(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            source=self.source('mentions')
            value={k:getattr(source,k) for k in ('feed','file_id','record_id','archive_member','line_no','available_utc',
                                                'canonical_url','manifest_md5','payload_sha256')}
            value.update(schema_version='grr.bronze.v1',release_id='synthetic-source-v1',raw_b64=base64.b64encode(source.raw_payload).decode())
            export=folder/'bronze.jsonl'
            export.write_text(json.dumps(value)+'\n')
            rc=main(self.args(folder/'out')+['--bronze-jsonl',str(export),'--delta-version','0'])
            self.assertEqual(rc,0)
            row=json.loads((folder/'out/mentions.jsonl').read_text())
            self.assertEqual(row['input_delta_version'],0)
            self.assertEqual(row['input_format'],'bronze_jsonl')
            self.assertEqual(row['record_id'],source.record_id)


if __name__=='__main__':
    unittest.main()
