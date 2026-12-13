"""Small explicitly synthetic frozen packet for B04 persistence tests."""
from collections import Counter
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts')]
from grr.transform.as_of import digest
from grr.transform.parser import identity,parse_record
from grr.transform.silver_prepare import file_hash
import test_parsers


def make_fixture(base):
    base=Path(base)
    b01=base/'b01';b01.mkdir(parents=True)
    test_parsers.ParserTests.setUpClass();factory=test_parsers.ParserTests()
    config=json.loads((ROOT/'configs/model/methodology.v1.proposed.json').read_text())
    specifications=[
        ('events',1,dict(GLOBALEVENTID='9223372036854775807',EventCode='010',EventBaseCode='010',EventRootCode='01',
            Actor1Name='Caf\u00e9 \u6771\u4eac',ActionGeo_CountryCode='US',ActionGeo_Type='3',ActionGeo_Lat='37.769377',ActionGeo_Long='-122.388903')),
        ('events',2,dict(GLOBALEVENTID='9223372036854775807',DATEADDED='20261128231000',GoldsteinScale='-8')),
        ('mentions',1,dict(GLOBALEVENTID='9223372036854775807',MentionIdentifier='fixture://b04-doc',MentionTimeDate='20261128230500')),
        ('mentions',2,dict(GLOBALEVENTID='99',MentionIdentifier='fixture://b04-orphan',MentionTimeDate='20261128230500')),
        ('gkg',1,dict(DATE='0')),
        ('events',99,None)]
    outcomes=[];sources=[]
    for feed,number,changes in specifications:
        raw=b'bad\twidth\t\n' if changes is None else factory.mutate(feed,**changes)
        source=replace(factory.source(feed,raw,line_no=number),input_release_id='fixture-b04-v1')
        outcome=parse_record(source,release_id='fixture-b04-parser',run_id='fixture-parser',data_mode='fixture',config_sha256=digest(config))
        sources.append(source);outcomes.append(outcome)
    records={name:[] for name in ('events','mentions','gkg_articles','quarantine')}
    counts={feed:Counter(input_rows=0,accepted_rows=0,rejected_rows=0) for feed in ('events','mentions','gkg')}
    for outcome in outcomes:
        row=outcome.row
        name=('gkg_articles' if row['feed']=='gkg' else row['feed']) if outcome.accepted else 'quarantine'
        records[name].append(row)
        counts[row['feed']]['input_rows']+=1
        counts[row['feed']]['accepted_rows' if outcome.accepted else 'rejected_rows']+=1
    for name,rows in records.items():
        (b01/(name+'.jsonl')).write_text(''.join(json.dumps(row,ensure_ascii=False)+'\n' for row in rows),encoding='utf-8')
    receipts=[]
    for feed,spec in factory.sources.items():
        subset=sorted((s for s in sources if s.feed==feed),key=lambda s:s.line_no)
        receipts.append(dict(**{k:spec[k] for k in ('feed','file_id','archive_member','available_utc','canonical_url','manifest_md5')},
            rows=len(subset),raw_bytes=sum(len(s.raw_payload) for s in subset),
            content_digest=hashlib.sha256(b''.join(bytes.fromhex(s.record_id)+bytes.fromhex(s.payload_sha256) for s in subset)).hexdigest()))
    frozen=dict(schema_version='grr.bronze.fixture.v1',release_id='fixture-b04-v1',delta_version=None,data_mode='fixture',
        rows_accepted=5,rows_rejected=1,bronze_path='fixture://b04-not-a-real-Delta-table',files=receipts)
    (b01/'input_release.json').write_text(json.dumps(frozen,indent=2)+'\n',encoding='utf-8')
    report=dict(status='B01_FROZEN_SYNTHETIC_FIXTURE',data_mode='fixture',input_release_id=frozen['release_id'],
        input_delta_version=None,input_manifest_sha256=file_hash(b01/'input_release.json'),config_sha256=digest(config),
        counts={key:dict(value) for key,value in counts.items()},
        output_files_sha256={name:file_hash(b01/(name+'.jsonl')) for name in records},overlapping_field_diagnostics={})
    (b01/'quality_report.json').write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')
    b02=base/'b02';b03=base/'b03'
    common=[sys.executable]
    subprocess.run(common+[str(ROOT/'scripts/select_as_of.py'),'--events',str(b01/'events.jsonl'),
        '--mentions',str(b01/'mentions.jsonl'),'--start','2026-11-28T00:00:00Z','--end','2026-11-29T00:00:00Z',
        '--cutoff','2026-11-28T23:20:00Z','--output',str(b02)],check=True,capture_output=True,text=True)
    subprocess.run(common+[str(ROOT/'scripts/normalize_geography.py'),'--input-b02',str(b02),'--output',str(b03),
        '--schemas',str(ROOT/'contracts/parsing-scoring')],check=True,capture_output=True,text=True)
    return b01,b02,b03
