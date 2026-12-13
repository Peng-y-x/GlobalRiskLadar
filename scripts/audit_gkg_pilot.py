"""Independent raw-field association audit for the frozen, unique-document pilot."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import h3

ROOT=Path(__file__).resolve().parents[1]


def audit(packet):
    source=[json.loads(line) for line in (packet/'source.jsonl').read_text(encoding='utf-8').splitlines()]
    if len({r['document_id'] for r in source})!=len(source):raise ValueError('This audit requires the unique-document pilot, not a version-selection dataset')
    crosswalk=json.loads((ROOT/'configs/geo/fips-to-iso.v1.proposed.json').read_text())['mappings']
    expected=set();raw_counts=Counter();no_regions=0;theme_ids={}
    for row in source:
        fields=row['source_fields'];document=row['document_id']
        for name,index in [('Themes',7),('V2Themes',8),('Locations',9),('V2Locations',10)]:
            raw=fields[index];parts=[] if not raw else raw.split(';')
            if parts and parts[-1]=='':parts.pop()
            raw_counts[name]+=len(parts)
        ids=set(fields[7].strip(';').split(';')) if fields[7] else set()
        ids.update(p.rsplit(',',1)[0] for p in fields[8].strip(';').split(';') if p)
        theme_ids[document]=sorted(ids)
        enhanced=bool(fields[10]);raw=fields[10] if enhanced else fields[9];members=set()
        for token in raw.split(';'):
            if not token:continue
            parts=token.split('#')
            if len(parts)!=(9 if enhanced else 7):raise ValueError('Unexpected malformed real pilot location')
            kind=int(parts[0]);code=parts[2]
            if kind in (1,2,3,4,5) and code in crosswalk:members.add(('country',crosswalk[code]['country_code']))
            if kind in (3,4):
                i=5 if enhanced else 4;lat,lon=map(float,parts[i:i+2])
                if not (-90<=lat<=90 and -180<=lon<=180):raise ValueError('Unexpected invalid real pilot coordinate')
                if lon==180:lon=-180
                if abs(lat)==90:lon=0
                members.add(('cell',h3.latlng_to_cell(lat,lon,4)))
        no_regions+=not members
        expected.update((document,kind,identifier) for kind,identifier in members)
    actual_rows=[json.loads(line) for line in (packet/'article_regions.jsonl').read_text(encoding='utf-8').splitlines()]
    actual={(r['document_id'],r['region_kind'],r['region_id']) for r in actual_rows}
    if expected!=actual or len(actual)!=len(actual_rows):raise ValueError('Independent association set mismatch')
    articles=[json.loads(line) for line in (packet/'articles.jsonl').read_text(encoding='utf-8').splitlines()]
    if {r['document_id']:r['theme_ids'] for r in articles}!=theme_ids:raise ValueError('Independent exact-theme union mismatch')
    grouped=Counter((kind,identifier) for _,kind,identifier in expected)
    coverage=[json.loads(line) for line in (packet/'region_coverage.jsonl').read_text(encoding='utf-8').splitlines()]
    if {(r['region_kind'],r['region_id']):r['region_article_count'] for r in coverage}!=grouped:raise ValueError('Independent region denominator mismatch')
    if not all(r['numerator'] is None and r['denominator'] is None and r['theme_fraction'] is None for r in coverage):raise ValueError('Real pilot incorrectly enabled risk themes')
    return dict(status='B05_INDEPENDENT_RAW_AUDIT_OK',input_articles=len(source),selected_articles=len(articles),
        raw_nested_tokens=dict(raw_counts),article_region_associations=len(expected),region_day_rows=len(grouped),
        countries=len({identifier for kind,identifier in grouped if kind=='country'}),cells=len({identifier for kind,identifier in grouped if kind=='cell'}),
        country_associations=sum(kind=='country' for _,kind,_ in expected),cell_associations=sum(kind=='cell' for _,kind,_ in expected),
        articles_without_regions=no_regions,theme_union_checked=True,duplicate_article_region_pairs=0,
        scope='unique-document 20261128230000 real pilot only; synthetic tests verify version/replay behavior',
        audit_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('packet',type=Path)
    print(json.dumps(audit(parser.parse_args().packet),sort_keys=True))
