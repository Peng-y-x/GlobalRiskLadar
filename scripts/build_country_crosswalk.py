"""Build the proposed FIPS-to-ISO crosswalk offline from a pinned GeoNames file."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path

VERSION = 'grr.country.geonames.20261207.v1.proposed'
RETIRED = {'CS', 'AN'}
NONSTANDARD = {'XK'}


def build(source):
    raw = source.read_bytes()
    rows = [line.split('\t') for line in raw.decode('utf-8').splitlines() if line and not line.startswith('#')]
    mapping, excluded, absent = {}, {}, []
    for row in rows:
        iso, iso3, numeric, fips, name = row[:5]
        if not fips:
            absent.append(dict(country_code=iso, country_name=name.strip(), reason='no_direct_FIPS_code_in_source'))
            continue
        if len(fips)!=2 or not fips.isalpha() or fips!=fips.upper():
            raise ValueError('Unexpected GeoNames FIPS code')
        if fips in mapping or fips in excluded:
            raise ValueError('Ambiguous source-country mapping: '+fips)
        if iso in RETIRED or iso in NONSTANDARD:
            excluded[fips] = dict(source_candidate=iso, country_name=name.strip(),
                reason='retired_ISO_code' if iso in RETIRED else 'nonstandard_ISO_code_requires_owner_review')
        else:
            mapping[fips] = dict(country_code=iso, country_name=name.strip(), iso_alpha3=iso3, iso_numeric=numeric)
    return dict(version=VERSION, status='draft_not_frozen', target='ISO_3166_1_alpha_2',
        source=dict(url='https://download.geonames.org/export/dump/countryInfo.txt',
            table_url='https://www.geonames.org/countries/', retrieved_date='2026-12-07',
            last_modified_http='Mon, 07 Dec 2026 02:51:52 GMT', sha256=hashlib.sha256(raw).hexdigest(),
            attribution='GeoNames (www.geonames.org), countryInfo.txt, snapshot 2026-12-07',
            license='CC BY 4.0',license_url='https://creativecommons.org/licenses/by/4.0/',
            columns=['ISO','ISO3','ISO-Numeric','fips','Country']),
        mappings=dict(sorted(mapping.items())),excluded=dict(sorted(excluded.items())),
        no_direct_fips=sorted(absent,key=lambda r:r['country_code']),
        input_rows=len(rows), mapping_rows=len(mapping), excluded_rows=len(excluded),
        policy=dict(overrides=[],equivalent_fips_aliases='not_applied',iso_identity_fallback=False,
            historical_validity='current snapshot; not a date-effective historical crosswalk',
            exceptional_or_disputed_remapping='none; explicit exceptions require Person 3 review'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--check',action='store_true')
    args=parser.parse_args()
    result=build(args.source)
    if args.check:
        if json.loads(args.output.read_text(encoding='utf-8')) != result:
            raise ValueError('Crosswalk does not match the pinned source')
    else:
        with args.output.open('x',encoding='utf-8') as stream:
            stream.write(json.dumps(result,indent=2,ensure_ascii=False)+'\n')
    print(json.dumps({key:result[key] for key in ('version','mapping_rows','excluded_rows','input_rows')},sort_keys=True))


if __name__=='__main__':
    main()
