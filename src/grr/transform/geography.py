"""B03 ActionGeo-only normalization. Pure transforms over draft pinned resources."""
from collections import Counter
from copy import deepcopy
import json
import math
from pathlib import Path
import re

from .as_of import POLICY as AS_OF_POLICY, VERSION as AS_OF_VERSION, digest, resolve_region_documents
from .parser import identity

VERSION = 'grr.geo.v1.b03.proposed'
ROOT = Path(__file__).resolve().parents[3]
RULES = dict(event_location='ActionGeo_only_no_actor_fallback',
    country_mapping='direct_pinned_FIPS_to_ISO_no_identity_or_alias_fallback',
    missing_feature_id='diagnostic_only_for_valid_local_coordinates',
    broad_centroids='country_only_no_H3',unknown_country='retain; allow_independent_valid_local_H3',
    zero_coordinates='valid',out_of_range='invalid_no_wrapping_or_clamping',
    antimeridian='+180_normalizes_to_-180',pole_longitude='zero_at_exact_poles',
    h3_call_order='latitude_longitude_degrees',geojson_order='longitude_latitude',
    country_assignment='mapped_country_and_ActionGeo_type_1_to_5')


def load_resources(root=ROOT):
    folder=Path(root)/'configs/geo'
    policy=json.loads((folder/'geography.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(policy)!=(folder/'geography.v1.proposed.sha256').read_text().strip():
        raise ValueError('Geography policy digest mismatch')
    if (policy['version']!=VERSION or policy['h3_resolution']!=4 or policy['eligible_action_geo_types']!=[3,4]
        or policy['rules']!=RULES or policy['h3_python_version']!='4.5.1' or policy['h3_c_version']!='4.5.0'):
        raise ValueError('Unsupported geography policy; review/version changes first')
    crosswalk=json.loads((folder/'fips-to-iso.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(crosswalk)!=policy['country_crosswalk_sha256'] or crosswalk['version']!=policy['country_crosswalk_version']:
        raise ValueError('Country crosswalk digest/version mismatch')
    import hashlib
    source=folder/'sources/geonames-countryInfo-20261207.txt'
    if hashlib.sha256(source.read_bytes()).hexdigest()!=crosswalk['source']['sha256']:
        raise ValueError('Pinned GeoNames source digest mismatch')
    methodology=json.loads((Path(root)/'configs/model/methodology.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(methodology)!=policy['input_methodology_sha256'] or methodology['geography']['h3_resolution_proposal']!=4:
        raise ValueError('B03 policy does not match the proposed P02 configuration')
    try:
        import h3
    except ImportError as exc:
        raise RuntimeError('Install requirements-geo.txt in the project environment') from exc
    if h3.versions()!={'python':policy['h3_python_version'],'c':policy['h3_c_version']}:
        raise ValueError('H3 runtime versions differ from the pinned geography policy')
    return policy,crosswalk


def country_lookup(code, crosswalk):
    if code is None or code=='':
        return None,'missing_country'
    if not isinstance(code,str) or re.fullmatch('[A-Z]{2}',code) is None:
        return None,'invalid_country_code'
    if code in crosswalk['excluded']:
        return None,crosswalk['excluded'][code]['reason']
    entry=crosswalk['mappings'].get(code)
    return (entry['country_code'],'mapped') if entry else (None,'unmapped_country_code')


def _coordinates(row):
    lat,lon=row['latitude'],row['longitude']
    invalid_source=any(reason not in ('missing_optional','source_missing_sentinel')
        for name in ('ActionGeo_Lat','ActionGeo_Long') for reason in row['field_reasons'].get(name,[]))
    invalid_value=any(value is not None and (type(value) not in (int,float) or not math.isfinite(value)) for value in (lat,lon))
    if invalid_source or invalid_value:
        return None,None,'invalid_coordinates'
    if (lat is not None and not -90<=lat<=90) or (lon is not None and not -180<=lon<=180):
        return None,None,'invalid_coordinates'
    if lat is None or lon is None:
        return None,None,'missing_coordinates'
    lat,lon=float(lat),float(lon)
    if lon==180:
        lon=-180.0
    if abs(lat)==90:
        lon=0.0
    return lat,lon,'valid_coordinates'


def _finite_or_none(value):
    return value if type(value) in (int,float) and math.isfinite(value) else None


def normalize_event(row, policy, crosswalk):
    """Return an additive geography record, preserving the original typed input."""
    if row['feed']!='events' or row['schema_version']!='grr.events.v1.proposed':
        raise ValueError('B03 expects an accepted B01 Event')
    if row['config_sha256']!=policy['input_methodology_sha256']:
        raise ValueError('Input methodology hash differs from B03 policy')
    if identity(row['file_id'],row['archive_member'],row['line_no'])!=row['record_id']:
        raise ValueError('Source event identity mismatch')
    # Check redundant B01 ActionGeo projections, never infer from actor fields.
    values=row['source_values']
    for target,source in (('source_country_code','ActionGeo_CountryCode'),('action_geo_type','ActionGeo_Type'),
                          ('latitude','ActionGeo_Lat'),('longitude','ActionGeo_Long')):
        a,b=row[target],values[source]
        if a!=b and not (type(a) is float and type(b) is float and math.isnan(a) and math.isnan(b)):
            raise ValueError('B01 ActionGeo projection mismatch: '+target)
    country,country_status=country_lookup(row['source_country_code'],crosswalk)
    geo_type=row['action_geo_type']
    if type(geo_type) is not int or geo_type not in range(6):
        precision='invalid_action_geo_type'
    else:
        precision='missing_location' if geo_type==0 else 'local' if geo_type in (3,4) else 'broad'
    latitude,longitude,coordinate_status=_coordinates(row)
    feature=values['ActionGeo_FeatureID']
    reasons=[]
    country_eligible=country is not None and precision in ('local','broad')
    if country_status!='mapped':
        reasons.append(country_status)
    if precision!='local':
        reasons.append('broad_centroid_no_cell' if precision=='broad' else precision)
    if coordinate_status!='valid_coordinates':
        reasons.append(coordinate_status)
    if not feature:
        reasons.append('missing_feature_id')
    cell=None
    if precision=='local' and coordinate_status=='valid_coordinates':
        import h3
        if h3.versions()!={'python':policy['h3_python_version'],'c':policy['h3_c_version']}:
            raise ValueError('Unpinned H3 runtime')
        cell=h3.latlng_to_cell(latitude,longitude,policy['h3_resolution'])
        if not isinstance(cell,str) or not h3.is_valid_cell(cell) or h3.get_resolution(cell)!=policy['h3_resolution']:
            raise ValueError('H3 failed to return a valid string cell at the pinned resolution')
    # Primary statuses are exclusive; coordinate/country diagnostics can overlap.
    status=('missing_location' if precision in ('missing_location','invalid_action_geo_type') else
            'unknown_country' if country is None else
            'cell_eligible' if cell else
            'invalid_coordinates' if precision=='local' and coordinate_status=='invalid_coordinates' else 'country_only')
    observation_id=identity(AS_OF_VERSION,'events',[row['record_id'],row['input_release_id'],row['parser_version']])
    return dict(schema_version='grr.event_geography.v1.proposed',
        geo_record_id=identity(VERSION,observation_id,digest(policy)),observation_id=observation_id,
        event_id=row['event_id'],event_key='gdelt:event:'+row['event_id'],record_id=row['record_id'],
        payload_sha256=row['payload_sha256'],input_release_id=row['input_release_id'],
        input_delta_version=row['input_delta_version'],parser_version=row['parser_version'],
        config_sha256=row['config_sha256'],data_mode=row['data_mode'],available_at=row['available_at'],
        source_country_code=row['source_country_code'],country_code=country,country_status=country_status,
        country_eligible=country_eligible,country_crosswalk_version=crosswalk['version'],
        action_geo_type=geo_type if type(geo_type) is int and geo_type in range(6) else None,
        precision_status=precision,source_feature_id=feature,
        feature_id_status='present' if feature else 'missing',
        input_latitude=_finite_or_none(row['latitude']),input_longitude=_finite_or_none(row['longitude']),
        latitude=latitude,longitude=longitude,coordinate_status=coordinate_status,
        h3_cell=cell,h3_resolution=policy['h3_resolution'],h3_python_version=policy['h3_python_version'],
        h3_c_version=policy['h3_c_version'],geo_version=VERSION,geo_config_sha256=digest(policy),
        geo_status=status,geo_reasons=sorted(reasons),
        point_geojson=dict(type='Point',coordinates=[longitude,latitude]) if cell else None)


def normalize_snapshot(snapshot, policy, crosswalk):
    if snapshot['context']['version']!=AS_OF_VERSION or snapshot['context']['policy_sha256']!=digest(AS_OF_POLICY):
        raise ValueError('Expected the supported B02 snapshot')
    observation_index={r['observation_id']:r for r in snapshot['event_observations']}
    if len(observation_index)!=len(snapshot['event_observations']):
        raise ValueError('Duplicate input event observation')
    geography,assignments=[],[]
    for selected in snapshot['events']:
        observation=observation_index[selected['observation_id']]
        if selected['event_key']!=observation['event_key'] or selected['record_id']!=observation['record_id']:
            raise ValueError('Selected B02 event does not match its source observation')
        row=normalize_event(observation['typed_record'],policy,crosswalk)
        if row['observation_id']!=selected['observation_id']:
            raise ValueError('B02/B03 source version identity mismatch')
        geography.append(row)
        regions=[]
        if row['country_eligible']:
            regions.append(('country',row['country_code']))
        if row['h3_cell']:
            regions.append(('cell',row['h3_cell']))
        for kind,identifier in regions:
            assignments.append(dict(event_key=row['event_key'],event_id=row['event_id'],
                observation_id=row['observation_id'],geo_record_id=row['geo_record_id'],
                region_kind=kind,region_id=identifier,region_key=kind+':'+identifier))
    geography.sort(key=lambda r:r['event_key'])
    assignments.sort(key=lambda r:(r['region_kind'],r['region_id'],r['event_key']))
    if len({r['event_key'] for r in geography})!=len(geography):
        raise ValueError('B03 requires one selected observation per event')
    documents=resolve_region_documents(snapshot['event_documents'],assignments)
    context=dict(version=VERSION,policy_status=policy['status'],input_b02_snapshot_id=snapshot['snapshot_id'],
        geo_config_sha256=digest(policy),country_crosswalk_version=crosswalk['version'],
        country_crosswalk_sha256=digest(crosswalk),h3_resolution=policy['h3_resolution'],
        h3_python_version=policy['h3_python_version'],h3_c_version=policy['h3_c_version'],
        as_of=deepcopy(snapshot['context']),person3_shared_site_check='pending')
    counts=dict(selected_events=len(geography),geography_rows=len(geography),
        primary_status_counts=dict(sorted(Counter(r['geo_status'] for r in geography).items())),
        country_assignments=sum(r['region_kind']=='country' for r in assignments),
        cell_assignments=sum(r['region_kind']=='cell' for r in assignments),
        distinct_countries=len({r['region_id'] for r in assignments if r['region_kind']=='country'}),
        distinct_cells=len({r['region_id'] for r in assignments if r['region_kind']=='cell'}),
        region_document_rows=len(documents),
        unmapped_source_codes=dict(sorted(Counter(str(r['source_country_code']) for r in geography
            if r['country_status'] not in ('mapped','missing_country')).items())),
        overlapping_diagnostics=dict(missing_country=sum(r['country_status']=='missing_country' for r in geography),
            unknown_country=sum(r['country_code'] is None for r in geography),
            invalid_coordinates=sum(r['coordinate_status']=='invalid_coordinates' for r in geography),
            missing_coordinates=sum(r['coordinate_status']=='missing_coordinates' for r in geography),
            missing_feature_id=sum(r['feature_id_status']=='missing' for r in geography)))
    assert sum(counts['primary_status_counts'].values())==len(geography)
    result=dict(context=context,geography=geography,event_regions=assignments,region_documents=documents,counts=counts)
    result['snapshot_id']=digest(result)
    return result
