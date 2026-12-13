"""B05 bounded GKG article versions and distinct region associations (draft)."""
from collections import Counter,defaultdict
from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path
import re

from .as_of import VERSION as SOURCE_VERSION,canonical,digest,instant,utc
from .geography import load_resources as geography_resources,country_lookup,_coordinates
from .layouts import LAYOUTS
from .parser import identity,parse_value,InvalidField
from .silver_prepare import collapse_sources

VERSION='grr.gkg.v1.b05.proposed'
ROOT=Path(__file__).resolve().parents[3]
INDEX={field.name:i for i,field in enumerate(LAYOUTS['gkg'])}
RULES=dict(themes='union_valid_V1_and_V2_exact_identifiers; no_theme_location_cross_product',
    locations='prefer_nonempty_V2; V1_fallback_only_if_V2_absent',
    malformed_location='retain_token_diagnostics; valid_country_can_survive_bad_coordinates_or_offset',
    source_selection='latest_eligible_available_at_then_record_id_then_observation_id_before_window_filter',
    document_identity='collection_plus_exact_identifier',region_kind='country_or_cell',
    dictionary_not_frozen='null_match_numerator_denominator_fraction; retain_region_article_coverage',
    malformed_themes='no_theme_feature_eligibility; do_not_drop_geography',
    malformed_theme_offset='retain_valid_identifier; offset_diagnostic_does_not_change_article_membership',
    empty_themes='valid_empty_theme_set',tone='independent_seven_component_parser; null_with_reason')


def load_resources(root=ROOT):
    folder=Path(root)/'configs/gkg'
    policy=json.loads((folder/'gkg.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(policy)!=(folder/'gkg.v1.proposed.sha256').read_text().strip() or policy['version']!=VERSION or policy['rules']!=RULES:
        raise ValueError('Unsupported GKG policy/digest')
    dictionary=json.loads((folder/'theme_dictionary.v1.proposed.json').read_text(encoding='utf-8'))
    if digest(dictionary)!=policy['theme_dictionary_sha256'] or dictionary['status']!='pending_owner_approval' or dictionary['approved_theme_ids']:
        raise ValueError('Real theme selection requires reviewed configuration/version changes')
    source=folder/'sources/LOOKUP-GKGTHEMES-20261207.TXT'
    if hashlib.sha256(source.read_bytes()).hexdigest()!=dictionary['source_catalog_sha256']:
        raise ValueError('Pinned GDELT theme source changed')
    catalog=set()
    for line in source.read_text(encoding='utf-8').splitlines():
        fields=line.split('\t')
        if len(fields)!=2 or not fields[0] or not fields[1].isdigit():raise ValueError('Invalid theme lookup source')
        catalog.add(fields[0])
    if not set(item['id'] for item in dictionary['candidates']).issubset(catalog):raise ValueError('Proposed theme absent from pinned source')
    geo,crosswalk=geography_resources(root)
    if digest(geo)!=policy['geo_config_sha256']:raise ValueError('GKG geography version mismatch')
    return policy,dictionary,catalog,geo,crosswalk


def tokens(raw):
    if raw is None or raw=='':return []
    values=raw.split(';')
    if values[-1]=='':values.pop()
    return values


def theme_identifier(value):
    return bool(value) and not any(char.isspace() or ord(char)<32 or char in ',;#' for char in value)


def offset(value):
    return int(value) if re.fullmatch(r'[0-9]+',value or '') and int(value)<=2**63-1 else None


def parse_themes(values,catalog,observation_id):
    mentions,errors=[],[]
    counts={}
    for field in ('Themes','V2Themes'):
        parts=tokens(values[field]);counts[field]=len(parts)
        for index,raw in enumerate(parts):
            identifier=raw;position=None;reason=None
            if field=='V2Themes':
                split=raw.rsplit(',',1)
                if len(split)!=2:reason='enhanced_theme_field_width'
                else:
                    identifier=split[0];position=offset(split[1])
                    if position is None:reason='invalid_theme_offset'
            if not theme_identifier(identifier):reason='invalid_theme_identifier'
            if reason:
                errors.append(dict(field=field,token_index=index,raw_token=raw,reason=reason))
                if reason!='invalid_theme_offset':continue
            mentions.append(dict(token_id=identity(observation_id,field,index,raw),field=field,token_index=index,
                raw_token=raw,theme_id=identifier,character_offset=position,in_pinned_catalog=identifier in catalog))
    ids=sorted({item['theme_id'] for item in mentions})
    return dict(theme_ids=ids,theme_mentions=mentions,diagnostics=errors,raw_token_counts=counts,
                unknown_catalog_ids=sorted(set(ids)-catalog),theme_quality='malformed' if any(e['reason']!='invalid_theme_offset' for e in errors) else 'empty' if not ids else 'parsed')


def parse_locations(values,observation_id,geo,crosswalk):
    locations,errors=[],[]
    counts={}
    preferred='V2Locations' if values['V2Locations'] not in (None,'') else 'Locations'
    for field in ('Locations','V2Locations'):
        parts=tokens(values[field]);counts[field]=len(parts)
        for index,raw in enumerate(parts):
            parts=raw.split('#');width=9 if field=='V2Locations' else 7
            if len(parts)!=width:
                errors.append(dict(field=field,token_index=index,raw_token=raw,reason='location_field_width'));continue
            kind=offset(parts[0]);reasons=[]
            if kind is None or kind not in range(6):kind=None;reasons.append('invalid_location_type')
            lat_index=5 if field=='V2Locations' else 4
            parsed=[];field_reasons={}
            for name,value in zip(('ActionGeo_Lat','ActionGeo_Long'),parts[lat_index:lat_index+2]):
                try:
                    number=None if value=='' else float(value)
                    if number is not None and not math.isfinite(number):raise ValueError('nonfinite')
                except ValueError:
                    number=None;field_reasons[name]=['invalid_nested_coordinate']
                parsed.append(number)
            latitude,longitude,coordinate_status=_coordinates(dict(latitude=parsed[0],longitude=parsed[1],field_reasons=field_reasons))
            country,status=country_lookup(parts[2] or None,crosswalk)
            position=offset(parts[8]) if field=='V2Locations' else None
            if field=='V2Locations' and position is None:reasons.append('invalid_location_offset')
            if status!='mapped':reasons.append(status)
            if coordinate_status!='valid_coordinates':reasons.append(coordinate_status)
            feature=parts[lat_index+2] or None
            if feature is None:reasons.append('missing_feature_id')
            cell=None
            if kind in (3,4) and coordinate_status=='valid_coordinates':
                import h3
                cell=h3.latlng_to_cell(latitude,longitude,geo['h3_resolution'])
                if not h3.is_valid_cell(cell) or h3.get_resolution(cell)!=geo['h3_resolution']:raise ValueError('Invalid pinned H3 result')
            if kind in (1,2,5):reasons.append('broad_centroid_no_cell')
            regions=[]
            if country is not None and kind in (1,2,3,4,5):regions.append(dict(region_kind='country',region_id=country,region_key='country:'+country))
            if cell is not None:regions.append(dict(region_kind='cell',region_id=cell,region_key='cell:'+cell))
            locations.append(dict(token_id=identity(observation_id,field,index,raw),field=field,token_index=index,raw_token=raw,
                location_type=kind,full_name=parts[1],source_country_code=parts[2] or None,country_code=country,country_status=status,
                adm1_code=parts[3] or None,adm2_code=parts[4] or None if field=='V2Locations' else None,
                latitude=latitude,longitude=longitude,feature_id=feature,character_offset=position,
                coordinate_status=coordinate_status,h3_cell=cell,preferred_source=field==preferred,
                regions=regions,quality_reasons=sorted(set(reasons))))
    chosen=[item for item in locations if item['preferred_source']]
    return dict(locations=locations,diagnostics=errors,raw_token_counts=counts,preferred_field=preferred,
                preferred_token_count=counts[preferred],usable_preferred_tokens=sum(bool(item['regions']) for item in chosen))


def parse_article(row,observation_id,catalog,geo,crosswalk):
    fields=row['source_fields'];values=row['source_values']
    for field in ('Themes','V2Themes','Locations','V2Locations'):
        if fields[INDEX[field]]!=(values[field] or ''):raise ValueError('GKG nested source projection mismatch: '+field)
    themes=parse_themes(values,catalog,observation_id)
    places=parse_locations(values,observation_id,geo,crosswalk)
    try:
        tone=parse_value(LAYOUTS['gkg'][INDEX['V2Tone']],fields[INDEX['V2Tone']]);tone_reason=None
    except InvalidField as exc:tone=None;tone_reason=exc.rule
    if tone!=values['V2Tone']:raise ValueError('GKG tone source projection mismatch')
    return dict(themes=themes,locations=places,tone_vector=tone,tone=tone['tone'] if tone else None,tone_reason=tone_reason)


def rank(row):return instant(row['available_at']),row['record_id'],row['observation_id']


def build_snapshot(records,*,start,end,cutoff,data_mode,resources,dictionary_override=None):
    policy,dictionary,catalog,geo,crosswalk=resources
    dictionary=deepcopy(dictionary_override or dictionary)
    if dictionary['source_catalog_sha256']!=resources[1]['source_catalog_sha256']:
        raise ValueError('Dictionary catalog differs from pinned source')
    if dictionary['status']=='fixture_only':
        if data_mode!='fixture':raise ValueError('Fixture theme approval cannot be used on real/replay data')
        if dictionary.get('purpose')!='synthetic_validation_only' or dictionary['version']!='grr.gkg.theme_dictionary.fixture.v1':
            raise ValueError('Fixture dictionary must be explicitly synthetic')
        if not dictionary['approved_theme_ids'] or not set(dictionary['approved_theme_ids']).issubset(catalog):raise ValueError('Invalid fixture dictionary')
    elif dictionary['status']!='pending_owner_approval' or dictionary['approved_theme_ids']:
        raise ValueError('Unsupported/unreviewed real theme dictionary')
    elif dictionary!=resources[1]:raise ValueError('Real dictionary differs from reviewed resource bundle')
    a,b,c=map(instant,(start,end,cutoff))
    if a>=b or data_mode not in ('fixture','real','replay'):raise ValueError('Invalid window/mode')
    eligible=[];input_rows=0;future_rows=0
    for row in records:
        input_rows+=1
        if instant(row['available_at'])>c:future_rows+=1;continue
        if row['feed']!='gkg' or row['schema_version']!='grr.gkg_articles.v1.proposed' or row['data_mode']!=data_mode:
            raise ValueError('Expected accepted B01 GKG observations in one mode')
        if row['config_sha256']!=geo['input_methodology_sha256']:raise ValueError('GKG methodology hash mismatch')
        if identity(row['source_collection'],row['source_document_id'])!=row['document_id']:raise ValueError('GKG document identity mismatch')
        eligible.append(row)
    groups=collapse_sources(eligible)
    observations=[]
    for group in groups:
        row=group['row'];key=[row['record_id'],row['input_release_id'],row['parser_version']]
        obs_id=identity(SOURCE_VERSION,'gkg',key)
        observations.append(dict(observation_id=obs_id,source_version_key=key,record_id=row['record_id'],
            document_id=row['document_id'],source_collection=row['source_collection'],source_document_id=row['source_document_id'],
            available_at=utc(instant(row['available_at'])),source_record=row,source_references=group['references'],
            replay_count=group['replay_count'],parsed=parse_article(row,obs_id,catalog,geo,crosswalk)))
    observations.sort(key=lambda row:row['observation_id'])
    by_doc=defaultdict(list)
    for row in observations:by_doc[row['document_id']].append(row)
    winners=[max(rows,key=rank) for rows in by_doc.values()]
    winners=sorted((row for row in winners if a<=instant(row['available_at'])<b),key=lambda row:row['document_id'])
    articles=[];associations=[]
    approved=set(dictionary['approved_theme_ids'])
    evaluable=dictionary['status']=='fixture_only'
    for row in winners:
        parsed=row['parsed'];themes=parsed['themes'];places=parsed['locations']
        ready=evaluable and themes['theme_quality']!='malformed'
        matches=sorted(set(themes['theme_ids'])&approved) if ready else []
        match=bool(matches) if ready else None
        theme_status='evaluated' if ready else 'pending_dictionary_approval' if not evaluable else 'malformed_themes'
        reasons=[]
        if theme_status!='evaluated':reasons.append(theme_status)
        if parsed['tone_reason']:reasons.append('tone:'+parsed['tone_reason'])
        if places['usable_preferred_tokens']==0:reasons.append('no_usable_preferred_locations')
        if themes['unknown_catalog_ids']:reasons.append('theme_ids_absent_from_pinned_lookup')
        article=dict(document_id=row['document_id'],observation_id=row['observation_id'],record_id=row['record_id'],
            source_collection=row['source_collection'],source_document_id=row['source_document_id'],available_at=row['available_at'],
            theme_ids=themes['theme_ids'],theme_quality=themes['theme_quality'],theme_evaluation_status=theme_status,
            approved_theme_match=match,matched_theme_ids=matches,tone=parsed['tone'],
            preferred_location_field=places['preferred_field'],quality_reasons=sorted(reasons))
        articles.append(article)
        memberships=defaultdict(list)
        for location in places['locations']:
            if location['preferred_source']:
                for region in location['regions']:memberships[(region['region_kind'],region['region_id'])].append(location)
        for (kind,identifier),locations in sorted(memberships.items()):
            associations.append(dict(schema_version='grr.gkg_article_region.v2.proposed',
                association_id=identity(VERSION,row['document_id'],row['observation_id'],kind,identifier,digest(geo),digest(dictionary)),
                document_id=row['document_id'],observation_id=row['observation_id'],source_record_id=row['record_id'],
                region_kind=kind,region_id=identifier,region_key=kind+':'+identifier,available_at=row['available_at'],
                feature_day=instant(row['available_at']).date().isoformat(),as_of_cutoff=utc(c),
                geo_version=geo['version'],geo_config_sha256=digest(geo),theme_dictionary_sha256=digest(dictionary),
                theme_dictionary_status=dictionary['status'],theme_evaluation_status=theme_status,approved_theme_match=match,
                matched_theme_ids=matches,location_token_ids=sorted(item['token_id'] for item in locations),
                quality_reasons=sorted(set(reasons+[reason for item in locations for reason in item['quality_reasons']]))))
    coverage=[];by_region=defaultdict(list)
    for row in associations:by_region[(row['region_kind'],row['region_id'],row['feature_day'])].append(row)
    for (kind,identifier,day),rows in sorted(by_region.items()):
        usable=[row for row in rows if row['approved_theme_match'] is not None]
        numerator=sum(row['approved_theme_match'] for row in usable) if evaluable else None
        denominator=len(usable) if evaluable else None
        if numerator is not None and not 0<=numerator<=denominator:raise ValueError('GKG numerator/denominator invariant failed')
        coverage.append(dict(region_kind=kind,region_id=identifier,region_key=kind+':'+identifier,feature_day=day,
            region_article_count=len(rows),theme_evaluable_count=len(usable),numerator=numerator,denominator=denominator,
            theme_fraction=numerator/denominator if denominator else None,
            status='pending_dictionary_approval' if not evaluable else 'eligible' if denominator else 'no_evaluable_themes'))
    if len({(row['document_id'],row['region_kind'],row['region_id']) for row in associations})!=len(associations):
        raise ValueError('Repeated article/region association')
    selected_raw=Counter();selected_preferred=0
    for row in winners:
        selected_raw.update(row['parsed']['themes']['raw_token_counts']);selected_raw.update(row['parsed']['locations']['raw_token_counts'])
        selected_preferred+=row['parsed']['locations']['preferred_token_count']
    diagnostics=Counter();location_coverage=Counter()
    raw=Counter();preferred=0
    for row in observations:
        parsed=row['parsed']
        raw.update(parsed['themes']['raw_token_counts']);raw.update(parsed['locations']['raw_token_counts'])
        preferred+=parsed['locations']['preferred_token_count']
        for error in parsed['themes']['diagnostics']+parsed['locations']['diagnostics']:diagnostics[error['field']+':'+error['reason']]+=1
        for place in parsed['locations']['locations']:
            for reason in place['quality_reasons']:diagnostics[place['field']+':'+reason]+=1
            if place['preferred_source']:
                location_coverage['preferred_parsed_tokens']+=1
                location_coverage['country_mapped' if place['country_code'] else 'country_unresolved']+=1
                location_coverage['local_cell' if place['h3_cell'] else 'broad_country_only' if place['location_type'] in (1,2,5) and place['regions'] else 'other_without_cell']+=1
        if parsed['tone_reason']:diagnostics['V2Tone:'+parsed['tone_reason']]+=1
    context=dict(version=VERSION,data_mode=data_mode,input_methodology_sha256=geo['input_methodology_sha256'],
        start=utc(a),end=utc(b),cutoff=utc(c),gkg_policy_sha256=digest(policy),geo_config_sha256=digest(geo),
        theme_dictionary_sha256=digest(dictionary),theme_dictionary_status=dictionary['status'],
        source_catalog_sha256=dictionary['source_catalog_sha256'],scoring_enabled=False)
    analytics=dict(articles=articles,article_regions=associations,region_coverage=coverage)
    return dict(context=context,snapshot_id=digest(dict(context=context,**analytics)),article_observations=observations,**analytics,
        counts=dict(input_rows=input_rows,after_cutoff_rows=future_rows,eligible_rows=len(eligible),
            source_replay_rows=sum(row['replay_count'] for row in groups),source_versions=len(observations),
            distinct_eligible_documents=len(by_doc),selected_articles=len(articles),article_region_associations=len(associations),
            region_day_rows=len(coverage),selected_articles_without_regions=len(articles)-len({row['document_id'] for row in associations}),
            raw_nested_tokens=dict(raw),preferred_location_tokens=preferred,
            selected_raw_nested_tokens=dict(selected_raw),selected_preferred_location_tokens=selected_preferred,
            association_rows_per_selected_article=len(associations)/len(articles) if articles else None,
            association_rows_per_preferred_location_token=len(associations)/selected_preferred if selected_preferred else None,
            preferred_location_coverage=dict(sorted(location_coverage.items())),
            overlapping_nested_diagnostics=dict(sorted(diagnostics.items()))))
