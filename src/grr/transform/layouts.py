"""Ordered GDELT Events 2.0, Mentions 2.0 and GKG 2.1 source layouts.

Sources and checksums: docs/parsing-scoring/SOURCE_LAYOUTS.md.
Nested GKG fields remain strings here, except for the seven tone components.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Field:
    name: str
    kind: str = 'string'
    required: bool = False
    minimum: float | int | None = None
    maximum: float | int | None = None
    pattern: str | None = None
    sentinel: str | None = None


MAX_INT64 = 2**63 - 1
EVENTS = [Field('GLOBALEVENTID', 'id', True), Field('SQLDATE', 'date', True),
          Field('MonthYear', 'month'), Field('Year', 'int', minimum=1, maximum=9999),
          Field('FractionDate', 'float', minimum=0, maximum=10000)]
for actor in ('Actor1', 'Actor2'):
    EVENTS += [Field(actor + suffix) for suffix in
               ('Code', 'Name', 'CountryCode', 'KnownGroupCode', 'EthnicCode',
                'Religion1Code', 'Religion2Code', 'Type1Code', 'Type2Code', 'Type3Code')]
EVENTS += [Field('IsRootEvent', 'int', minimum=0, maximum=1),
           Field('EventCode', pattern=r'[0-9]{2,4}'),
           Field('EventBaseCode', pattern=r'[0-9]{2,3}'),
           Field('EventRootCode', pattern=r'[0-9]{2}'),
           Field('QuadClass', 'int', minimum=1, maximum=4),
           Field('GoldsteinScale', 'float', minimum=-10, maximum=10),
           Field('NumMentions', 'int', minimum=0), Field('NumSources', 'int', minimum=0),
           Field('NumArticles', 'int', minimum=0), Field('AvgTone', 'float', minimum=-100, maximum=100)]
for prefix in ('Actor1Geo', 'Actor2Geo', 'ActionGeo'):
    EVENTS += [Field(prefix + '_Type', 'int', minimum=0, maximum=5),
               *[Field(prefix + '_' + name) for name in ('FullName', 'CountryCode', 'ADM1Code', 'ADM2Code')],
               Field(prefix + '_Lat', 'float', minimum=-90, maximum=90),
               Field(prefix + '_Long', 'float', minimum=-180, maximum=180),
               Field(prefix + '_FeatureID')]
EVENTS += [Field('DATEADDED', 'timestamp', True), Field('SOURCEURL')]

MENTIONS = [Field('GLOBALEVENTID', 'id', True), Field('EventTimeDate', 'timestamp', True),
            Field('MentionTimeDate', 'timestamp', True), Field('MentionType', 'int', True, 1, 6),
            Field('MentionSourceName'), Field('MentionIdentifier', required=True),
            Field('SentenceID', 'int', minimum=1),
            *[Field(name, 'int', minimum=0, sentinel='-1') for name in
              ('Actor1CharOffset', 'Actor2CharOffset', 'ActionCharOffset')],
            Field('InRawText', 'int', minimum=0, maximum=1),
            Field('Confidence', 'int', minimum=10, maximum=100),
            Field('MentionDocLen', 'int', minimum=0),
            Field('MentionDocTone', 'float', minimum=-100, maximum=100),
            Field('MentionDocTranslationInfo'), Field('Extras')]

GKG = [Field('GKGRECORDID', 'gkg_id', True), Field('DATE', 'timestamp', True, sentinel='0'),
       Field('SourceCollectionIdentifier', 'int', True, 1, 6), Field('SourceCommonName'),
       Field('DocumentIdentifier', required=True), Field('Counts'), Field('V2Counts'),
       Field('Themes'), Field('V2Themes'), Field('Locations'), Field('V2Locations'),
       Field('Persons'), Field('V2Persons'), Field('Organizations'), Field('V2Organizations'),
       Field('V2Tone', 'tone_vector'), Field('Dates'), Field('GCAM'), Field('SharingImage'),
       Field('RelatedImages'), Field('SocialImageEmbeds'), Field('SocialVideoEmbeds'),
       Field('Quotations'), Field('AllNames'), Field('Amounts'), Field('TranslationInfo'), Field('Extras')]

LAYOUTS = {'events': tuple(EVENTS), 'mentions': tuple(MENTIONS), 'gkg': tuple(GKG)}
WIDTHS = {'events': 61, 'mentions': 16, 'gkg': 27}
assert all(len(LAYOUTS[k]) == WIDTHS[k] for k in WIDTHS)
