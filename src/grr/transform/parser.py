"""B01 parser: byte-safe input, explicit types, provenance, and record rejection.

Uses Python standard library only. No deduplication, country conversion, H3,
article-region expansion, features, or scores are performed here.
"""
import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone

from .layouts import Field, LAYOUTS, MAX_INT64, WIDTHS

PARSER_VERSION = 'grr.parser.v1.b01'
SCHEMAS = {'events': 'events', 'mentions': 'mentions', 'gkg': 'gkg_articles'}


def identity(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')).hexdigest()


def iso_utc(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError('UTC offset required')
    return parsed.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


class InvalidField(ValueError):
    def __init__(self, rule):
        super().__init__(rule)
        self.rule = rule


class ProvenanceError(ValueError):
    """Stop a run with untrustworthy source context; do not invent valid keys."""


@dataclass(frozen=True)
class SourceRecord:
    feed: str
    file_id: str
    record_id: str
    archive_member: str
    line_no: int
    available_utc: str
    canonical_url: str
    manifest_md5: str
    payload_sha256: str
    raw_payload: bytes
    raw_pointer: str
    input_release_id: str
    input_delta_version: int | None = None
    input_format: str = 'verified_archive'

    def validate(self):
        if self.feed not in LAYOUTS:
            raise ProvenanceError('unsupported_feed')
        if not isinstance(self.raw_payload, bytes):
            raise ProvenanceError('payload_must_be_bytes')
        if not re.fullmatch(r'[0-9a-f]{32}', self.manifest_md5):
            raise ProvenanceError('invalid_manifest_md5')
        if self.file_id != identity(self.feed, self.canonical_url, self.manifest_md5):
            raise ProvenanceError('file_identity_mismatch')
        if type(self.line_no) is not int or self.line_no < 1:
            raise ProvenanceError('invalid_line_number')
        if self.record_id != identity(self.file_id, self.archive_member, self.line_no):
            raise ProvenanceError('record_identity_mismatch')
        if hashlib.sha256(self.raw_payload).hexdigest() != self.payload_sha256:
            raise ProvenanceError('payload_hash_mismatch')
        if not all(isinstance(x, str) and x for x in (self.archive_member, self.raw_pointer, self.input_release_id)):
            raise ProvenanceError('missing_source_context')
        if self.input_format not in ('verified_archive', 'source_fixture', 'bronze_jsonl', 'bronze_delta'):
            raise ProvenanceError('unsupported_input_format')
        if self.input_delta_version is not None and (type(self.input_delta_version) is not int or self.input_delta_version < 0):
            raise ProvenanceError('invalid_delta_version')
        if self.input_format in ('bronze_jsonl', 'bronze_delta') and self.input_delta_version is None:
            raise ProvenanceError('bronze_delta_version_required')
        try:
            iso_utc(self.available_utc)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ProvenanceError('invalid_bronze_availability') from exc


@dataclass(frozen=True)
class Outcome:
    accepted: bool
    row: dict


def record_body(payload):
    for ending in (b'\r\n', b'\n', b'\r'):
        if payload.endswith(ending):
            return payload[:-len(ending)]
    return payload


def parse_value(field, raw):
    if field.sentinel is not None and raw == field.sentinel:
        raise InvalidField('source_missing_sentinel')
    if raw == '':
        raise InvalidField('missing_required' if field.required else 'missing_optional')
    if field.kind in ('string', 'id', 'gkg_id'):
        if field.kind == 'id' and (not re.fullmatch(r'[0-9]+', raw) or len(raw) > 19 or int(raw) > MAX_INT64):
            raise InvalidField('invalid_int64_identifier')
        if field.kind == 'gkg_id':
            if not re.fullmatch(r'[0-9]{14}-T?[0-9]+', raw):
                raise InvalidField('invalid_gkg_identifier')
            parse_value(Field('GKGRECORDID_prefix', 'timestamp'), raw.split('-')[0])
        if field.pattern and not re.fullmatch(field.pattern, raw):
            raise InvalidField('invalid_code')
        return raw
    if field.kind in ('timestamp', 'date', 'month'):
        width, fmt = {'timestamp': (14, '%Y%m%d%H%M%S'), 'date': (8, '%Y%m%d'), 'month': (6, '%Y%m')}[field.kind]
        if not re.fullmatch(r'[0-9]{' + str(width) + '}', raw):
            raise InvalidField('invalid_' + field.kind)
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
        except ValueError as exc:
            raise InvalidField('invalid_' + field.kind) from exc
        if field.kind == 'timestamp':
            return dt.isoformat().replace('+00:00', 'Z')
        if field.kind == 'date':
            return dt.date().isoformat()
        return raw[:4] + '-' + raw[4:]
    if field.kind == 'tone_vector':
        parts = raw.split(',')
        if len(parts) != 7:
            raise InvalidField('tone_vector_width')
        names = ('tone', 'positive', 'negative', 'polarity', 'activity_density', 'self_group_density', 'word_count')
        values = [parse_value(Field(name, 'int' if i == 6 else 'float', minimum=-100 if i == 0 else 0,
                                    maximum=None if i == 6 else 100), part) for i, (name, part) in enumerate(zip(names, parts))]
        return dict(zip(names, values))
    if field.kind == 'int':
        if not re.fullmatch(r'-?[0-9]+', raw) or len(raw.lstrip('-')) > 19:
            raise InvalidField('invalid_integer')
        value = int(raw)
        if not -2**63 <= value <= MAX_INT64:
            raise InvalidField('integer_overflow')
    elif field.kind == 'float':
        if not re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', raw):
            raise InvalidField('invalid_number')
        value = float(raw)
        if not math.isfinite(value):
            raise InvalidField('non_finite_number')
    else:
        raise RuntimeError('Unimplemented field kind: ' + field.kind)
    if (field.minimum is not None and value < field.minimum) or (field.maximum is not None and value > field.maximum):
        raise InvalidField('out_of_range')
    return value


def parse_record(source, *, release_id, run_id, data_mode, config_sha256):
    source.validate()
    if data_mode not in ('fixture', 'real', 'replay') or not re.fullmatch(r'[0-9a-f]{64}', config_sha256):
        raise ValueError('Invalid output mode or configuration hash')
    if not release_id or not run_id:
        raise ValueError('Output release and run IDs are required')
    if source.input_format == 'source_fixture' and data_mode != 'fixture':
        raise ValueError('Source snippets must be labelled fixture')
    meta = dict(schema_version='grr.' + SCHEMAS[source.feed] + '.v1.proposed', release_id=release_id,
                run_id=run_id, data_mode=data_mode, config_sha256=config_sha256,
                record_id=source.record_id, file_id=source.file_id, input_release_id=source.input_release_id,
                archive_member=source.archive_member, line_no=source.line_no, payload_sha256=source.payload_sha256,
                raw_pointer=source.raw_pointer, parser_version=PARSER_VERSION)

    def reject(field, rule, reason):
        return Outcome(False, {**meta, 'schema_version': 'grr.quarantine.v1.proposed', 'feed': source.feed,
                               'field': field, 'rule': rule, 'reason': reason, 'severity': 'record_rejected'})

    try:
        text = record_body(source.raw_payload).decode('utf-8', errors='strict')
    except UnicodeDecodeError:
        return reject(None, 'invalid_utf8', 'Source record is not valid UTF-8')
    if any(char in text for char in ('\n', '\r', '\x00')):
        return reject(None, 'embedded_record_control', 'Record contains an embedded line ending or NUL')
    fields = text.split('\t')
    if len(fields) != WIDTHS[source.feed]:
        return reject(None, 'field_width', f'Expected {WIDTHS[source.feed]} fields; observed {len(fields)}')
    typed, reasons = {}, {}
    for spec, raw in zip(LAYOUTS[source.feed], fields):
        try:
            typed[spec.name] = parse_value(spec, raw)
        except InvalidField as exc:
            # GKG DATE=0 is explicitly documented as an unknown source date.
            if spec.required and not (source.feed == 'gkg' and spec.name == 'DATE' and exc.rule == 'source_missing_sentinel'):
                return reject(spec.name, exc.rule, 'Invalid required source field')
            typed[spec.name] = None
            reasons[spec.name] = [exc.rule]
    bronze_available = iso_utc(source.available_utc)
    time_name = {'events': 'DATEADDED', 'mentions': 'MentionTimeDate', 'gkg': 'DATE'}[source.feed]
    parsed_source_time = typed[time_name]
    available = max(filter(None, [parsed_source_time, bronze_available]),
                    key=lambda value: datetime.fromisoformat(value.replace('Z', '+00:00')))
    row = {**meta, 'feed': source.feed, 'source_fields': fields, 'source_values': typed,
           'canonical_url': source.canonical_url, 'manifest_md5': source.manifest_md5,
           'input_delta_version': source.input_delta_version, 'input_format': source.input_format,
           'bronze_available_utc': bronze_available, 'available_at': available, 'field_reasons': reasons}
    if source.feed == 'events':
        row.update(event_id=typed['GLOBALEVENTID'], event_occurrence_day=typed['SQLDATE'], date_added=typed['DATEADDED'],
                   cameo_code=typed['EventCode'], quad_class=typed['QuadClass'], goldstein=typed['GoldsteinScale'],
                   source_country_code=typed['ActionGeo_CountryCode'], country_code=None,
                   country_crosswalk_version='not_applied', action_geo_type=typed['ActionGeo_Type'],
                   latitude=typed['ActionGeo_Lat'], longitude=typed['ActionGeo_Long'], h3_cell=None,
                   geo_version='not_applied', geo_status='not_normalized')
    else:
        collection_field = 'MentionType' if source.feed == 'mentions' else 'SourceCollectionIdentifier'
        doc_field = 'MentionIdentifier' if source.feed == 'mentions' else 'DocumentIdentifier'
        collection = 'gdelt:collection:' + str(typed[collection_field])
        row.update(source_collection=collection, source_document_id=typed[doc_field],
                   document_id=identity(collection, typed[doc_field]))
        if source.feed == 'mentions':
            row.update(event_id=typed['GLOBALEVENTID'], mention_time=typed['MentionTimeDate'],
                       tone=typed['MentionDocTone'], join_status='not_evaluated', join_reason='B02_not_run')
        else:
            tone_vector = typed['V2Tone']
            # Nested article-region semantics intentionally remain B05 work.
            row.update(gkg_record_id=typed['GKGRECORDID'], report_time=parsed_source_time,
                       tone=tone_vector['tone'] if tone_vector else None,
                       theme_ids=list(dict.fromkeys(x for x in (typed['Themes'] or '').split(';') if x)),
                       location_tokens=[x for x in (typed['V2Locations'] or typed['Locations'] or '').split(';') if x])
    return Outcome(True, row)
