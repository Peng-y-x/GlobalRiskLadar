"""B02 bounded reference transforms. Draft policy; no Silver publication or scoring."""
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import math
import re

from .parser import identity

VERSION = 'grr.as_of.v1.b02.proposed'
POLICY = {
    'version': VERSION,
    'status': 'draft_not_frozen',
    'cutoff': 'available_at <= cutoff',
    'window': 'start <= selected_available_at < end',
    'event_selection': 'latest eligible available_at, greatest record_id, greatest observation_id',
    'event_window_order': 'select as of cutoff before window filtering',
    'join': 'event_id; selected event in window; same UTC availability day',
    'document_identity': 'source_collection plus exact source_document_id; no URL normalization',
    'tone_selection': 'latest eligible matched mention; same stable tie-break; null does not fall back',
    'severity_grain': 'one document per event/window',
    'tone_grain': 'one document per region/window; resolve after restricting to region events',
    'future_event_diagnostics': 'no lookahead; no_eligible_event_at_cutoff',
    'source_version_key': ['record_id', 'input_release_id', 'parser_version'],
    'operational_replay_fields': ['release_id', 'run_id', 'raw_pointer'],
}
DATASETS = ('event_observations', 'mention_observations', 'events', 'mentions',
            'orphans', 'event_documents', 'documents')
HEX = re.compile(r'[0-9a-f]{64}')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()


def instant(value):
    if not isinstance(value, str) or not re.fullmatch(
            r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)', value):
        raise ValueError('An explicit UTC date-time is required')
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def utc(value):
    return value.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')


def event_key(event_id):
    return 'gdelt:event:' + event_id


def rank(row):
    return instant(row['available_at']), row['record_id'], row['observation_id']


def _observations(rows, feed, cutoff):
    """Retain immutable source versions; collapse replays, preserving their locations."""
    groups, source_identity = {}, {}
    counts = Counter(input_rows=0, after_cutoff_rows=0, eligible_rows=0, replay_rows=0)
    for original in rows:
        counts['input_rows'] += 1
        if original.get('feed') != feed:
            raise ValueError('Input feed mismatch')
        # Do not inspect future contents or keys when constructing an earlier snapshot.
        available = instant(original['available_at'])
        if available > cutoff:
            counts['after_cutoff_rows'] += 1
            continue
        counts['eligible_rows'] += 1
        row = deepcopy(original)
        for name in ('record_id', 'file_id', 'payload_sha256', 'config_sha256'):
            if not isinstance(row.get(name), str) or HEX.fullmatch(row[name]) is None:
                raise ValueError('Invalid B01 provenance: ' + name)
        if row.get('schema_version') != 'grr.' + feed + '.v1.proposed':
            raise ValueError('Expected accepted B01 typed input')
        if row.get('data_mode') not in ('fixture', 'real', 'replay'):
            raise ValueError('Invalid B01 data mode')
        if not isinstance(row.get('event_id'), str) or not re.fullmatch(r'[0-9]+', row['event_id']):
            raise ValueError('Invalid event identifier')
        for name in ('input_release_id', 'parser_version', 'release_id', 'run_id', 'raw_pointer', 'archive_member'):
            if not isinstance(row.get(name), str) or not row[name]:
                raise ValueError('Missing B01 provenance: ' + name)
        if type(row.get('line_no')) is not int or row['line_no'] < 1:
            raise ValueError('Invalid source line number')
        if identity(row['file_id'], row['archive_member'], row['line_no']) != row['record_id']:
            raise ValueError('Source record identity mismatch')
        immutable = [row['file_id'], row['archive_member'], row['line_no'], row['payload_sha256']]
        prior = source_identity.setdefault(row['record_id'], immutable)
        if prior != immutable:
            raise ValueError('Same immutable source record has conflicting payloads')
        if feed == 'mentions':
            if not row.get('source_collection') or not row.get('source_document_id'):
                raise ValueError('Missing analytical document identity')
            if identity(row['source_collection'], row['source_document_id']) != row.get('document_id'):
                raise ValueError('Document identity mismatch')
            instant(row['mention_time'])
            number = row.get('tone')
            if number is not None and (type(number) not in (int, float) or not math.isfinite(number) or not -100 <= number <= 100):
                raise ValueError('Invalid B01 document tone')
        else:
            number = row.get('goldstein')
            if number is not None and (type(number) not in (int, float) or not math.isfinite(number) or not -10 <= number <= 10):
                raise ValueError('Invalid B01 Goldstein value')
            quad = row.get('quad_class')
            if quad is not None and (type(quad) is not int or not 1 <= quad <= 4):
                raise ValueError('Invalid B01 QuadClass')
            datetime.strptime(row['event_occurrence_day'], '%Y-%m-%d')
        source_key = [row['record_id'], row['input_release_id'], row['parser_version']]
        observation_id = identity(VERSION, feed, source_key)
        semantic = {k:v for k,v in row.items() if k not in POLICY['operational_replay_fields']}
        reference = {k:row[k] for k in POLICY['operational_replay_fields']}
        signature = canonical(semantic)
        if observation_id in groups:
            group = groups[observation_id]
            if group['_signature'] != signature:
                raise ValueError('Conflicting values for one immutable source version')
            counts['replay_rows'] += 1
            group['_references'][canonical(reference)] = reference
            group['replay_count'] += 1
        else:
            groups[observation_id] = dict(
                observation_id=observation_id, source_version_key=source_key,
                event_key=event_key(row['event_id']), event_id=row['event_id'],
                available_at=utc(available), record_id=row['record_id'], replay_count=0,
                typed_record=semantic, _signature=signature,
                _references={canonical(reference):reference})
    observations = sorted(groups.values(), key=lambda r:r['observation_id'])
    for group in observations:
        group['source_references'] = [v for _,v in sorted(group.pop('_references').items())]
        del group['_signature']
    counts['unique_source_versions'] = len(observations)
    assert counts['eligible_rows'] == len(observations) + counts['replay_rows']
    return observations, dict(counts)


def _documents(rows, key_fields):
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[k] for k in key_fields)].append(row)
    result = []
    for key, candidates in sorted(groups.items()):
        winner = max(candidates, key=rank)
        item = {k:v for k,v in zip(key_fields, key)}
        item.update(document_id=winner['document_id'], source_collection=winner['source_collection'],
                    source_document_id=winner['source_document_id'], tone=winner['tone'],
                    available_at=winner['available_at'], record_id=winner['record_id'],
                    observation_id=winner['observation_id'],
                    mention_observation_ids=sorted({r['observation_id'] for r in candidates}),
                    event_keys=sorted({e for r in candidates for e in r.get('event_keys', [r['event_key']])}),
                    tone_conflict=len({canonical(r['tone']) for r in candidates}) > 1)
        # Preserve conflicts already found inside event/document groups.
        item['tone_conflict'] |= any(r.get('tone_conflict', False) for r in candidates)
        item['mention_observation_ids'] = sorted({i for r in candidates for i in r.get(
            'mention_observation_ids', [r['observation_id']])})
        result.append(item)
    return result


def resolve_region_documents(event_documents, assignments):
    """Resolve tone *within* each caller-supplied region; B03 owns geography mapping.

    Assignments: event_key, region_kind (country/cell), region_id. An event may have
    country and cell assignments. Duplicate assignments do not expand denominators.
    """
    regions = defaultdict(set)
    for row in assignments:
        if row['region_kind'] not in ('country', 'cell') or not isinstance(row['region_id'], str) or not row['region_id']:
            raise ValueError('Explicit country/cell region identity is required')
        regions[row['event_key']].add((row['region_kind'], row['region_id']))
    candidates = []
    for row in event_documents:
        for kind, region in sorted(regions[row['event_key']]):
            candidates.append({**row, 'region_kind':kind, 'region_id':region})
    return _documents(candidates, ('region_kind', 'region_id', 'document_id'))


def build_snapshot(events, mentions, *, start, end, cutoff):
    """Pure as-of reference: no mutation, run IDs, wall clock, or future lookahead."""
    start_dt, end_dt, cutoff_dt = map(instant, (start, end, cutoff))
    if start_dt >= end_dt:
        raise ValueError('Window must have positive duration')
    event_obs, event_counts = _observations(events, 'events', cutoff_dt)
    mention_obs, mention_counts = _observations(mentions, 'mentions', cutoff_dt)
    contexts = {(r['typed_record']['config_sha256'], r['typed_record']['data_mode'])
                for r in event_obs + mention_obs}
    if len(contexts) > 1:
        raise ValueError('Cannot mix B01 methodology hashes or data modes')
    context = dict(version=VERSION, policy_sha256=digest(POLICY),
                   start=utc(start_dt), end=utc(end_dt), cutoff=utc(cutoff_dt),
                   config_sha256=next(iter(contexts))[0] if contexts else None,
                   data_mode=next(iter(contexts))[1] if contexts else None)
    groups = defaultdict(list)
    for row in event_obs:
        groups[row['event_key']].append(row)
    selected = {key:max(rows, key=rank) for key,rows in groups.items()}
    event_rows = []
    for key, winner in sorted(selected.items()):
        if not start_dt <= instant(winner['available_at']) < end_dt:
            continue
        typed = winner['typed_record']
        event_rows.append(dict(event_key=key, event_id=winner['event_id'],
            observation_id=winner['observation_id'], record_id=winner['record_id'],
            available_at=winner['available_at'],
            first_available_at=min((r['available_at'] for r in groups[key]), key=instant),
            observation_ids=sorted(r['observation_id'] for r in groups[key]),
            goldstein=typed['goldstein'], quad_class=typed['quad_class'],
            event_occurrence_day=typed['event_occurrence_day']))
    included = {r['event_key']:r for r in event_rows}
    joined = []
    for row in mention_obs:
        if not start_dt <= instant(row['available_at']) < end_dt:
            continue
        event = selected.get(row['event_key'])
        reason = ('no_eligible_event_at_cutoff' if event is None else
                  'selected_event_outside_window' if row['event_key'] not in included else
                  'different_UTC_availability_day' if instant(event['available_at']).date() !=
                  instant(row['available_at']).date() else None)
        typed = row['typed_record']
        joined.append(dict(observation_id=row['observation_id'], record_id=row['record_id'],
            event_key=row['event_key'], event_id=row['event_id'], available_at=row['available_at'],
            mention_time=typed['mention_time'], document_id=typed['document_id'],
            source_collection=typed['source_collection'], source_document_id=typed['source_document_id'],
            tone=typed['tone'], join_status='matched' if reason is None else 'orphan',
            join_reason=reason,
            event_observation_id=event['observation_id'] if reason is None else None))
    joined.sort(key=lambda r:r['observation_id'])
    matched = [r for r in joined if r['join_status'] == 'matched']
    orphans = [r for r in joined if r['join_status'] == 'orphan']
    event_docs = _documents(matched, ('event_key', 'document_id'))
    docs = _documents(event_docs, ('document_id',))
    time_groups = defaultdict(list)
    for row in event_obs:
        time_groups[(row['event_key'], row['available_at'])].append(row)
    diagnostics = dict(
        event_keys_with_multiple_observations=sum(len(rows) > 1 for rows in groups.values()),
        event_keys_with_revisions=sum(len({canonical(r['typed_record']['source_values']) for r in rows}) > 1
                                      for rows in groups.values()),
        same_time_event_conflicts=sum(len({canonical(r['typed_record']['source_values']) for r in rows}) > 1
                                     for rows in time_groups.values()),
        event_document_tone_conflicts=sum(r['tone_conflict'] for r in event_docs),
        document_tone_conflicts=sum(r['tone_conflict'] for r in docs))
    # Global diagnostics can change with a larger input; analytical snapshot IDs cannot.
    analytics = dict(events=event_rows, mentions=joined, orphans=orphans,
                     event_documents=event_docs, documents=docs)
    snapshot_id = digest({'context':context, **analytics})
    return dict(context=context, snapshot_id=snapshot_id, overlapping_diagnostics=diagnostics,
                event_observations=event_obs, mention_observations=mention_obs,
                **analytics, counts=dict(events=event_counts, mentions=mention_counts,
                    selected_events=len(event_rows), window_mentions=len(joined),
                    matched_mentions=len(matched), orphan_mentions=len(orphans),
                    event_documents=len(event_docs), distinct_documents=len(docs),
                    orphan_reasons=dict(sorted(Counter(r['join_reason'] for r in orphans).items()))))
