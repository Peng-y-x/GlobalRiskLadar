"""B01 local/reference runner. Writes parser smoke outputs, not a Silver release."""
import argparse
import base64
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit
import zipfile

from .layouts import LAYOUTS, WIDTHS
from .parser import PARSER_VERSION, SourceRecord, identity, parse_record

ROOT = Path(__file__).resolve().parents[3]
FEED_BY_SUFFIX = {'export.CSV': 'events', 'mentions.CSV': 'mentions', 'gkg.csv': 'gkg'}


def canonical_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')).hexdigest()


def load_sources(manifest):
    sources = []
    seen = set()
    for text in manifest.read_text(encoding='utf-8').splitlines():
        if not text.strip():
            continue
        parts = text.split()
        if len(parts) != 3:
            raise ValueError('Invalid source manifest row')
        size_text, md5, url = parts
        u = urlsplit(url)
        match = re.fullmatch(r'/gdeltv2/([0-9]{14})\.(export\.CSV|mentions\.CSV|gkg\.csv)\.zip', u.path)
        if not match or u.scheme not in ('https', 'http') or u.netloc != 'data.gdeltproject.org' or u.query or u.fragment:
            raise ValueError('Unsupported source URL')
        if not re.fullmatch(r'[0-9a-fA-F]{32}', md5) or not re.fullmatch(r'[0-9]+', size_text) or int(size_text) < 1:
            raise ValueError('Invalid source archive size or MD5')
        canonical_url = 'https://data.gdeltproject.org' + u.path
        member = u.path.rsplit('/', 1)[1][:-4]
        if member in seen:
            raise ValueError('Duplicate source manifest member')
        seen.add(member)
        feed = FEED_BY_SUFFIX[match[2]]
        available = datetime.strptime(match[1], '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc).isoformat()
        sources.append(dict(feed=feed, filename=member + '.zip', archive_member=member,
                            zip_bytes=int(size_text), manifest_md5=md5.lower(), canonical_url=canonical_url,
                            file_id=identity(feed, canonical_url, md5.lower()), available_utc=available))
    if not sources:
        raise ValueError('Empty source manifest')
    return sources


def source_records(source, stream, *, pointer, release, input_format):
    for number, payload in enumerate(stream, 1):
        yield SourceRecord(feed=source['feed'], file_id=source['file_id'],
                           record_id=identity(source['file_id'], source['archive_member'], number),
                           archive_member=source['archive_member'], line_no=number,
                           available_utc=source['available_utc'], canonical_url=source['canonical_url'],
                           manifest_md5=source['manifest_md5'], payload_sha256=hashlib.sha256(payload).hexdigest(),
                           raw_payload=payload, raw_pointer=pointer + '&line=' + str(number),
                           input_release_id=release, input_format=input_format)


def archive_records(source, directory, release):
    path = directory / source['filename']
    with path.open('rb') as handle:
        if path.stat().st_size != source['zip_bytes'] or hashlib.file_digest(handle, 'md5').hexdigest() != source['manifest_md5']:
            raise ValueError('Archive size/MD5 mismatch: ' + source['filename'])
        handle.seek(0)
        with zipfile.ZipFile(handle) as archive:
            members = archive.infolist()
            if len(members) != 1 or members[0].filename != source['archive_member'] or members[0].is_dir() or members[0].file_size > 512 * 1024**2:
                raise ValueError('Unexpected archive member or uncompressed size')
            with archive.open(members[0]) as stream:
                pointer = path.resolve().as_uri() + '#md5=' + source['manifest_md5'] + '&member=' + source['archive_member']
                yield from source_records(source, stream, pointer=pointer, release=release, input_format='verified_archive')


def fixture_records(source, directory, release):
    path = directory / ('first-5-' + source['archive_member'] + '.tsv')
    with path.open('rb') as stream:
        pointer = path.resolve().as_uri() + '#fixture_sha256=' + hashlib.sha256(path.read_bytes()).hexdigest()
        yield from source_records(source, stream, pointer=pointer, release=release, input_format='source_fixture')


def bronze_records(path, release, delta_version):
    if delta_version is None:
        raise ValueError('--delta-version is required for Bronze JSONL input')
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            value = json.loads(line)
            if value['schema_version'] != 'grr.bronze.v1' or value['release_id'] != release:
                raise ValueError('Bronze schema/release mismatch')
            payload = base64.b64decode(value['raw_b64'], validate=True)
            yield SourceRecord(**{k: value[k] for k in ('feed', 'file_id', 'record_id', 'archive_member', 'line_no',
                                                        'available_utc', 'canonical_url', 'manifest_md5', 'payload_sha256')},
                               raw_payload=payload, raw_pointer=path.resolve().as_uri() + '#record_id=' + value['record_id'],
                               input_release_id=release, input_delta_version=delta_version, input_format='bronze_jsonl')


def run(args):
    config = json.loads(args.config.read_text(encoding='utf-8'))
    if config['parsing']['source_widths'] != WIDTHS:
        raise ValueError('Configuration does not match parser source widths')
    policies = [
        (config['parsing']['encoding'], 'UTF-8_strict'),
        (config['parsing']['delimiter'], '\t'),
        (config['parsing']['header'], False),
        (config['parsing']['preserve_empty_and_trailing_fields'], True),
        (config['parsing']['record_terminator'], 'remove_one_CRLF_or_LF_or_CR_only'),
        (config['time']['available_at_proposal'], 'max(parsed_source_timestamp,bronze_available_utc)'),
    ]
    if any(actual != supported for actual, supported in policies):
        raise ValueError('Unsupported parser policy: review/version the implementation before changing configuration')
    config_hash = canonical_hash(config)
    input_format = 'bronze_jsonl' if args.bronze_jsonl else 'source_fixture' if args.source_fixtures else 'verified_archive'
    mode = 'fixture' if args.source_fixtures else args.data_mode
    if args.bronze_jsonl:
        records = bronze_records(args.bronze_jsonl, args.input_release_id, args.delta_version)
        source_info = []
    else:
        if args.manifest is None:
            raise ValueError('--manifest is required for archive/source-fixture inputs')
        if args.delta_version is not None:
            raise ValueError('Raw archives/fixtures are not a Delta read; omit --delta-version')
        source_info = load_sources(args.manifest)
        loader = fixture_records if args.source_fixtures else archive_records
        directory = args.source_fixtures or args.archive_dir
        records = (record for source in source_info for record in loader(source, directory, args.input_release_id))
    args.output.mkdir(parents=True, exist_ok=False)
    counts = {feed: Counter(input_rows=0, accepted_rows=0, rejected_rows=0) for feed in LAYOUTS}
    rejections, optional_reasons = Counter(), Counter()
    handles = {}
    id_digest, payload_digest = hashlib.sha256(), hashlib.sha256()
    file_rows, file_bytes, file_digests = Counter(), Counter(), {}
    try:
        for name in ('events', 'mentions', 'gkg_articles', 'quarantine'):
            handles[name] = (args.output / (name + '.jsonl')).open('w', encoding='utf-8', newline='\n')
        for source in records:
            outcome = parse_record(source, release_id=args.release_id, run_id=args.run_id, data_mode=mode, config_sha256=config_hash)
            feed_counts = counts[source.feed]
            feed_counts['input_rows'] += 1
            feed_counts['accepted_rows' if outcome.accepted else 'rejected_rows'] += 1
            file_rows[source.file_id] += 1
            id_bytes = bytes.fromhex(source.record_id)
            payload_hash_bytes = bytes.fromhex(source.payload_sha256)
            id_digest.update(id_bytes)
            payload_digest.update(payload_hash_bytes)
            file_bytes[source.file_id] += len(source.raw_payload)
            if source.file_id not in file_digests:
                file_digests[source.file_id] = hashlib.sha256()
            file_digests[source.file_id].update(id_bytes + payload_hash_bytes)
            if outcome.accepted:
                dataset = 'gkg_articles' if source.feed == 'gkg' else source.feed
                for field, reasons in outcome.row['field_reasons'].items():
                    for reason in reasons:
                        optional_reasons[source.feed + ':' + field + ':' + reason] += 1
            else:
                dataset = 'quarantine'
                rejections[source.feed + ':' + str(outcome.row['field']) + ':' + outcome.row['rule']] += 1
            handles[dataset].write(json.dumps(outcome.row, ensure_ascii=False, allow_nan=False) + '\n')
    finally:
        for handle in handles.values():
            handle.close()
    for row in counts.values():
        if row['input_rows'] != row['accepted_rows'] + row['rejected_rows']:
            raise RuntimeError('Parser row reconciliation failed')
    report = dict(status='parser_smoke_complete_not_silver_release', parser_version=PARSER_VERSION,
                  input_format=input_format, data_mode=mode, input_release_id=args.input_release_id,
                  input_delta_version=args.delta_version, release_id=args.release_id, run_id=args.run_id,
                  config_sha256=config_hash, methodology_status=config['status'],
                  input_manifest_sha256=hashlib.sha256(args.manifest.read_bytes()).hexdigest() if args.manifest else None,
                  counts=counts, source_files=source_info, per_file_rows=file_rows,
                  per_file_raw_bytes=file_bytes,
                  per_file_content_sha256={key: value.hexdigest() for key, value in file_digests.items()},
                  digest_algorithm='SHA256 of ordered binary hashes; per-file digest concatenates record-ID and payload-hash pairs',
                  ordered_record_ids_sha256=id_digest.hexdigest(), ordered_payload_hashes_sha256=payload_digest.hexdigest(),
                  primary_rejections=rejections, overlapping_field_diagnostics=optional_reasons,
                  pending=['B02 deduplication/joins', 'B03 country/H3 normalization', 'B04 immutable Silver publication',
                           'B05 nested article-region semantics', 'features/scoring and method freeze'])
    (args.output / 'quality_report.json').write_text(json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + '\n', encoding='utf-8')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--source-fixtures', type=Path)
    source.add_argument('--archive-dir', type=Path)
    source.add_argument('--bronze-jsonl', type=Path)
    parser.add_argument('--manifest', type=Path)
    parser.add_argument('--input-release-id', required=True)
    parser.add_argument('--delta-version', type=int)
    parser.add_argument('--release-id', required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--data-mode', choices=('fixture', 'real', 'replay'), default='real')
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/model/methodology.v1.proposed.json')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--fail-on-rejected', action='store_true')
    args = parser.parse_args(argv)
    try:
        report = run(args)
    except (ValueError, OSError, KeyError, zipfile.BadZipFile) as exc:
        parser.exit(1, f'PARSER_FAILED {type(exc).__name__}: {exc}\nNo successful quality report was published by this run.\n')
    print(json.dumps({'status': report['status'], 'data_mode': report['data_mode'], 'counts': report['counts']}, sort_keys=True))
    return 2 if args.fail_on_rejected and any(x['rejected_rows'] for x in report['counts'].values()) else 0


if __name__ == '__main__':
    raise SystemExit(main())
