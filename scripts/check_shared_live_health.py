"""Read-only shared-feed health. Reader success alone never means live readiness.

Exit 0: fresh sampled topic tails plus supplied calibration evidence; 2: blocked;
3: check failed. Does not renew credentials, commit offsets or change services.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

TOPICS = ('grr-live-core-v1-events', 'grr-live-core-v1-mentions')


def instant(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.utcoffset() is None or parsed.utcoffset().total_seconds() != 0:
        raise ValueError('Explicit UTC timestamp required')
    return parsed


def assess(topics, readiness, *, now, max_age_minutes=45, expected_topics=TOPICS):
    """Assess observations, not the owner's process state or full source coverage."""
    clock = instant(now)
    if not 15 <= max_age_minutes <= 120:
        raise ValueError('Freshness tolerance must be 15 to 120 minutes')
    if len(topics) != 2 or {x['topic'] for x in topics} != set(expected_topics):
        raise ValueError('Exactly both core topics required')
    checks = []
    blockers = []
    for row in sorted(topics, key=lambda x: x['topic']):
        age = (clock - instant(row['available_utc'])).total_seconds() / 60
        sent_age = (clock - instant(row['sent_utc'])).total_seconds() / 60
        future = age < -15 or sent_age < -1
        stale = age > max_age_minutes or sent_age > max_age_minutes
        if future:
            blockers.append(row['topic'] + ': future timestamp; verify source clock')
        elif stale:
            blockers.append(row['topic'] + ': sampled tail is stale')
        checks.append(dict(topic=row['topic'], end_offset_exclusive=row['end_offset_exclusive'],
                           available_utc=row['available_utc'], sent_utc=row['sent_utc'],
                           provider_age_minutes=round(age, 2), send_age_minutes=round(sent_age, 2),
                           tail_fresh=not future and not stale))
    # Evidence must be contemporaneous, not an old green health report.
    evidence_age = (clock - instant(readiness['observed_at_utc'])).total_seconds() / 60
    if not 0 <= evidence_age <= 30:
        blockers.append('readiness evidence missing a current check (maximum age 30 minutes)')
    if readiness.get('coverage_supplied') is not True:
        blockers.append('verified complete live coverage is missing')
    if not readiness.get('snapshot_registry'):
        blockers.append('live baseline snapshot registry is missing')
    if readiness.get('live_numeric_scoring_ready') is not True:
        blockers.append('calibration has not passed independent readiness validation')
    hours = (instant(readiness['certificate_expires_utc']) - clock).total_seconds() / 3600
    if hours < .25:
        blockers.append('reader certificate has less than 15 minutes remaining')
    return dict(status='LIVE_INPUTS_READY' if not blockers else 'LIVE_INPUTS_BLOCKED',
                observed_at_utc=now, topics=checks, blockers=blockers,
                freshness_tolerance_minutes=max_age_minutes,
                certificate_hours_remaining=round(hours, 2),
                source_check_scope='latest retained message per topic; does not prove continuous source coverage or identify the failed upstream service',
                alerts_enabled=False, publication='ON_HOLD')


def read_topics(identity_dir):
    # Validation retains TLS hostname verification, exact topics and P2 identity.
    from shared_kafka_config import load_options
    from kafka import KafkaConsumer, TopicPartition
    opts = load_options(identity_dir, 'live-health')
    client = KafkaConsumer(bootstrap_servers=opts['kafka.bootstrap.servers'],
        group_id='grr-p2-live-health', enable_auto_commit=False, security_protocol='SSL',
        ssl_cafile=str(identity_dir/'ca.pem'), ssl_certfile=str(identity_dir/'reader.pem'),
        ssl_keyfile=str(identity_dir/'reader.pem'), ssl_check_hostname=True,
        max_partition_fetch_bytes=12288, fetch_max_bytes=12288,
        request_timeout_ms=15000, session_timeout_ms=10000, api_version_auto_timeout_ms=8000)
    result = []
    try:
        for topic in TOPICS:
            partition = TopicPartition(topic, 0)
            end = client.end_offsets([partition])[partition]
            start = client.beginning_offsets([partition])[partition]
            if end <= start:
                raise ValueError('Empty retained topic: ' + topic)
            client.assign([partition]); client.seek(partition, end-1)
            found = []
            for _ in range(4):
                found = [m for batch in client.poll(timeout_ms=3000, max_records=1).values() for m in batch]
                if found:
                    break
            if len(found) != 1 or found[0].offset != end-1:
                raise ValueError('Expected sampled tail offset was not returned: ' + topic)
            envelope = json.loads(found[0].value)
            result.append(dict(topic=topic, end_offset_exclusive=end,
                               available_utc=envelope['available_utc'], sent_utc=envelope['sent_utc']))
        return result
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--identity-dir', type=Path, default=Path.home()/'.grr-team-v1')
    parser.add_argument('--readiness', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        topics = read_topics(args.identity_dir)
        result = assess(topics, json.loads(args.readiness.read_text()), now=datetime.now(timezone.utc).isoformat())
        code = 0 if result['status'] == 'LIVE_INPUTS_READY' else 2
    except Exception as error:
        result = dict(status='LIVE_HEALTH_CHECK_FAILED', error_type=type(error).__name__,
                      error=str(error), alerts_enabled=False, publication='ON_HOLD')
        code = 3
    # Preserve prior evidence rather than silently overwriting it.
    with args.output.open('x', encoding='utf-8') as stream:
        json.dump(result, stream, indent=2); stream.write('\n')
    print(json.dumps(result, sort_keys=True))
    return code


if __name__ == '__main__':
    sys.exit(main())
