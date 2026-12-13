"""Validate the generated Person 2 mTLS profile without exposing its contents."""
import json,re
from pathlib import Path

TOPICS=('grr-live-core-v1-events','grr-live-core-v1-mentions')
ENDPOINT='127.0.0.1:46923'

def client_options(profile,identity_dir,query_suffix):
    if not re.fullmatch('[a-z0-9][a-z0-9-]{0,63}',query_suffix):raise ValueError('Safe dedicated query suffix required')
    if profile.get('kafka.bootstrap.servers')!=ENDPOINT:raise ValueError('Expected the shared loopback endpoint')
    if set(profile.get('subscribe','').split(','))!=set(TOPICS):raise ValueError('Expected exactly the two shared live core topics')
    if not profile.get('groupIdPrefix','').startswith('grr-p2-'):raise ValueError('Person 2 consumer-group namespace required')
    required={'kafka.security.protocol':'SSL','kafka.ssl.keystore.type':'PEM','kafka.ssl.truststore.type':'PEM',
              'kafka.ssl.endpoint.identification.algorithm':'https','startingOffsets':'earliest','failOnDataLoss':'true'}
    if any(profile.get(k)!=v for k,v in required.items()):raise ValueError('mTLS, hostname verification and strict offsets are required')
    identity_dir=Path(identity_dir).resolve()
    for key,name in [('kafka.ssl.keystore.location','reader.pem'),('kafka.ssl.truststore.location','ca.pem')]:
        if Path(profile.get(key,'')).resolve()!=identity_dir/name:raise ValueError('Identity path outside the private profile')
    allowed=set(required)|{'kafka.bootstrap.servers','subscribe','groupIdPrefix','kafka.ssl.keystore.location','kafka.ssl.truststore.location',
                           'kafka.fetch.max.bytes','kafka.max.partition.fetch.bytes'}
    if set(profile)-allowed:raise ValueError('Unreviewed Kafka client options')
    result=dict(profile);result['groupIdPrefix']='grr-p2-'+query_suffix
    return result

def load_options(identity_dir,query_suffix):
    folder=Path(identity_dir)
    if folder.is_symlink() or folder.stat().st_mode&0o077:raise PermissionError('Private identity directory required')
    for name in ('reader.pem','ca.pem','spark.json'):
        path=folder/name
        if path.is_symlink() or not path.is_file() or path.stat().st_mode&0o077:raise PermissionError('Private regular identity files required')
    return client_options(json.loads((folder/'spark.json').read_text()),folder,query_suffix)
