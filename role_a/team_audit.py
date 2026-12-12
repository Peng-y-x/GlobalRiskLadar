"""Owner-only audit. Compare retained bytes and offsets without writing records."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import time
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient
from kafka.admin.acl_resource import (ACLFilter, ACLPermissionType, ACLOperation,
    ResourceType, ResourcePatternFilter, ACLResourcePatternType)
from kafka.errors import GroupAuthorizationFailedError
from team_kafka import operator, TOPICS, LIVE
from team_reader import HOME, enroll


def rules():
    f = ACLFilter(None,None,ACLOperation.ANY,ACLPermissionType.ANY,
                  ResourcePatternFilter(ResourceType.ANY,None,ACLResourcePatternType.ANY))
    with closing(KafkaAdminClient(**operator())) as admin:
        grants = admin.describe_acls(f)[0]
    rows = set()
    for a in grants:
        r = a.resource_pattern
        rows.add((a.principal,a.operation.name,a.permission_type.name,r.resource_type.name,
                  r.resource_name,r.pattern_type.name))
    expected = set()
    for n in range(1,5):
        role = f"grr-p{n}"
        for t in TOPICS:
            expected.add(("User:CN="+role,"READ","ALLOW","TOPIC",t,"LITERAL"))
        expected.add(("User:CN="+role,"READ","ALLOW","GROUP",role+"-","PREFIXED"))
    if rows!=expected or len(grants)!=12:
        raise ValueError("Unexpected Kafka grants")
    print("ACL_OK 12 read rules, four group prefixes, no reader write allowances")


def fingerprint(client, part, start, end):
    client.assign([part])
    client.seek(part,start)
    deadline = time.monotonic()+90
    h = hashlib.sha256()
    while start<end:
        if time.monotonic()>deadline:
            raise TimeoutError("Kafka poll")
        for r in client.poll(timeout_ms=1000).get(part,[]):
            if start==end:
                break
            if r.offset!=start:
                raise ValueError("Offset gap")
            for v in [str(r.offset).encode(),str(r.timestamp).encode(),r.key,r.value]:
                h.update(len(v).to_bytes(8,"big"))
                h.update(v)
            start+=1
    return h.hexdigest()


def audit():
    rules()
    profile = enroll()
    if profile["role"]!="grr-p1":
        raise RuntimeError("Only run this audit as the owner")
    pem = str(HOME/"reader.pem")
    reader = dict(bootstrap_servers=profile["endpoint"], security_protocol="SSL",
                  ssl_cafile=str(HOME/"ca.pem"),ssl_certfile=pem,ssl_keyfile=pem)
    opts = dict(enable_auto_commit=False, auto_offset_reset="none")
    parts = [TopicPartition(t,0) for t in TOPICS]
    with closing(KafkaConsumer(**reader,**opts,group_id="grr-p1-audit")) as dst, \
         closing(KafkaConsumer(**json.loads((LIVE/"client.json").read_text()), **opts,group_id=None)) as src:
        dst.committed(parts[0])
        limits = dst.end_offsets(parts)
        origin = src.end_offsets(parts)
        lo,lo2=src.beginning_offsets(parts),dst.beginning_offsets(parts)
        for p in parts:
            first,end=max(lo[p],lo2[p]),limits[p]
            if not first < end <= origin[p]:
                raise ValueError("No comparable range")
            h=fingerprint(src,p,first,end)
            if h!=fingerprint(dst,p,first,end):
                raise ValueError("Mirror mismatch")
            print("MIRROR_OK",p.topic,first,end,"lag",origin[p]-end,"sha256",h)
    try:
        with closing(KafkaConsumer(**reader,**opts,group_id="grr-p2-audit")) as other:
            other.committed(parts[0])
    except GroupAuthorizationFailedError:
        print("GROUP_ISOLATION_OK P1 denied access to P2 group")
    else:
        raise ValueError("Foreign group was accessible")
    print("TEAM_AUDIT_OK",datetime.now(timezone.utc).isoformat())


if __name__=="__main__":
    audit()
