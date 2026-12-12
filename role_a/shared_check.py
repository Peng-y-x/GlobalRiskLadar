"""Audit the running shared service as its owner. Optional controlled single broker outage."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import time
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient
from kafka.errors import GroupAuthorizationFailedError
from shared_cluster import client, ensure, TOPICS, DLQ, LIVE, provision, ROOT
from shared_feed import deliver, producer
from bronze import utcnow
import team_reader as reader


def status(admin):
    desc = ensure(admin,TOPICS)
    print("REPLICAS_OK",len(admin.describe_cluster()["brokers"]),"brokers",
          sum(len(t["partitions"]) for t in desc),"base partitions, RF=3, ISR=3",flush=True)


def failover():
    # Verify the owner, executable, supervisor and specific config before sending SIGTERM.
    folder = ROOT/"node-3"
    pid = int((folder/"pid").read_text())
    proc = Path(f"/proc/{pid}")
    args = (proc/"cmdline").read_bytes().split(b"\0")
    if (proc.stat().st_uid!=os.getuid() or b"kafka.Kafka" not in args or
        os.fsencode(folder/"server.properties") not in args or
        int((proc/"stat").read_text().split()[3])!=int(Path("cluster.pid").read_text())):
        raise RuntimeError("Wrong broker process")
    marker = folder/"PAUSE"
    marker.touch(exist_ok=False)
    try:
        os.kill(pid,signal.SIGTERM)
        for _ in range(45):
            if not proc.exists():
                break
            time.sleep(1)
        else:
            raise RuntimeError("Broker is still active")
        with closing(KafkaAdminClient(**client())) as admin:
            for _ in range(45):
                parts = admin.describe_topics([DLQ])[0]["partitions"]
                if all(set(part["isr"])=={1,2} and part["leader"] in (1,2) for part in parts):
                    break
                time.sleep(1)
            else:
                raise RuntimeError("Two-replica window unavailable")
        token = utcnow()
        with closing(producer()) as p:
            ack = deliver(p,DLQ,b"synthetic-outage",dict(kind="synthetic-outage",test=True,observed=token))
        Path("outage.json").write_text(json.dumps([token,ack]))
        print("FAILOVER_ACK",ack,"two in-sync replicas",flush=True)
    finally:
        marker.unlink()
    for _ in range(45):
        if int((folder/"pid").read_text())!=pid:
            break
        time.sleep(1)
    provision()
    print("BROKER_REJOINED",utcnow(),flush=True)


def audit():
    reader.HOME = Path.home()/".grr-team-v2"
    info = reader.enroll(v2=True)
    if info["role"]!="grr-p1":
        raise RuntimeError("Must run as the owner")
    pem = str(reader.HOME/"reader.pem")
    opts = dict(bootstrap_servers=info["endpoint"].split(","),security_protocol="SSL",
        ssl_cafile=str(reader.HOME/"ca.pem"),ssl_certfile=pem,ssl_keyfile=pem,ssl_check_hostname=True,
        enable_auto_commit=False,auto_offset_reset="none",request_timeout_ms=40000)
    with closing(KafkaAdminClient(**client())) as admin:
        status(admin)
    with closing(KafkaConsumer(**opts,group_id="grr-p1-audit-v2")) as c:
        for topic in info["topics"]:
            parts = [TopicPartition(topic,n) for n in sorted(c.partitions_for_topic(topic))]
            c.assign(parts)
            c.committed(parts[0])
            end = c.end_offsets(parts)
            print("LIVE_OFFSETS",topic,len(parts),sum(end.values()),[end[q] for q in parts],flush=True)
        if Path("outage.json").exists():
            token,(topic,pid,off) = json.loads(Path("outage.json").read_text())
            q = TopicPartition(topic,pid)
            c.assign([q])
            c.seek(q,off)
            data = c.poll(timeout_ms=12000,max_records=1).get(q,[])
            if not data or data[0].offset!=off or json.loads(data[0].value)["observed"]!=token:
                raise RuntimeError("Outage record mismatch")
            print("FAILOVER_READBACK_OK",flush=True)
    try:
        with closing(KafkaConsumer(**opts,group_id="grr-p2-audit-v2")) as c:
            c.committed(TopicPartition(LIVE+"-events",0))
    except GroupAuthorizationFailedError:
        print("GROUP_ISOLATION_OK P1 denied access to P2 group")
    else:
        raise RuntimeError("Foreign group accessible")
    print("SHARED_CHECK_OK",utcnow(),flush=True)


if __name__=="__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser()
    cli.add_argument("--failover",action="store_true")
    args = cli.parse_args()
    if args.failover:
        with closing(KafkaAdminClient(**client())) as admin:
            status(admin)
        failover()
    audit()
