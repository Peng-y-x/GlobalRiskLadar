"""Owner process for a read-only team mirror of the existing GDELT Kafka topics."""
import datetime as dt
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import pwd
import socket
import struct
import subprocess
import sys
import threading
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization as ser
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID as EKU

TOPICS = ["grr-live-core-v1-events", "grr-live-core-v1-mentions"]
HERE = Path.cwd()
LIVE = HERE.parent / "live-core-v1"
BINS = HERE / "kafka_2.13-3.9.2/bin"
SOCKET = Path(f"/tmp/grr-kafka-{os.getuid()}.sock")
PEM = ser.Encoding.PEM


def save(path, data):
    with open(path, "xb") as out:
        out.write(data)


def issue(name, public, ca, signer, server=False):
    now = dt.datetime.now(dt.timezone.utc)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    builder = (x509.CertificateBuilder().subject_name(subject)
               .issuer_name(ca.subject if ca else subject).public_key(public)
               .serial_number(x509.random_serial_number())
               .not_valid_before(now - dt.timedelta(minutes=2))
               .not_valid_after(now + dt.timedelta(hours=24 if name in {"grr-p1", "grr-p2", "grr-p3", "grr-p4"} else 24*60))
               .add_extension(x509.BasicConstraints(ca=ca is None, path_length=None), critical=True))
    if ca:
        usage = [EKU.CLIENT_AUTH]
        if server:
            usage.append(EKU.SERVER_AUTH)
            builder = builder.add_extension(x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
        builder = builder.add_extension(x509.ExtendedKeyUsage(usage), critical=False)
    return builder.sign(signer, hashes.SHA256())


def keypair():
    key = ec.generate_private_key(ec.SECP256R1())
    return key, key.private_bytes(PEM, ser.PrivateFormat.PKCS8, ser.NoEncryption())


def initialize():
    config = Path("server.properties")
    if config.exists():
        if not Path("data/meta.properties").exists():
            raise RuntimeError("Missing KRaft metadata. Do not reformat.")
        return
    if Path("data").exists() or Path("endpoint").exists():
        raise RuntimeError("Incomplete broker directory")
    ca_key, private = keypair()
    ca = issue("grr-ca", ca_key.public_key(), None, ca_key)
    save("ca.key", private)
    save("ca.pem", ca.public_bytes(PEM))
    for name in ("broker", "operator"):
        key, private = keypair()
        cert = issue("grr-"+name, key.public_key(), ca, ca_key, name == "broker")
        save(name+".pem", private + cert.public_bytes(PEM))
    with socket.socket() as s, socket.socket() as c:
        s.bind(("127.0.0.1", 0))
        c.bind(("127.0.0.1", 0))
        addr, ctl = ["127.0.0.1:"+str(sock.getsockname()[1]) for sock in (s,c)]
    save("endpoint", addr.encode())
    config.write_text("\n".join([
        "process.roles=broker,controller", "node.id=1", "controller.quorum.voters=1@"+ctl,
        "listeners=TEAM://"+addr+",CONTROLLER://"+ctl, "advertised.listeners=TEAM://"+addr,
        "listener.security.protocol.map=TEAM:SSL,CONTROLLER:SSL",
        "controller.listener.names=CONTROLLER", "inter.broker.listener.name=TEAM",
        "listener.name.team.ssl.engine.factory.class=grr.TeamSslEngineFactory",
        "ssl.client.auth=required", "ssl.keystore.type=PEM", "ssl.truststore.type=PEM",
        "ssl.keystore.location="+str(HERE/"broker.pem"), "ssl.truststore.location="+str(HERE/"ca.pem"),
        "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
        "allow.everyone.if.no.acl.found=false", "super.users=User:CN=grr-broker;User:CN=grr-operator",
        "auto.create.topics.enable=false", "offsets.topic.replication.factor=1", "num.partitions=1",
        "offsets.topic.num.partitions=3", "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1", "log.dirs="+str(HERE/"data"), "log.retention.hours=168",
        "log.segment.bytes=33554432", "message.max.bytes=8388608",
        "group.initial.rebalance.delay.ms=500", "num.io.threads=2", "num.network.threads=2"
    ])+"\n")
    uid = subprocess.check_output([BINS/"kafka-storage.sh","random-uuid"],text=True).splitlines()[-1]
    subprocess.run([BINS/"kafka-storage.sh","format","-t",uid,"-c",config],check=True)


def configure_ingest():
    # Only the team consumer listener should limit the size of TLS records.
    config = Path("server.properties")
    rows = config.read_text().splitlines()
    if any("INGEST://" in row for row in rows):
        return
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:"+str(s.getsockname()[1])
    if any(addr in row for row in rows):
        raise RuntimeError("Port collision, retry before starting")
    extra = {"listeners":",INGEST://"+addr, "advertised.listeners":",INGEST://"+addr,
             "listener.security.protocol.map":",INGEST:SSL"}
    updated = [row+extra.get(row.partition("=")[0],"") for row in rows]
    tmp = config.with_suffix(".tmp")
    tmp.write_text("\n".join(updated)+"\n")
    tmp.replace(config)


def operator():
    lines = Path("server.properties").read_text().splitlines()
    advertised = next(row for row in lines if row.startswith("advertised.listeners="))
    addr = advertised.split("INGEST://")[1].split(",")[0]
    return dict(bootstrap_servers=addr, security_protocol="SSL",
                ssl_cafile="ca.pem", ssl_certfile="operator.pem", ssl_keyfile="operator.pem", ssl_check_hostname=True)


def provision(proc, roles):
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.admin.acl_resource import (ACL, ACLPermissionType, ACLOperation, ResourceType,
                                          ResourcePattern, ACLResourcePatternType)
    from kafka.errors import KafkaError
    for _ in range(50):
        if proc.poll() is not None:
            raise RuntimeError("Broker startup failed, inspect broker.log")
        try:
            admin = KafkaAdminClient(**operator(), api_version_auto_timeout_ms=2500, request_timeout_ms=8000)
            break
        except KafkaError:
            time.sleep(1)
    else:
        raise RuntimeError("Broker startup timed out")
    try:
        missing = set(TOPICS)-set(admin.list_topics())
        if missing:
            if Path("provisioned").exists():
                raise RuntimeError("Missing previously provisioned topic")
            admin.create_topics([NewTopic(t, 1, 1) for t in sorted(missing)])
        acls = []
        for role in sorted(roles):
            resources = [ResourcePattern(ResourceType.TOPIC,t) for t in TOPICS]
            resources.append(ResourcePattern(ResourceType.GROUP, role+"-", ACLResourcePatternType.PREFIXED))
            for resource in resources:
                acls.append(ACL("User:CN="+role, "*", ACLOperation.READ, ACLPermissionType.ALLOW, resource))
        result = admin.create_acls(acls)
        if result.get("failed"):
            raise RuntimeError("Kafka ACL provisioning failed")
        Path("provisioned").touch()
        print("BROKER_READY", Path("endpoint").read_text(), TOPICS, "read rules",len(acls), flush=True)
    finally:
        admin.close()


def enroll(sock, accounts):
    # Unix kernel supplies the peer UID. Only public keys cross the socket.
    ca = x509.load_pem_x509_certificate(Path("ca.pem").read_bytes())
    signer = ser.load_pem_private_key(Path("ca.key").read_bytes(),password=None)
    while True:
        conn,_ = sock.accept()
        with conn:
            try:
                _,uid,_ = struct.unpack("3i",conn.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))
                if uid not in accounts:
                    continue
                role = accounts[uid]
                conn.settimeout(3)
                with conn.makefile("rb") as req:
                    raw = req.readline(160)
                public = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), bytes.fromhex(raw.decode().strip()))
                cert = issue(role, public, ca, signer)
                info = dict(role=role, endpoint=Path("endpoint").read_text(), topics=TOPICS,
                            cert=cert.public_bytes(PEM).decode(), ca=ca.public_bytes(PEM).decode())
                conn.sendall(json.dumps(info).encode()+b"\n")
                print("READER_CERT", role, "24h", flush=True)
            except (ValueError, OSError):
                continue


def mirror():
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from contextlib import closing
    source = json.loads((LIVE/"client.json").read_text())
    opts = dict(enable_auto_commit=False, group_id=None, auto_offset_reset="none")
    parts = [TopicPartition(topic,0) for topic in TOPICS]
    with closing(KafkaConsumer(**source,**opts)) as src, closing(KafkaConsumer(**operator(),**opts)) as dst, \
         closing(KafkaProducer(**operator(),acks="all",retries=0,batch_size=8192,max_request_size=8388608)) as out:
        src.assign(parts)
        dst.assign(parts)
        starts, ends, pos = src.beginning_offsets(parts), src.end_offsets(parts), dst.end_offsets(parts)
        for part in parts:
            if not starts[part] <= pos[part] <= ends[part]:
                raise RuntimeError("Topic position out of range. Preserve logs and inspect both brokers.")
            src.seek(part,pos[part])
        last = None
        while True:
            batch = src.poll(timeout_ms=1000, max_records=300)
            for part, rows in batch.items():
                pending = []
                for r in rows:
                    if r.offset != pos[part] + len(pending):
                        raise RuntimeError("Source offset gap")
                    pending.append(out.send(r.topic, partition=0, key=r.key, value=r.value,
                                            headers=r.headers, timestamp_ms=r.timestamp))
                for ack in pending:
                    if ack.get(timeout=40).offset != pos[part]:
                        raise RuntimeError("Target offset diverged")
                    pos[part] += 1
            values = {p.topic:pos[p] for p in parts}
            if values != last:
                print("MIRRORED",values,flush=True)
                last = values
            tmp = Path("health.tmp")
            tmp.write_text(json.dumps(dict(utc=time.time(),end_offsets=values)))
            tmp.replace("health.json")


def serve():
    os.umask(0o077)
    if HERE.stat().st_mode & 0o077 or not (LIVE/"client.json").exists():
        raise RuntimeError("Use a private sibling directory of live-core-v1")
    lock = open("process.lock","w")
    fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
    accounts = {os.getuid():"grr-p1"}
    for i,name in enumerate(sys.argv[1:],2):
        accounts[pwd.getpwnam(name).pw_uid] = f"grr-p{i}"
    if len(accounts)!=4 or len(sys.argv)!=4:
        raise ValueError("Supply three distinct team logins in P2, P3, P4 order")
    roster = json.dumps(accounts,sort_keys=True)
    if not Path("roster").exists():
        save("roster",roster.encode())
    if Path("roster").read_text()!=roster:
        raise RuntimeError("Roster mismatch")
    os.environ.update(KAFKA_HEAP_OPTS="-Xms128m -Xmx384m -XX:ActiveProcessorCount=2",LOG_DIR=str(HERE/"logs"))
    classes = HERE / "team-classes"
    if not (classes/"grr/TeamSslEngineFactory.class").is_file():
        raise RuntimeError("Compile TeamSslEngineFactory.java first. See KAFKA.md")
    os.environ["CLASSPATH"] = str(classes)
    initialize()
    configure_ingest()
    with open("broker.log","a") as log, socket.socket(socket.AF_UNIX) as sock:
        proc = subprocess.Popen([BINS/"kafka-server-start.sh","server.properties"],stdout=log,stderr=subprocess.STDOUT)
        try:
            provision(proc,accounts.values())
            if SOCKET.is_socket() and SOCKET.lstat().st_uid == os.getuid():
                SOCKET.unlink()
            sock.bind(str(SOCKET))
            sock.listen(8)
            SOCKET.chmod(0o622)
            threading.Thread(target=enroll,args=(sock,accounts),daemon=True).start()
            while not Path("STOP").exists() and proc.poll() is None:
                worker = subprocess.Popen([sys.executable,"-u",__file__,"mirror"])
                while worker.poll() is None and proc.poll() is None and not Path("STOP").exists():
                    time.sleep(2)
                if worker.poll() is None:
                    worker.terminate()
                    worker.wait(timeout=15)
                else:
                    print("Mirror disconnected. Retrying in 20 s",flush=True)
                    time.sleep(20)
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=45)
            if SOCKET.is_socket() and SOCKET.lstat().st_uid == os.getuid():
                SOCKET.unlink()


if __name__ == "__main__":
    if sys.argv[1:]==["mirror"]:
        mirror()
    else:
        serve()
