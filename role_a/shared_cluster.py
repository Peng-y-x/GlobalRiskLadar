"""NYU shared Kafka v2. Run only in a private, persistent owner directory."""
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import pwd
import shutil
import socket
import subprocess
import sys
import threading
import time
from contextlib import closing, ExitStack

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.admin.acl_resource import (ACL, ACLFilter, ACLPermissionType as Permission,
    ACLOperation as Op, ResourceType as Type, ResourcePattern as Pattern,
    ACLResourcePatternType as Match, ResourcePatternFilter as Filter)
from kafka.errors import KafkaError
import team_kafka as base

ROOT = Path.cwd()
BIN = ROOT/"kafka_2.13-3.9.2/bin"
SOCK = Path(f"/tmp/grr-kafka-v2-{os.getuid()}.sock")
LIVE = "grr-v2-live"
FEEDS = {"events":8,"mentions":8,"gkg":4}
DLQ = "grr-v2-dlq"
PROOF = "grr-v2-replay-a09"
TOPICS = {f"{ns}-{f}":n for ns in [LIVE, PROOF] for f,n in FEEDS.items()}
TOPICS[DLQ] = 3
ROLES = ["grr-p"+str(i) for i in range(1,5)]


def save(name, data):
    base.save(name, data.encode() if isinstance(data,str) else data)


def initialize():
    paths = [ROOT/f"node-{i}" for i in range(1,4)]
    if Path("initialized").exists():
        for path in paths:
            if not (path/"data/meta.properties").is_file():
                raise RuntimeError("Missing broker state. Never reformat in place.")
        return paths
    if any(p.exists() for p in paths) or Path("ca.key").exists():
        raise RuntimeError("Partial initialization. Inspect before proceeding.")
    host = socket.gethostbyname(socket.getfqdn())
    if not ipaddress.ip_address(host).is_private or ipaddress.ip_address(host).is_loopback:
        raise RuntimeError("Expected the private Dataproc master interface")
    with ExitStack() as group:
        def addr(h):
            s = group.enter_context(socket.socket())
            s.bind((h,0))
            return h+":"+str(s.getsockname()[1])
        team = [addr(host) for p in paths]
        ctl = [addr("127.0.0.1") for p in paths]
        internal = [addr("127.0.0.1") for p in paths]
    save("endpoint", ",".join(team))
    save("internal", ",".join(internal))
    key, raw = base.keypair()
    ca = base.issue("grr-v2-ca",key.public_key(),None,key)
    save("ca.key",raw)
    save("ca.pem",ca.public_bytes(base.PEM))
    for name in ("operator","broker","producer"):
        private, raw = base.keypair()
        cert = base.issue("grr-"+name, private.public_key(),ca,key,name=="broker")
        if name=="broker":
            b = (x509.CertificateBuilder().subject_name(cert.subject).issuer_name(ca.subject)
                 .public_key(private.public_key()).serial_number(cert.serial_number)
                 .not_valid_before(cert.not_valid_before_utc).not_valid_after(cert.not_valid_after_utc))
            for ext in cert.extensions:
                value = ext.value
                if isinstance(value,x509.SubjectAlternativeName):
                    value = x509.SubjectAlternativeName([*value,x509.IPAddress(ipaddress.ip_address(host))])
                b = b.add_extension(value,ext.critical)
            cert = b.sign(key,hashes.SHA256())
        save(name+".pem", raw+cert.public_bytes(base.PEM))
    uuid = subprocess.check_output([BIN/"kafka-storage.sh","random-uuid"],text=True).splitlines()[-1]
    save("cluster-id",uuid)
    voters = ",".join(f"{i+1}@{a}" for i,a in enumerate(ctl))
    for i,p in enumerate(paths):
        p.mkdir()
        config = p/"server.properties"
        save(config, "\n".join([
            "process.roles=broker,controller", f"node.id={i+1}", "controller.quorum.voters="+voters,
            f"listeners=TEAM://{team[i]},INTERNAL://{internal[i]},CONTROLLER://{ctl[i]}",
            f"advertised.listeners=TEAM://{team[i]},INTERNAL://{internal[i]}",
            "listener.security.protocol.map=TEAM:SSL,INTERNAL:SSL,CONTROLLER:SSL",
            "controller.listener.names=CONTROLLER","inter.broker.listener.name=INTERNAL",
            "listener.name.team.ssl.engine.factory.class=grr.TeamSslEngineFactory",
            "ssl.client.auth=required","ssl.keystore.type=PEM","ssl.truststore.type=PEM",
            "ssl.keystore.location="+str(ROOT/"broker.pem"),"ssl.truststore.location="+str(ROOT/"ca.pem"),
            "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            "allow.everyone.if.no.acl.found=false","super.users=User:CN=grr-broker;User:CN=grr-operator",
            "log.dirs="+str(p/"data"),"log.retention.hours=168","log.segment.bytes=33554432",
            "log.roll.hours=12","message.max.bytes=8388608","replica.fetch.max.bytes=8388608",
            "auto.create.topics.enable=false","default.replication.factor=3","min.insync.replicas=2",
            "unclean.leader.election.enable=false","offsets.topic.replication.factor=3",
            "offsets.topic.num.partitions=8","transaction.state.log.replication.factor=3",
            "transaction.state.log.min.isr=2","transaction.state.log.num.partitions=8",
            "num.io.threads=3","num.network.threads=2","group.initial.rebalance.delay.ms=500"
        ])+"\n")
        subprocess.run([BIN/"kafka-storage.sh","format","-t",uuid,"-c",config],check=True)
    save("initialized",uuid)
    return paths


def client(role="operator"):
    cert = str(ROOT/(role+".pem"))
    return dict(bootstrap_servers=Path("internal").read_text().split(","), security_protocol="SSL",
                ssl_cafile=str(ROOT/"ca.pem"),ssl_certfile=cert,ssl_keyfile=cert,ssl_check_hostname=True)


def grants():
    for role in ROLES:
        for kind,prefix in [(Type.TOPIC,"grr-v2-"),(Type.GROUP,role+"-")]:
            yield ACL("User:CN="+role,"*",Op.READ,Permission.ALLOW,Pattern(kind,prefix,Match.PREFIXED))
    for op in (Op.WRITE, Op.DESCRIBE):
        yield ACL("User:CN=grr-producer","*",op,Permission.ALLOW,Pattern(Type.TOPIC,"grr-v2-",Match.PREFIXED))


def ensure(admin, topics):
    existing = set(admin.list_topics())
    missing = [NewTopic(t,n,3,topic_configs={"min.insync.replicas":"2","retention.ms":"604800000"})
               for t,n in topics.items() if t not in existing]
    if missing:
        if Path("ready").exists() and any(t.name in TOPICS for t in missing):
            raise RuntimeError("An established topic disappeared")
        admin.create_topics(missing)
    for attempt in range(45):
        desc = admin.describe_topics(list(topics))
        if (len(desc)==len(topics) and all(len(t["partitions"])==topics[t["topic"]] and
            all(len(p["replicas"])==len(p["isr"])==3 and p["leader"]>0 for p in t["partitions"])
            for t in desc)):
            return desc
        time.sleep(1)
    raise RuntimeError("Replica or partition check failed")


def provision():
    for i in range(60):
        try:
            with closing(KafkaAdminClient(**client(),request_timeout_ms=12000)) as admin:
                if len(admin.describe_cluster()["brokers"])!=3:
                    time.sleep(1)
                    continue
                ensure(admin,TOPICS)
                rules = list(grants())
                if admin.create_acls(rules).get("failed"):
                    raise RuntimeError("ACL creation failed")
                f = ACLFilter(None,None,Op.ANY,Permission.ANY,Filter(Type.ANY,None,Match.ANY))
                def sig(a):
                    p = a.resource_pattern
                    return (a.principal,a.host,a.operation,a.permission_type,p.resource_type,p.resource_name,p.pattern_type)
                for retry in range(15):
                    actual = admin.describe_acls(f)[0]
                    diff = set(map(sig,rules)) ^ set(map(sig,actual))
                    if not diff:
                        break
                    time.sleep(1)
                else:
                    raise RuntimeError(f"Unexpected grants {diff}")
                Path("ready").touch()
                print("QUORUM_OK 3 brokers, RF=3, minISR=2, ACLs",len(actual),flush=True)
                return
        except KafkaError as e:
            print("Waiting for quorum",type(e).__name__,flush=True)
            time.sleep(2)
    raise RuntimeError("No quorum")


def serve(names):
    os.umask(0o077)
    if ROOT.stat().st_mode & 0o077 or Path("STOP").exists():
        raise RuntimeError("Check private owner directory and STOP marker")
    lock = open("supervisor.lock","a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    accounts = {os.getuid():ROLES[0]}
    accounts.update({pwd.getpwnam(name).pw_uid:role for name,role in zip(names,ROLES[1:])})
    if len(accounts)!=4 or len(names)!=3:
        raise ValueError("Provide distinct P2, P3, P4 logins")
    roster = json.dumps(accounts,sort_keys=True)
    if not Path("roster").exists():
        save("roster",roster)
    if Path("roster").read_text()!=roster:
        raise RuntimeError("Roster changed")
    os.environ.update(CLASSPATH=str(ROOT/"team-classes"),KAFKA_HEAP_OPTS="-Xms128m -Xmx448m -XX:ActiveProcessorCount=2")
    paths = initialize()
    workers = {}
    def launch(p):
        with (p/"broker.log").open("a") as log:
            workers[p] = subprocess.Popen([BIN/"kafka-server-start.sh",p/"server.properties"],
                env=dict(os.environ,LOG_DIR=str(p/"logs")),stdout=log,stderr=subprocess.STDOUT)
        (p/"pid").write_text(str(workers[p].pid))
    with socket.socket(socket.AF_UNIX) as sock:
        try:
            for p in paths:
                launch(p)
            provision()
            if SOCK.is_socket() and SOCK.lstat().st_uid==os.getuid():
                SOCK.unlink()
            sock.bind(str(SOCK))
            sock.listen(8)
            SOCK.chmod(0o622)
            base.TOPICS = [LIVE+"-events",LIVE+"-mentions"]
            threading.Thread(target=base.enroll,args=(sock,accounts),daemon=True).start()
            print("TEAM_READY",Path("endpoint").read_text(),flush=True)
            while not Path("STOP").exists():
                for p in paths:
                    proc = workers[p]
                    if proc.poll() is not None and not (p/"PAUSE").exists():
                        print("Restarting",p.name,flush=True)
                        launch(p)
                Path("heartbeat").write_text(str(time.time()))
                time.sleep(5)
        finally:
            for proc in workers.values():
                if proc.poll() is None:
                    proc.terminate()
            for proc in workers.values():
                proc.wait(timeout=60)
            if SOCK.is_socket() and SOCK.lstat().st_uid==os.getuid():
                SOCK.unlink()


if __name__=="__main__":
    serve(sys.argv[1:])
