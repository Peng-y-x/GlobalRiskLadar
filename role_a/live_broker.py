"""A single private course broker on loopback, with persistent storage across restarts."""
import contextlib
import json
import os
import secrets
import socket
import subprocess
import time
from pathlib import Path

PREFIX = "grr-live-core-v1"
TOPICS = [PREFIX + "-" + feed for feed in ("events", "mentions")]


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


@contextlib.contextmanager
def broker():
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import KafkaError
    bins = Path("/usr/lib/kafka/bin")
    env = dict(os.environ, KAFKA_HEAP_OPTS="-Xms96m -Xmx256m -XX:ActiveProcessorCount=2",
               LOG_DIR=str(Path.cwd()))
    env.pop("JMX_PORT", None)
    log = Path("broker-log4j.properties")
    log.write_text("log4j.rootLogger=WARN, out\nlog4j.appender.out=org.apache.log4j.ConsoleAppender\n"
                   "log4j.appender.out.layout=org.apache.log4j.PatternLayout\n"
                   "log4j.appender.out.layout.ConversionPattern=%p %c %m%n\n")
    env["KAFKA_LOG4J_OPTS"] = "-Dlog4j.configuration=file:" + str(log.resolve())
    cfg = Path("server.properties")
    if not cfg.exists():
        if Path("kafka-data").exists() or Path("start.utc").exists():
            raise RuntimeError("Missing configuration for existing live state")
        addr, ctl = address(), address()
        while addr == ctl:
            ctl = address()
        password = secrets.token_hex(32)
        login = ('org.apache.kafka.common.security.plain.PlainLoginModule required '
                 f'username="grr" password="{password}"')
        Path("client.json").write_text(json.dumps(dict(bootstrap_servers=addr,
            security_protocol="SASL_PLAINTEXT", sasl_mechanism="PLAIN",
            sasl_plain_username="grr", sasl_plain_password=password)))
        Path("spark-client.json").write_text(json.dumps({"kafka.security.protocol": "SASL_PLAINTEXT",
            "kafka.sasl.mechanism": "PLAIN", "kafka.sasl.jaas.config": login + ";"}))
        cfg.write_text("\n".join([
            "process.roles=broker,controller", "node.id=1", "controller.quorum.voters=1@" + ctl,
            "listeners=PRIVATE://" + addr + ",CONTROLLER://" + ctl,
            "advertised.listeners=PRIVATE://" + addr,
            "listener.security.protocol.map=PRIVATE:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT",
            "controller.listener.names=CONTROLLER", "inter.broker.listener.name=PRIVATE",
            "sasl.enabled.mechanisms=PLAIN", "sasl.mechanism.inter.broker.protocol=PLAIN",
            "listener.name.private.plain.sasl.jaas.config=" + login + f' user_grr="{password}";',
            "log.dirs=" + str(Path("kafka-data").resolve()), "log.retention.hours=168",
            "log.segment.bytes=33554432", "offsets.topic.replication.factor=1",
            "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1",
            "auto.create.topics.enable=false", "num.partitions=1", "message.max.bytes=8388608"
        ]) + "\n")
        uid = subprocess.check_output([bins/"kafka-storage.sh", "random-uuid"], env=env, text=True)
        subprocess.run([bins/"kafka-storage.sh", "format", "-t", uid.strip().splitlines()[-1],
                        "-c", cfg], env=env, check=True)
    if not Path("kafka-data/meta.properties").is_file():
        raise RuntimeError("Kafka state missing. Inspect it before recovery.")
    opts = json.loads(Path("client.json").read_text())
    with open("broker.log", "a") as out:
        proc = subprocess.Popen([bins/"kafka-server-start.sh", cfg], stdout=out,
                                stderr=subprocess.STDOUT, env=env)
        try:
            for _ in range(45):
                if proc.poll() is not None:
                    raise RuntimeError("Broker stopped. Inspect broker.log.")
                try:
                    admin = KafkaAdminClient(**opts, request_timeout_ms=5000,
                                             api_version_auto_timeout_ms=2000)
                    break
                except KafkaError:
                    time.sleep(1)
            else:
                raise RuntimeError("Broker startup timed out")
            try:
                missing = set(TOPICS) - set(admin.list_topics())
                if missing and Path("start.utc").exists():
                    raise RuntimeError("Existing topics lost. Preserve the checkpoint.")
                if missing:
                    admin.create_topics([NewTopic(t, 1, 1) for t in sorted(missing)])
            finally:
                admin.close()
            yield opts, proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=45)
