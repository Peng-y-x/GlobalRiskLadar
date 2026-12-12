"""Enroll the current SSH user and test read-only Kafka from the NYU Dataproc master."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import pwd
import socket
import struct
import subprocess
import tempfile

OWNER = "yp2933_nyu_edu"
DEPS = "/user/" + OWNER + "/global-risk-radar/team-kafka-deps-v2"
JAR_SHA = "27d7e4d66e12d66583d0b48e739ffcfb631d05ff5a04fce99985cd3a38d5727e"
HOME = Path.home()/".grr-team-v1"


def enroll(v2=False):
    from cryptography.hazmat.primitives import serialization as ser
    from cryptography.hazmat.primitives.asymmetric import ec
    os.umask(0o077)
    HOME.mkdir(mode=0o700, exist_ok=True)
    if HOME.is_symlink() or HOME.stat().st_uid != os.getuid() or HOME.stat().st_mode & 0o077:
        raise PermissionError("The Kafka client directory must be private")
    uid = pwd.getpwnam(OWNER).pw_uid
    key = ec.generate_private_key(ec.SECP256R1())
    point = key.public_key().public_bytes(ser.Encoding.X962,ser.PublicFormat.CompressedPoint)
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(6)
        conn.connect(f"/tmp/grr-kafka-v2-{uid}.sock" if v2 else f"/tmp/grr-kafka-{uid}.sock")
        if struct.unpack("3i",conn.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1] != uid:
            raise PermissionError("Unexpected issuer UID")
        conn.sendall(point.hex().encode()+b"\n")
        data = conn.makefile("rb").readline(8192)
        if not data:
            raise PermissionError("Account not enrolled. Contact Person 1.")
    info = json.loads(data)
    ca, pem = HOME/"ca.pem", HOME/"reader.pem"
    private = key.private_bytes(ser.Encoding.PEM,ser.PrivateFormat.PKCS8,ser.NoEncryption())
    for path, value in ((ca,info["ca"].encode()),(pem,private+info["cert"].encode())):
        with tempfile.NamedTemporaryFile(dir=HOME,delete=False) as f:
            f.write(value)
        Path(f.name).replace(path)
    props = {"bootstrap.servers":info["endpoint"], "security.protocol":"SSL",
             "ssl.keystore.type":"PEM", "ssl.keystore.location":str(pem),
             "ssl.truststore.type":"PEM", "ssl.truststore.location":str(ca),
             "ssl.endpoint.identification.algorithm":"https", "enable.auto.commit":"false"}
    (HOME/"consumer.properties").write_text("".join(k+"="+v+"\n" for k,v in props.items()))
    opts = {"kafka."+k:v for k,v in props.items() if k!="enable.auto.commit"}
    opts.update({"subscribe":",".join(info["topics"]), "groupIdPrefix":info["role"]+"-spark",
                 "startingOffsets":"earliest","failOnDataLoss":"true",
                 "kafka.fetch.max.bytes":"12288","kafka.max.partition.fetch.bytes":"12288"})
    (HOME/"spark.json").write_text(json.dumps(opts))
    print("TEAM_PROFILE_OK", info["role"], info["endpoint"], "group prefix", info["role"]+"-",flush=True)
    return info


def jars():
    dest = HOME/"jars-v2"
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=HOME) as tmp:
            subprocess.run(["hdfs","dfs","-get",DEPS,tmp+"/connectors"],check=True)
            Path(tmp+"/connectors").rename(dest)
    files = sorted(dest.glob("*.jar"))
    h = hashlib.sha256()
    for file in files:
        with file.open("rb") as f:
            digest = hashlib.file_digest(f,"sha256").hexdigest()
        h.update(f"{digest}  {file.name}\n".encode())
    if len(files)!=4 or h.hexdigest()!=JAR_SHA:
        raise ValueError("Unverified Spark connector bundle")
    return ",".join(map(str,files))


def spark_test():
    from pyspark.sql import SparkSession, functions as F
    spark = SparkSession.builder.appName("grr-team-kafka-check").getOrCreate()
    try:
        options = json.loads((HOME/"spark.json").read_text())
        source = spark.readStream.format("kafka").options(**options).load()
        counts = {}
        def verify(batch, epoch):
            raw = F.unbase64(F.get_json_object(F.col("value").cast("string"),"$.raw_b64"))
            expected = F.get_json_object(F.col("value").cast("string"),"$.payload_sha256")
            summary = batch.groupBy("topic").agg(F.count("*").alias("n"),
                F.sum(F.when(F.sha2(raw,256)==expected,0).otherwise(1)).alias("bad"))
            for r in summary.collect():
                if r.bad:
                    raise ValueError("Invalid Kafka envelope hash")
                counts[r.topic] = counts.get(r.topic,0)+r.n
        with tempfile.TemporaryDirectory(dir=HOME) as checkpoint:
            query = (source.writeStream.foreachBatch(verify)
                     .option("checkpointLocation",Path(checkpoint).as_uri())
                     .trigger(availableNow=True).start())
            query.awaitTermination()
        if set(counts)!=set(options["subscribe"].split(",")):
            raise ValueError("Expected both topics")
        print("TEAM_SPARK_OK",spark.sparkContext.applicationId,counts,flush=True)
    finally:
        spark.stop()


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--legacy",dest="shared",action="store_false",help="Only for the retired master-local v1 mirror")
    p.add_argument("--spark",action="store_true",help="Run a one-time Structured Streaming read")
    p.add_argument("--worker",action="store_true",help=argparse.SUPPRESS)
    args=p.parse_args()
    if args.shared:
        HOME = Path.home()/".grr-team-v2"
    if args.worker:
        spark_test()
    else:
        enroll(v2=args.shared)
        if args.spark:
            subprocess.run(["spark-submit","--master","local[1]","--deploy-mode","client",
                "--driver-memory","640m","--conf","spark.ui.enabled=false",
                "--conf","spark.sql.catalogImplementation=in-memory","--conf","spark.sql.shuffle.partitions=2",
                "--conf","spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2",
                "--jars",jars(),str(Path(__file__).resolve()),"--worker",*([] if args.shared else ["--legacy"])],
                cwd=HOME,env=dict(os.environ, SPARK_LOCAL_IP="127.0.0.1"),check=True)
