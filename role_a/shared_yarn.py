"""Enroll on the master and run a private, checkpointed reader on YARN."""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import team_reader as reader

SRC = Path(__file__).resolve().parent
HOME = Path.home()/".grr-team-v2"
TEAM = "/user/yp2933_nyu_edu/global-risk-radar/team-2024-v1"


def delta_jars():
    target = HOME/"bundle"
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=HOME) as tmp:
            new = Path(tmp)/"download"
            subprocess.run(["hdfs","dfs","-get",TEAM,new],check=True)
            new.rename(target)
    manifest = (target/"SHA256SUMS").read_bytes()
    if hashlib.sha256(manifest).hexdigest()!="81af9a7aafb5752729794cfc6b702214c168e9d4559e22390ab9dd38cf171238":
        raise ValueError("Unexpected team bundle")
    expected = {name.removeprefix("./"):d for d,name in (line.split(None,1) for line in manifest.decode().splitlines())}
    result = []
    for name in ("delta-spark_2.12-3.3.3.jar","delta-storage-3.3.3.jar"):
        p = target/"tools"/name
        if hashlib.sha256(p.read_bytes()).hexdigest()!=expected["tools/"+name]:
            raise ValueError("Unverified Delta dependency")
        result.append(str(p))
    return result


def submit(a):
    os.umask(0o077)
    HOME.mkdir(mode=0o700,exist_ok=True)
    if HOME.is_symlink() or HOME.stat().st_uid!=os.getuid() or HOME.stat().st_mode & 0o077:
        raise PermissionError("Use a private directory")
    if not re.fullmatch(r"live|replay-[a-z0-9][a-z0-9-]{1,39}",a.source):
        raise ValueError("Use live or replay-<ID>")
    if a.fail_after_merge and a.source=="live":
        raise ValueError("Replay only")
    if not re.fullmatch(r"[a-z0-9-]{1,40}",a.query):
        raise ValueError("Invalid query name")
    feeds = sorted(set(a.feeds))
    topics = ",".join("grr-v2-"+a.source+"-"+f for f in feeds)
    root = f"/user/{getpass.getuser()}/global-risk-radar/shared-v2/{a.source}/{'-'.join(feeds)}/{a.query}"
    reader.HOME = HOME
    deps = ",".join([reader.jars(),*delta_jars()])
    with tempfile.TemporaryDirectory(dir=HOME) as tmp:
        wd = Path(tmp)
        reader.HOME = wd
        info = reader.enroll(v2=True)
        options = json.loads((wd/"spark.json").read_text())
        opts = {k:v for k,v in options.items() if k.startswith("kafka.")}
        opts["kafka.ssl.keystore.location"]="reader.pem"
        opts["kafka.ssl.truststore.location"]="ca.pem"
        config = wd/"kafka.json"
        config.write_text(json.dumps(opts))
        env = dict(os.environ,GRR_SPARK_KAFKA_CONFIG=str(config),GRR_GROUP_PREFIX=info["role"]+"-yarn")
        env.pop("SPARK_LOCAL_IP",None)
        cmd = ["spark-submit","--master","yarn","--deploy-mode","client","--num-executors","2",
               "--executor-cores","1","--driver-memory","768m","--executor-memory","1g",
               "--conf","spark.dynamicAllocation.enabled=false","--conf","spark.sql.shuffle.partitions=4",
               "--conf","spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 -XX:+UseSerialGC -XX:ReservedCodeCacheSize=96m",
               "--conf","spark.ui.enabled=false","--conf","spark.sql.catalogImplementation=in-memory",
               "--conf","spark.databricks.delta.snapshotPartitions=2",
               "--conf","spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
               "--conf","spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
               "--jars",deps,"--py-files",str(SRC/"bronze.py")+","+str(SRC/"stream.py")]
        if a.publish:
            if (getpass.getuser()!="yp2933_nyu_edu" or a.source!="live" or feeds!=["events","mentions"]
                    or a.query!="bronze-v1" or a.verify):
                raise ValueError("Reserved live publisher")
            cmd += ["--files","reader.pem,ca.pem",str(SRC/"shared_publish.py"),"worker",str(Path.cwd()),info["endpoint"],topics,root]
        elif a.verify:
            if not a.source.startswith("replay-"):
                raise ValueError("Use a bounded A09 run")
            cmd += [str(SRC/"verify_stream.py"),root,str(a.verify.resolve())]
        else:
            cmd += ["--files","reader.pem,ca.pem",str(SRC/"stream.py"),"--broker",info["endpoint"],
                    "--topics",topics,"--root",root,"--checkpoint",root+"/checkpoint"]
            if a.fail_after_merge:
                cmd.append("--fail-after-merge")
        print("SHARED_YARN_START",topics,root,flush=True)
        subprocess.run(cmd,env=env,cwd=wd,check=True)
        print("SHARED_YARN_OK",root,flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--source",default="live")
    cli.add_argument("--query",default="bronze-v1")
    cli.add_argument("--feeds",nargs="+",choices=["events","mentions","gkg"],default=["events","mentions"])
    cli.add_argument("--fail-after-merge",action="store_true")
    cli.add_argument("--publish",action="store_true",help=argparse.SUPPRESS)
    cli.add_argument("--verify",type=Path)
    submit(cli.parse_args())
