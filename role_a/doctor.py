"""Report profile checks without echoing connection strings or credentials."""
import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import re
import uuid
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit


def version(name):
    try: return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError: return None


def shared_checks(a, out):
    """Exercise the active bundles and private peer endpoint without printing credentials."""
    import team_reader
    checks = {}
    def attempt(label, action):
        try:
            action()
        except Exception as exc:
            checks[label] = type(exc).__name__
        else:
            checks[label] = "ok"
    def local_jars():
        files = sorted((Path.home()/".grr-team-v2/jars-v2").glob("*.jar"))
        h = hashlib.sha256()
        for f in files:
            h.update((hashlib.sha256(f.read_bytes()).hexdigest()+"  "+f.name+chr(10)).encode())
        if len(files)!=4 or h.hexdigest()!=team_reader.JAR_SHA:
            raise ValueError("Unverified current reader JARs")
    def pg():
        subprocess.run(["bash",str(Path(__file__).with_name("team_db.sh")),"check",str(a.member)],
                       check=True,capture_output=True,timeout=15)
    def storage():
        import pyarrow.fs as fs
        import getpass
        h=fs.HadoopFileSystem("default",0)
        path="/user/"+getpass.getuser()+"/global-risk-radar/doctor-"+uuid.uuid4().hex
        h.create_dir(path)
        try:
            with h.open_output_stream(path+"/pending") as writer:
                writer.write(b"grr-check")
            h.move(path+"/pending",path+"/ready")
            with h.open_input_stream(path+"/ready") as f:
                if f.read()!=b"grr-check":
                    raise ValueError("HDFS readback")
        finally:
            h.delete_dir(path)
    def brokers():
        import ssl
        endpoints=os.environ["GRR_KAFKA_BOOTSTRAP"].split(",")
        if len(endpoints)!=3 or len(set(endpoints))!=3:
            raise ValueError("Expected three brokers")
        home=Path.home()/".grr-team-v2"
        client=ssl.create_default_context(cafile=str(home/"ca.pem"))
        client.load_cert_chain(home/"reader.pem")
        for x in endpoints:
            host,port=x.rsplit(":",1)
            with socket.create_connection((host,int(port)),timeout=4) as s:
                with client.wrap_socket(s,server_hostname=host) as tls:
                    if not tls.getpeercert():
                        raise ValueError("No peer")
    for key,fn in [("kafka_team_bundle",local_jars),("postgres_peer",pg),
                   ("kafka_three_tls",brokers),("hdfs_write_rename_read",storage)]:
        attempt(key,fn)
    out["shared_checks"]=checks
    return all(value=="ok" for value in checks.values())


def main(a):
    out=dict(profile=a.profile,os=platform.system(),architecture=platform.machine(),python=platform.python_version(),
             free_disk_bytes=shutil.disk_usage(".").free,pyarrow=version("pyarrow"),numpy=version("numpy"))
    out["fixture_compatible"]=sys.version_info[:2]==(3,11) and out["pyarrow"]=="16.1.0" and out["numpy"]=="1.26.4"
    if a.profile=="cluster":
        for name,cmd in {"spark":["spark-submit","--version"],"java":["java","-version"],"postgres":["psql","--version"]}.items():
            try:
                run=subprocess.run(cmd,text=True,capture_output=True,timeout=25)
                data = " ".join((run.stdout+run.stderr).split())
                matched = re.search({"spark":r"version (\d+\.\d+\.\d+).*?Scala version (\d+\.\d+\.\d+)",
                                    "java":r'version "(\d+[.\d]+)',"postgres":r"PostgreSQL\) ([.\d]+)"}[name],data)
                out[name]=" ".join(matched.groups()) if matched and run.returncode==0 else None
            except (OSError,subprocess.TimeoutExpired): out[name]=None
        recorded=Path(__file__).resolve().parents[1]/"Role_A_Project_Files"
        if a.evidence: recorded=a.evidence
        checks={}
        for row in (recorded/"delta-jars.sha256").read_text().splitlines():
            digest,name=row.split()
            f=a.pilot/name
            checks[f.name]=f.exists() and hashlib.sha256(f.read_bytes()).hexdigest()==digest
        for row in (recorded/"streaming-deps.sha256").read_text().splitlines():
            name,digest=row.split()
            f=a.pilot/"stream-deps"/name
            checks[name]=f.exists() and hashlib.sha256(f.read_bytes()).hexdigest()==digest
        out["connector_hashes"]=checks
        out["cluster_compatible"]=bool(all(checks.values()) and "3.5.3" in (out["spark"] or "") and
                                        "2.12.18" in out["spark"] and "11." in (out["java"] or ""))
    for env,port in (("DATABASE_URL",5432),("GRR_KAFKA_BOOTSTRAP",9092)):
        raw=os.environ.get(env)
        if not raw: out[env]="unconfigured"; continue
        try:
            target=urlsplit(raw.split(",")[0] if "://" in raw else "//"+raw.split(",")[0])
            with socket.create_connection((target.hostname,target.port or port),timeout=3): pass
            out[env]="reachable"
        except (ValueError,OSError): out[env]="unreachable"
    member=getattr(a,"member",None)
    shared_ok=shared_checks(a,out) if member else True
    if member and out["shared_checks"]["postgres_peer"]=="ok":
        out["postgres_transport"]="unix-peer"
    print(json.dumps(out,indent=2))
    return 0 if shared_ok and out["fixture_compatible"] and out.get("cluster_compatible",True) else 1


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("profile",choices=["fixture","cluster"])
    p.add_argument("--pilot",type=Path)
    p.add_argument("--evidence",type=Path)
    p.add_argument("--member",type=int,choices=range(1,5),help="Also check shared PostgreSQL, Kafka and HDFS")
    a=p.parse_args()
    if a.profile=="cluster" and not a.pilot: p.error("cluster needs --pilot")
    raise SystemExit(main(a))
