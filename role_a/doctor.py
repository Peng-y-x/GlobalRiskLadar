"""Report profile checks without echoing connection strings or credentials."""
import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit


def version(name):
    try: return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError: return None


def main(a):
    out=dict(profile=a.profile,os=platform.system(),architecture=platform.machine(),python=platform.python_version(),
             free_disk_bytes=shutil.disk_usage(".").free,pyarrow=version("pyarrow"),numpy=version("numpy"))
    out["fixture_compatible"]=sys.version_info[:2]==(3,11) and out["pyarrow"]=="16.1.0" and out["numpy"]=="1.26.4"
    if a.profile=="cluster":
        for name,cmd in {"spark":["spark-submit","--version"],"java":["java","-version"],"postgres":["psql","--version"]}.items():
            try:
                run=subprocess.run(cmd,text=True,capture_output=True,timeout=25)
                out[name]=" ".join((run.stdout+run.stderr).split())[:1500]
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
    print(json.dumps(out,indent=2))
    return 0 if out["fixture_compatible"] and out.get("cluster_compatible",True) else 1


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("profile",choices=["fixture","cluster"])
    p.add_argument("--pilot",type=Path)
    p.add_argument("--evidence",type=Path)
    a=p.parse_args()
    if a.profile=="cluster" and not a.pilot: p.error("cluster needs --pilot")
    raise SystemExit(main(a))
