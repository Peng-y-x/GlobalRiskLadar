"""YARN executor owns a private test broker. Two independent spark-submit children share an HDFS checkpoint."""
import argparse
import contextlib
import json
import os
import signal
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

from pyspark import SparkFiles
from pyspark.sql import SparkSession


def run_executor(root):
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import KafkaTimeoutError, NodeNotReadyError, NoBrokersAvailable
    from producer import parser, run
    paths = Path(SparkFiles.getRootDirectory()).resolve()
    with tempfile.TemporaryDirectory() as folder, contextlib.ExitStack() as cleanup:
        wd = Path(folder)
        import bronze
        shutil.copyfile(bronze.__file__,wd/"bronze.py")
        for script in ("stream.py","verify_stream.py"):
            shutil.copyfile(paths/script,wd/script)
        env = {**os.environ, "KAFKA_HEAP_OPTS":"-Xms96m -Xmx256m", "LOG_DIR":folder}
        env.pop("JMX_PORT",None)
        log_config=wd/"log4j.properties"
        log_config.write_text("log4j.rootLogger=INFO, stdout\nlog4j.appender.stdout=org.apache.log4j.ConsoleAppender\nlog4j.appender.stdout.layout=org.apache.log4j.PatternLayout\nlog4j.appender.stdout.layout.ConversionPattern=%p %c %m%n\n")
        env["KAFKA_LOG4J_OPTS"]="-Dlog4j.configuration=file:"+str(log_config)
        child_env = {k:v for k,v in env.items() if k not in
                     ("PYSPARK_GATEWAY_PORT","PYSPARK_GATEWAY_SECRET","SPARK_REMOTE","SPARK_CONNECT_MODE_ENABLED",
                      "PYTHONPATH","SPARK_YARN_MODE","SPARK_SUBMIT_OPTS","_PYSPARK_DRIVER_CONN_INFO_PATH")}
        child_env.update(SPARK_LOCAL_IP="127.0.0.1", SPARK_LOCAL_DIRS=str(wd/"spark-temp"),PYTHONPATH=str(wd))
        def address():
            with socket.socket() as s:
                s.bind(("127.0.0.1",0))
                return "127.0.0.1:"+str(s.getsockname()[1])
        broker, ctl = address(), address()
        while ctl==broker:
            ctl=address()
        cfg = wd/"server.properties"
        cfg.write_text("\n".join(["process.roles=broker,controller","node.id=1","controller.quorum.voters=1@"+ctl,
             "listeners=PLAINTEXT://"+broker+",CONTROLLER://"+ctl,"advertised.listeners=PLAINTEXT://"+broker,
             "listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT","controller.listener.names=CONTROLLER",
             "inter.broker.listener.name=PLAINTEXT","log.dirs="+str(wd/"data"),"offsets.topic.replication.factor=1",
             "transaction.state.log.replication.factor=1","transaction.state.log.min.isr=1","num.partitions=1",
             "auto.create.topics.enable=false"])+"\n")
        bins = Path("course-kafka").resolve()/"bin"
        cluster = subprocess.check_output([bins/"kafka-storage.sh","random-uuid"],env=env,text=True).strip().splitlines()[-1]
        subprocess.run([bins/"kafka-storage.sh","format","-t",cluster,"-c",cfg],env=env,check=True,stdout=subprocess.DEVNULL)
        log = cleanup.enter_context((wd/"broker.log").open("w"))
        process = subprocess.Popen([bins/"kafka-server-start.sh",cfg],stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True)
        def stop():
            if process.poll() is None:
                os.killpg(process.pid,signal.SIGTERM)
                try: process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid,signal.SIGKILL)
                    process.wait()
        cleanup.callback(stop)
        for _ in range(65):
            try:
                admin = KafkaAdminClient(bootstrap_servers=broker,request_timeout_ms=4000,api_version_auto_timeout_ms=1500)
                break
            except (NoBrokersAvailable,NodeNotReadyError,KafkaTimeoutError):
                if process.poll() is not None:
                    raise RuntimeError("Private broker exited: "+(wd/"broker.log").read_text(errors="replace")[-2200:])
                time.sleep(1)
        else: raise RuntimeError("Private broker startup timed out")
        topics = ["grr-test-events","grr-test-mentions"]
        live_topics=["grr-live-test-events","grr-live-test-mentions"] if (paths/"live-drill.zip").is_file() else []
        admin.create_topics([NewTopic(t,1,1) for t in topics+live_topics]); admin.close()
        with zipfile.ZipFile(paths/"drill-input.zip") as arc:
            arc.extractall(wd/"inputs")
        args = parser().parse_args(["replay","--manifest",str(wd/"inputs"/"manifest.txt"),"--archives",str(wd/"inputs"),
              "--state",str(wd/"send.sqlite"),"--start","2024-03-25T00:00:00Z","--end","2024-03-25T01:15:00Z",
              "--run-id","five-slot-proof","--release","20240325-first-5","--topic-prefix","grr-test","--speed","3600",
              "--max-rate","300","--limit-per-file","10","--broker",broker])
        p = KafkaProducer(bootstrap_servers=broker,acks="all")
        cleanup.callback(p.close)
        expected, duplicate, offsets = {}, [], []
        def send(topic,key,row):
            ack = p.send(topic,key=key,value=json.dumps(row).encode()).get(timeout=30)
            offsets.append([topic,ack.partition,ack.offset])
            return ack.partition,ack.offset
        def observe(topic,key,row):
            result = send(topic,key,row)
            expected[row["record_id"]] = row["payload_sha256"]
            if len(duplicate)<10: duplicate.append((topic,key,row))
            return result
        metrics = run(args,observe)
        if metrics["acknowledged"]!=100 or len(expected)!=100: raise ValueError(metrics)
        for item in duplicate: send(*item)
        p.flush()
        (wd/"expected.json").write_text(json.dumps({"hashes":expected,"offsets":offsets}))
        live=None
        if live_topics:
            live_dir=wd/"live"
            with zipfile.ZipFile(paths/"live-drill.zip") as arc: arc.extractall(live_dir)
            bounds=json.loads((live_dir/"bounds.json").read_text())
            live_args=parser().parse_args(["live","--manifest",str(live_dir/"manifest.txt"),"--archives",str(live_dir),
                 "--state",str(wd/"live.sqlite"),"--start",bounds["start"],"--end",bounds["end"],"--run-id","live-probe",
                 "--release","live-"+bounds["start"],"--topic-prefix","grr-live-test","--broker",broker,"--max-rate","500"])
            live=run(live_args,send)
            if live["acknowledged"]!=sum(bounds["rows"].values()) or live["failed"] or live["missing"]: raise ValueError(live)
            p.flush()
        jars = ",".join(str(f) for f in paths.glob("*.jar"))
        base = ["spark-submit","--master","local[1]","--deploy-mode","client","--driver-memory","1g","--conf","spark.ui.enabled=false",
            "--conf","spark.sql.catalogImplementation=in-memory","--conf","spark.sql.shuffle.partitions=1",
            "--conf","spark.databricks.delta.snapshotPartitions=1","--conf","spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
            "--conf","spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog","--jars",jars,
            "--py-files",str(wd/"bronze.py")]
        stream = [str(wd/"stream.py"),"--broker",broker,"--topics",",".join(topics),"--root",root]
        for label, cmd in (("crash",stream+["--fail-after-merge"]),("restart",stream),
                           ("verify",[str(wd/"verify_stream.py"),root,str(wd/"expected.json")])):
            dest = wd/(label+".log")
            with dest.open("w") as out:
                rc = subprocess.run(base+cmd,stdout=out,stderr=subprocess.STDOUT,env=child_env,cwd=wd,timeout=420).returncode
            report = dest.read_text(errors="replace")
            if label=="crash" and rc and "DRILL_POST_MERGE_PRE_CHECKPOINT" in report: continue
            if not rc and label!="crash": continue
            errors = [line[:350] for line in report.splitlines() if any(x in line for x in ("Error","Exception","Traceback","Caused by","File \"")) and "GoogleCloud" not in line]
            tail = [line[:280] for line in report.splitlines() if "GoogleCloud" not in line][-8:]
            raise RuntimeError(f"{label} rc={rc} {errors[-12:]} tail={tail}")
        result = next(s for s in report.splitlines() if s.startswith("STREAM_RECONCILED "))
        return dict(reconciliation=json.loads(result.split(" ",1)[1]),producer=metrics,live_producer=live,broker_scope="private YARN executor",
                    recovery="new spark-submit process",root=root)


if __name__=="__main__":
    spark = SparkSession.builder.appName("grr-private-broker-recovery").getOrCreate()
    root = sys.argv[1]
    try:
        result = spark.sparkContext.parallelize([root],1).map(run_executor).collect()[0]
        result["application_id"] = spark.sparkContext.applicationId
        Path("stream-result.json").write_text(json.dumps(result,indent=2)+"\n")
        print("STREAM_DRILL_OK",json.dumps(result),flush=True)
    finally:
        spark.stop()
