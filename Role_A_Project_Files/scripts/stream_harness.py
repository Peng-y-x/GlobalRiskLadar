import json, os, signal, socket, sqlite3, subprocess, tempfile, time
from pathlib import Path
from pyspark import SparkFiles
from pyspark.sql import SparkSession

def exercise(_):
    from kafka import KafkaProducer,KafkaConsumer
    from kafka.admin import KafkaAdminClient,NewTopic
    from kafka.errors import NoBrokersAvailable
    records=[json.loads(r) for r in Path(SparkFiles.get('replay-envelopes.jsonl')).read_text().splitlines()]
    tools=Path('/usr/lib/kafka/bin')
    def port():
        with socket.socket() as s:
            s.bind(('127.0.0.1',0))
            return s.getsockname()[1]
    with tempfile.TemporaryDirectory() as folder:
        wd=Path(folder); addr='127.0.0.1:'+str(port()); ctl='127.0.0.1:'+str(port())
        cfg=wd/'server.properties'
        cfg.write_text('\n'.join(['process.roles=broker,controller','node.id=1','controller.quorum.voters=1@'+ctl,'listeners=PLAINTEXT://'+addr+',CONTROLLER://'+ctl,'advertised.listeners=PLAINTEXT://'+addr,'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT','controller.listener.names=CONTROLLER','inter.broker.listener.name=PLAINTEXT','log.dirs='+str(wd/'data'),'offsets.topic.replication.factor=1','transaction.state.log.replication.factor=1','transaction.state.log.min.isr=1','group.initial.rebalance.delay.ms=0','num.partitions=1','auto.create.topics.enable=false'])+'\n')
        env={**os.environ,'KAFKA_HEAP_OPTS':'-Xms96m -Xmx256m','LOG_DIR':folder}
        cluster=subprocess.check_output([str(tools/'kafka-storage.sh'),'random-uuid'],env=env,text=True).strip().splitlines()[-1]
        subprocess.run([str(tools/'kafka-storage.sh'),'format','-t',cluster,'-c',str(cfg)],env=env,check=True,stdout=subprocess.DEVNULL)
        with (wd/'broker.log').open('w') as log:
            broker=subprocess.Popen([str(tools/'kafka-server-start.sh'),str(cfg)],stdout=log,stderr=subprocess.STDOUT,env=env,start_new_session=True)
            try:
                until=time.monotonic()+65
                while True:
                    if broker.poll() is not None: raise RuntimeError((wd/'broker.log').read_text()[-1800:])
                    try:
                        admin=KafkaAdminClient(bootstrap_servers=addr,request_timeout_ms=4000,api_version_auto_timeout_ms=1500)
                        break
                    except NoBrokersAvailable:
                        if time.monotonic()>until: raise
                        time.sleep(1)
                topics=['pilot-events','pilot-mentions']
                admin.create_topics([NewTopic(t,1,1) for t in topics])
                admin.close()
                producer=KafkaProducer(bootstrap_servers=addr,acks='all')
                for rec in records+records[:10]:
                    producer.send('pilot-'+rec['dataset'],key=rec['key'].encode(),value=json.dumps(rec).encode()).get(timeout=15)
                producer.close()
                import shutil
                (wd/'expected.json').write_text(json.dumps({r['record_id']:r['payload_sha256'] for r in records}))
                jars=[str(p.resolve()) for p in Path(SparkFiles.getRootDirectory()).glob('*.jar')]
                child=SparkFiles.get('stream_child.py')
                subenv={k:v for k,v in env.items() if k not in ('PYSPARK_GATEWAY_PORT','PYSPARK_GATEWAY_SECRET','SPARK_REMOTE','SPARK_CONNECT_MODE_ENABLED','PYTHONPATH','SPARK_YARN_MODE','SPARK_SUBMIT_OPTS','_PYSPARK_DRIVER_CONN_INFO_PATH')}
                subenv['SPARK_LOCAL_IP']='127.0.0.1'
                subenv['SPARK_LOCAL_DIRS']=str(wd/'spark-temp')
                command=['spark-submit','--master','local[1]','--deploy-mode','client','--driver-memory','1g','--conf','spark.ui.enabled=false','--conf','spark.sql.catalogImplementation=in-memory','--conf','spark.sql.warehouse.dir='+str(wd/'warehouse'),'--conf','spark.sql.shuffle.partitions=1','--conf','spark.databricks.delta.snapshotPartitions=1','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog','--jars',','.join(jars),child,addr,str(wd)]
                with (wd/'stream.log').open('w') as out:
                    child_result=subprocess.run(command,stdout=out,stderr=subprocess.STDOUT,env=subenv,timeout=320,cwd=wd)
                report=(wd/'stream.log').read_text(errors='replace')
                if child_result.returncode or 'STREAM_DELTA_OK' not in report:
                    lines=report.splitlines()
                    errors=[l[:450] for l in lines if not any(x in l for x in ['metrics=','GhfsGlobalStorageStatistics','GoogleHadoopOutputStream','GoogleCloudStorageImpl','RequestTracker','GcsMetadata']) and any(x in l for x in ['Exception','Caused by','Traceback','Error','Assertion','File "'])]
                    raise RuntimeError('CHILD_DIAG '+repr(errors[:12]+errors[-12:])[:8500])
                import io,zipfile
                buf=io.BytesIO()
                with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
                    for d in ('delta','checkpoint'):
                        for p in (wd/d).rglob('*'):
                            if p.is_file(): z.write(p,p.relative_to(wd))
                    z.write(wd/'expected.json','expected.json')
                return next(l for l in report.splitlines() if l.startswith('STREAM_DELTA_OK')),buf.getvalue()
            finally:
                if broker.poll() is None:
                    os.killpg(broker.pid,signal.SIGTERM)
                    try: broker.wait(timeout=12)
                    except subprocess.TimeoutExpired:
                        os.killpg(broker.pid,signal.SIGKILL); broker.wait()

spark=SparkSession.builder.appName('risk-radar-isolated-kafka').getOrCreate()
try:
    msg,archive=spark.sparkContext.parallelize([1],1).map(exercise).collect()[0]
    Path('streaming-proof.zip').write_bytes(archive)
    print(msg,spark.sparkContext.applicationId,flush=True)
finally: spark.stop()
