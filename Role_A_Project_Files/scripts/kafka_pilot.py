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
                db=sqlite3.connect(wd/'sink.sqlite')
                db.execute('CREATE TABLE sink(id TEXT PRIMARY KEY, payload TEXT NOT NULL)')
                def consume(stop_early):
                    consumer=KafkaConsumer(*topics,bootstrap_servers=addr,group_id='pilot',auto_offset_reset='earliest',enable_auto_commit=False,max_poll_records=15)
                    processed=0
                    deadline=time.monotonic()+60
                    try:
                        while time.monotonic()<deadline:
                            for messages in consumer.poll(timeout_ms=1000).values():
                                for msg in messages:
                                    rec=json.loads(msg.value)
                                    assert msg.key.decode()==rec['key']
                                    db.execute('INSERT OR IGNORE INTO sink VALUES(?,?)',(rec['record_id'],rec['payload_sha256']))
                                    processed+=1
                                    if stop_early and processed==12:
                                        db.commit()
                                        return processed
                            db.commit()
                            if not stop_early and processed==len(records)+10:
                                consumer.commit()
                                for part in consumer.assignment():
                                    assert consumer.committed(part)==consumer.end_offsets([part])[part]
                                return processed
                        raise RuntimeError(f'Kafka timeout after {processed}')
                    finally: consumer.close(autocommit=False)
                first=consume(True)
                replayed=consume(False)
                expected={r['record_id']:r['payload_sha256'] for r in records}
                assert dict(db.execute('SELECT id,payload FROM sink'))==expected
                db.close()
                return f'KAFKA_PILOT_OK broker=3.1.0 topics=2 sent={len(records)+10} first_before_restart={first} redelivered_run={replayed} unique={len(expected)} offsets_reconciled=yes'
            finally:
                if broker.poll() is None:
                    os.killpg(broker.pid,signal.SIGTERM)
                    try: broker.wait(timeout=12)
                    except subprocess.TimeoutExpired:
                        os.killpg(broker.pid,signal.SIGKILL); broker.wait()

spark=SparkSession.builder.appName('risk-radar-isolated-kafka').getOrCreate()
try:
    print(spark.sparkContext.parallelize([1],1).map(exercise).collect()[0],spark.sparkContext.applicationId,flush=True)
finally: spark.stop()
