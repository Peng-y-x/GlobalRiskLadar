"""NYU-only bounded integration: private Kafka -> Bronze CDF -> B10 recovery.

Uses installed course Kafka, six hash-pinned Spark connector JARs, a new HDFS
namespace and separate spark-submit processes. Stops only its own broker at exit.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import zipfile

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'scripts'))
from check_a09_intraday import pinned_rows

KAFKA_JARS=[('org.apache.spark','spark-sql-kafka-0-10_2.12','3.5.3','195a2bb70a614d75cf81530ead790b20d9c1e7d4ae5b424048d0e0c41c14dc9c'),
 ('org.apache.spark','spark-token-provider-kafka-0-10_2.12','3.5.3','bcdeb0839671c9032d07be21d19b02faaa556369a7b3ab1a568ce34071b6ce53'),
 ('org.apache.kafka','kafka-clients','3.4.1','9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6'),
 ('org.apache.commons','commons-pool2','2.11.1','ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83')]

def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()

def address():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return '127.0.0.1:'+str(s.getsockname()[1])

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--work',type=Path,required=True);p.add_argument('--snapshot',type=Path,required=True)
    p.add_argument('--root',required=True);p.add_argument('--code-sha256',required=True);p.add_argument('--delta-jars',type=Path,required=True)
    p.add_argument('--expected-scores',type=Path,required=True);p.add_argument('--endpoints',type=Path,required=True);a=p.parse_args()
    work=a.work.resolve();work.mkdir(parents=True,exist_ok=True);jar_dir=work/'jars';jar_dir.mkdir(exist_ok=False)
    stages=[];record=dict(status='RUNNING',root=a.root,scope='isolated loopback broker on Dataproc master; actual Spark local[2] processes',
        code_archive_sha256=a.code_sha256,stages=stages,alerts_enabled=False)
    (work/'run.json').write_text(json.dumps(record,indent=2)+'\n')
    for group,name,version,expected in KAFKA_JARS:
        file=name+'-'+version+'.jar';url='https://repo.maven.apache.org/maven2/'+group.replace('.','/')+'/'+name+'/'+version+'/'+file
        with urllib.request.urlopen(url,timeout=60) as response:(jar_dir/file).write_bytes(response.read())
        if sha(jar_dir/file)!=expected:raise ValueError('Spark/Kafka connector digest mismatch: '+file)
    import shutil
    for name in ('delta-spark_2.12-3.3.3.jar','delta-storage-3.3.3.jar'):shutil.copy2(a.delta_jars/name,jar_dir/name)
    expected_delta={Path(name).name:checksum for checksum,name in (line.split() for line in (ROOT/'Role_A_Project_Files/delta-jars.sha256').read_text().splitlines())}
    for name in ('delta-spark_2.12-3.3.3.jar','delta-storage-3.3.3.jar'):
        if name not in expected_delta or sha(jar_dir/name)!=expected_delta[name]:raise ValueError('Unpinned Delta JAR: '+name)
    record['jars_sha256']={p.name:sha(p) for p in jar_dir.iterdir()}
    with zipfile.ZipFile(work/'grr-code.zip','x',compression=zipfile.ZIP_DEFLATED) as archive:
        for path in (ROOT/'src/grr').rglob('*.py'):archive.write(path,str(path.relative_to(ROOT/'src')))
    env={k:v for k,v in os.environ.items() if k not in ('PYSPARK_GATEWAY_PORT','PYSPARK_GATEWAY_SECRET','SPARK_REMOTE','SPARK_CONNECT_MODE_ENABLED','_PYSPARK_DRIVER_CONN_INFO_PATH','JMX_PORT')}
    env.update(PYTHONPATH=os.pathsep.join([str(work/'deps'),str(ROOT/'src'),str(ROOT/'role_a')]),PYSPARK_PYTHON=sys.executable)
    env.pop('PYSPARK_DRIVER_PYTHON',None)
    base=['spark-submit','--master','local[2]','--deploy-mode','client','--driver-memory','1g','--conf','spark.ui.enabled=false',
        '--conf','spark.sql.catalogImplementation=in-memory','--conf','spark.sql.shuffle.partitions=2','--conf','spark.databricks.delta.snapshotPartitions=1',
        '--conf','spark.sql.session.timeZone=UTC','--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension',
        '--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog',
        '--jars',','.join(str(p) for p in jar_dir.glob('*.jar')),'--py-files',','.join([str(work/'grr-code.zip'),str(ROOT/'role_a/bronze.py'),str(ROOT/'role_a/stream.py')])]
    def run(label,script,args,fail_marker=None):
        log=work/(label+'.log');start=time.monotonic()
        with log.open('w',encoding='utf-8') as output:
            process=subprocess.Popen(base+[str(ROOT/'scripts'/script)]+list(args),stdout=output,stderr=subprocess.STDOUT,env=env,start_new_session=True,cwd=work)
            try:rc=process.wait(timeout=600)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid,signal.SIGTERM)
                try:process.wait(timeout=20)
                except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait()
                raise RuntimeError('Timed out own task process: '+label)
        text=log.read_text(encoding='utf-8',errors='replace')
        stages.append(dict(label=label,exit_code=rc,seconds=time.monotonic()-start,log=log.name,sha256=sha(log)))
        (work/'run.json').write_text(json.dumps(record,indent=2)+'\n')
        if fail_marker:
            if rc==0 or fail_marker not in text:raise RuntimeError('Expected fault was not observed: '+label+' '+text[-1200:])
        elif rc:raise RuntimeError('Spark stage failed: '+label+' '+text[-1800:])
        print('GRR_PRIVATE_STAGE_OK '+json.dumps(stages[-1]),flush=True)
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient,NewTopic
    from kafka.errors import NoBrokersAvailable,KafkaTimeoutError,NodeNotReadyError
    broker,control=address(),address()
    while broker==control:control=address()
    cfg=work/'server.properties';cfg.write_text('\n'.join(['process.roles=broker,controller','node.id=1','controller.quorum.voters=1@'+control,
        'listeners=PLAINTEXT://'+broker+',CONTROLLER://'+control,'advertised.listeners=PLAINTEXT://'+broker,
        'listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT','controller.listener.names=CONTROLLER','inter.broker.listener.name=PLAINTEXT',
        'log.dirs='+str(work/'broker-data'),'offsets.topic.replication.factor=1','transaction.state.log.replication.factor=1','transaction.state.log.min.isr=1',
        'num.partitions=1','auto.create.topics.enable=false'])+'\n')
    log4j=work/'log4j.properties';log4j.write_text('log4j.rootLogger=INFO, stdout\nlog4j.appender.stdout=org.apache.log4j.ConsoleAppender\nlog4j.appender.stdout.layout=org.apache.log4j.PatternLayout\nlog4j.appender.stdout.layout.ConversionPattern=%p %c %m%n\n')
    broker_env={**env,'KAFKA_HEAP_OPTS':'-Xms96m -Xmx256m','LOG_DIR':str(work),'KAFKA_LOG4J_OPTS':'-Dlog4j.configuration=file:'+str(log4j)}
    bins=Path('/usr/lib/kafka/bin')
    cluster=subprocess.check_output([str(bins/'kafka-storage.sh'),'random-uuid'],env=broker_env,text=True).strip().splitlines()[-1]
    subprocess.run([str(bins/'kafka-storage.sh'),'format','-t',cluster,'-c',str(cfg)],env=broker_env,check=True,stdout=subprocess.DEVNULL)
    with (work/'broker.log').open('w') as log:
        proc=subprocess.Popen([str(bins/'kafka-server-start.sh'),str(cfg)],stdout=log,stderr=subprocess.STDOUT,env=broker_env,start_new_session=True)
        record['broker_pid']=proc.pid;record['broker']='127.0.0.1 only';record['broker_port']=broker
        try:
            admin=None
            for _ in range(65):
                try:admin=KafkaAdminClient(bootstrap_servers=broker,request_timeout_ms=3000,api_version_auto_timeout_ms=1500);break
                except (NoBrokersAvailable,KafkaTimeoutError,NodeNotReadyError):
                    if proc.poll() is not None:raise RuntimeError('Private broker exited')
                    time.sleep(1)
            if admin is None:raise RuntimeError('Private broker startup timeout')
            prefix='grr-b10-'+work.name.lower().replace('.','-');topics={feed:prefix+'-'+feed for feed in ('events','mentions')}
            admin.create_topics([NewTopic(t,1,1) for t in topics.values()]);admin.close()
            delivery=sorted(pinned_rows(a.snapshot,'deliveries',0),key=lambda r:(r['topic'],r['partition'],r['offset']))
            if len(delivery)!=110:raise ValueError('Expected validated A09 deliveries')
            producer=KafkaProducer(bootstrap_servers=broker,acks='all')
            def send(rows):
                for row in rows:producer.send(topics[row['feed']],key=bytes(row['raw_payload']).split(b'\t',1)[0],value=bytes(row['value'])).get(timeout=30)
                producer.flush()
            try:
                send(delivery)
                bronze=a.root+'/bronze';target=a.root+'/scoring'
                upstream=['--broker',broker,'--topics',','.join(topics.values()),'--root',bronze]
                bridge=['--root',target,'--bronze-uri',bronze+'/bronze_records','--query-id',prefix,'--code-sha256',a.code_sha256,
                    '--project',str(ROOT),'--data-mode','replay','--endpoints',str(a.endpoints)]
                run('01-kafka-to-bronze','run_bronze_cdf.py',upstream)
                run('02-score-crash','run_stream_bridge.py',bridge+['--fail-after-scores'],'GRR_DRILL_POST_SCORE_PRE_COMMIT')
                run('03-score-restart','run_stream_bridge.py',bridge)
                send(delivery[:10])
                run('04-kafka-resend-restart','run_bronze_cdf.py',upstream)
                run('05-score-noop-restart','run_stream_bridge.py',bridge)
                run('06-independent-consumer','verify_stream_bridge.py',['--root',target,'--bronze-root',bronze,'--expected-scores',str(a.expected_scores),'--report',str(work/'consumer.json')])
                record['consumer']=json.loads((work/'consumer.json').read_text());record['status']='PRIVATE_KAFKA_B10_DRILL_PASSED'
            finally:producer.close()
        except Exception as exc:
            record['status']='PRIVATE_KAFKA_B10_DRILL_FAILED';record['error']=str(exc);raise
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid,signal.SIGTERM)
                try:proc.wait(timeout=20)
                except subprocess.TimeoutExpired:os.killpg(proc.pid,signal.SIGKILL);proc.wait()
            record['broker_exit']=proc.returncode;record['broker_stopped']=proc.poll() is not None
            (work/'run.json').write_text(json.dumps(record,indent=2)+'\n')
    print('GRR_PRIVATE_STREAM_DRILL_OK '+json.dumps(record),flush=True)

if __name__=='__main__':main()
