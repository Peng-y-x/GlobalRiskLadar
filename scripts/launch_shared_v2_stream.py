"""Private shared-v2 Kafka/parser polls; preserve legacy deployment state."""
import argparse,getpass,hashlib,json,os,subprocess,sys,time
from datetime import datetime,timezone
from pathlib import Path
from shared_runtime import shared_runtime

def main(work,max_cycles,deps,delta_dir):
    import fcntl
    runtime=shared_runtime(work,deps,delta_dir,home=Path.home(),login=getpass.getuser())
    work=runtime['work']
    if not work.name.startswith('grr-shared-kafka.v2_'):raise ValueError('New v2 work namespace required; never reuse a legacy checkpoint')
    lock=(work/'controller.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    project=work/'project';root=runtime['root']
    code=(work/'shared-code-sha256.txt').read_text().strip()
    if hashlib.sha256((work/'shared-code.zip').read_bytes()).hexdigest()!=code:raise ValueError('Shared code archive changed')
    manifest=json.loads((work/'shared-code-manifest.json').read_text())
    for name,sha in manifest.items():
        if hashlib.sha256((project/name).read_bytes()).hexdigest()!=sha:raise ValueError('Shared source changed: '+name)
    state_path=work/'shared-status.json'
    state=json.loads(state_path.read_text()) if state_path.exists() else dict(status='PREPARING',root=root,cycles=[],publication='ON_HOLD')
    if state['root']!=root:raise ValueError('Existing query root differs; preserve its checkpoint and use the original account')
    def save():
        tmp=work/'shared-status.pending';tmp.write_text(json.dumps(state,indent=2)+'\n');tmp.replace(state_path)
    reader_log=(work/'team-reader.log').read_text(errors='replace')
    if (work/'team-reader-exit.txt').read_text().strip()!='0' or 'TEAM_PROFILE_OK grr-p2 ' not in reader_log or 'TEAM_SPARK_OK ' not in reader_log:raise ValueError('Independent Person 2 reader must pass before parser deployment')
    jars=sorted((Path.home()/'.grr-team-v2/jars-v2').glob('*.jar'))
    h=hashlib.sha256()
    for path in jars:h.update((hashlib.sha256(path.read_bytes()).hexdigest()+'  '+path.name+'\n').encode())
    if len(jars)!=4 or h.hexdigest()!='27d7e4d66e12d66583d0b48e739ffcfb631d05ff5a04fce99985cd3a38d5727e':raise ValueError('Kafka connector bundle differs')
    delta=runtime['delta']
    all_jars=jars+[delta/'delta-spark_2.12-3.3.3.jar',delta/'delta-storage-3.3.3.jar']
    if not all(x.is_file() for x in all_jars):raise ValueError('Pinned connector and Delta JARs required')
    delta_hashes={'delta-spark_2.12-3.3.3.jar':'4912bf902a1c453aba3bd838ff212dedd357155212f9bb37a6b47d97f2827ebc',
                  'delta-storage-3.3.3.jar':'45ad193053fd30cebe6d9ab1889873cde39b223a0f210e00ebee8b6642476901'}
    if any(hashlib.sha256((delta/name).read_bytes()).hexdigest()!=sha for name,sha in delta_hashes.items()):raise ValueError('Delta JAR hash differs')
    env={k:v for k,v in os.environ.items() if k not in ('CLASSPATH','PYSPARK_GATEWAY_PORT','PYSPARK_GATEWAY_SECRET','PYSPARK_DRIVER_PYTHON','SPARK_REMOTE','SPARK_CONNECT_MODE_ENABLED','_PYSPARK_DRIVER_CONN_INFO_PATH')}
    env.update(PYTHONPATH=os.pathsep.join([str(runtime['deps']),str(project/'src'),str(project/'scripts'),str(project/'role_a')]),PYSPARK_PYTHON=sys.executable,SPARK_LOCAL_IP='127.0.0.1')
    base=['spark-submit','--master','local[1]','--deploy-mode','client','--driver-memory','1g',
          '--conf','spark.ui.enabled=false','--conf','spark.sql.shuffle.partitions=2','--conf','spark.sql.catalogImplementation=in-memory',
          '--conf','spark.sql.session.timeZone=UTC','--conf','spark.driver.maxResultSize=128m','--conf','spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2',
          '--conf','spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension','--conf','spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog',
          '--jars',','.join(map(str,all_jars))]
    def stage(label,script,args):
        log=work/(label+'.log')
        if log.exists():raise ValueError('Prior stage requires review; no blind retry: '+label)
        with log.open('x') as out:
            child=subprocess.Popen(base+[str(project/'scripts'/script)]+args,env=env,cwd=project,stdout=out,stderr=subprocess.STDOUT)
            state['active_process']=dict(stage=label,pid=child.pid);save();rc=child.wait()
        state.pop('active_process',None);save()
        if rc:raise RuntimeError('Stage failed: '+label+' exit='+str(rc))
    try:
        for index in range(len(state['cycles'])+1,100000):
            if (work/'STOP').exists():state['status']='STOPPED_AT_BATCH_BOUNDARY';save();return
            from cryptography import x509
            pem=(Path.home()/'.grr-team-v2/reader.pem').read_bytes();pem=pem[pem.index(b'-----BEGIN CERTIFICATE-----'):]
            certificate=x509.load_pem_x509_certificate(pem)
            expiry=certificate.not_valid_after_utc
            state['certificate_expires_utc']=expiry.isoformat()
            if (expiry-datetime.now(timezone.utc)).total_seconds()<900:state['status']='WAITING_FOR_CERTIFICATE_RENEWAL';save();return
            quota=subprocess.check_output(['hdfs','dfs','-count','-q',runtime['quota_root']],text=True).split()
            if int(quota[3])<15*2**30:state['status']='WAITING_FOR_STORAGE';save();return
            cycle_start=time.time();prefix='cycle-'+str(index).zfill(4)
            state['status']='INGESTING_SHARED_KAFKA';save()
            stage(prefix+'-bronze','run_shared_v2_kafka_bronze.py',['--root',root,'--code-sha256',code])
            state['status']='PARSING_SHARED_BRONZE';save()
            stage(prefix+'-silver','run_shared_stream_bridge.py',['--root',root+'/silver','--bronze-uri',root+'/bronze_records','--query-id',work.name,
                   '--code-sha256',code,'--project',str(project),'--data-mode','real','--available-now'])
            report=work/(prefix+'-consumer.json');state['status']='INDEPENDENT_CONSUMER_RUNNING';save()
            stage(prefix+'-consumer','verify_shared_stream.py',['--root',root,'--report',str(report)])
            result=json.loads(report.read_text());state['cycles'].append(dict(index=index,report=report.name,source_rows=result['source_rows'],offsets=result['offsets'],consumer_application_id=result['application_id']))
            state.update(status='SHARED_CYCLE_INDEPENDENTLY_VERIFIED',latest_consumer=result);save()
            print('SHARED_CYCLE_VERIFIED '+json.dumps(state['cycles'][-1]),flush=True)
            if max_cycles and len(state['cycles'])>=max_cycles:return
            state['status']='WAITING_FOR_NEXT_15_MINUTE_POLL';state['next_poll_utc']=datetime.fromtimestamp(cycle_start+900,tz=timezone.utc).isoformat();save()
            while time.time()<cycle_start+900 and not (work/'STOP').exists():time.sleep(min(30,max(1,cycle_start+900-time.time())))
    except Exception as error:state.update(status='FAILED',error=str(error));save();raise

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--work',type=Path,required=True);p.add_argument('--max-cycles',type=int,default=0)
    p.add_argument('--deps',type=Path,required=True,help='Prepared Linux Python dependencies')
    p.add_argument('--delta-dir',type=Path,required=True,help='Verified Delta 3.3.3 JAR directory')
    a=p.parse_args();main(a.work,a.max_cycles,a.deps,a.delta_dir)
