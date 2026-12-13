"""Own-process supervisor: verified real pilot, consumer gate, then full history."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tarfile
import time
import zipfile
from historical_handoff import handoff_verifier

ROOT=Path(__file__).resolve().parents[1]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('work','source','code-sha256','deps'):p.add_argument('--'+name,required=True)
    p.add_argument('--handoff-project',type=Path,required=True,help='Separate upstream checkout pinned as documented in LAUNCHERS.md')
    p.add_argument('--executors',type=int,default=8);a=p.parse_args();work=Path(a.work).resolve()
    deps=Path(a.deps).resolve()
    verifier=handoff_verifier(a.handoff_project)
    if not work.is_dir() or not deps.is_dir():raise ValueError('Prepared owner work/dependency directories required')
    status=dict(status='PREPARING',work=str(work),source=a.source,code_sha256=a.code_sha256,stages=[],publication='private only; Git publishing on hold')
    def write(): (work/'status.json').write_text(json.dumps(status,indent=2)+'\n',encoding='utf-8')
    write()
    with tarfile.open(work/'deps.tgz','w:gz') as t:
        for f in deps.iterdir():t.add(f,arcname=f.name)
    with tarfile.open(work/'worker-project.tgz','w:gz') as t:
        for name in ('src','configs'):t.add(ROOT/name,arcname=name)
    with zipfile.ZipFile(work/'grr-code.zip','x',compression=zipfile.ZIP_DEFLATED) as z:
        for f in (ROOT/'src/grr').rglob('*.py'):z.write(f,f.relative_to(ROOT/'src').as_posix())
    env={k:v for k,v in os.environ.items() if k not in ('PYSPARK_GATEWAY_PORT','PYSPARK_GATEWAY_SECRET','PYSPARK_DRIVER_PYTHON','SPARK_REMOTE','SPARK_CONNECT_MODE_ENABLED','_PYSPARK_DRIVER_CONN_INFO_PATH')}
    env.update(PYTHONPATH=os.pathsep.join([str(deps),str(ROOT/'src'),str(ROOT/'scripts')]),PYSPARK_PYTHON=sys.executable)
    base=['spark-submit','--master','yarn','--deploy-mode','client','--num-executors',str(a.executors),'--executor-cores','2','--executor-memory','3g','--driver-memory','1g',
        '--conf','spark.executor.memoryOverhead=1536','--conf','spark.dynamicAllocation.enabled=false','--conf','spark.sql.shuffle.partitions=64',
        '--conf','spark.sql.adaptive.enabled=true','--conf','spark.sql.session.timeZone=UTC','--conf','spark.sql.catalogImplementation=in-memory',
        '--conf','spark.sql.files.maxPartitionBytes=67108864','--conf','spark.driver.maxResultSize=128m',
        '--conf','spark.executorEnv.PYTHONPATH=./grrdeps','--archives',str(work/'deps.tgz')+'#grrdeps,'+str(work/'worker-project.tgz')+'#grrproject',
        '--py-files',str(work/'grr-code.zip')]
    root='/user/hk4469_nyu_edu/global-risk-radar/historical/'+work.name
    status.update(root=root,status='PILOT_RUNNING');write()
    def command(label,argv,command_env=None):
        log=work/(label+'.log');start=time.monotonic()
        with log.open('w',encoding='utf-8') as out:
            proc=subprocess.Popen(argv,env=command_env or env,stdout=out,stderr=subprocess.STDOUT,start_new_session=True,cwd=work)
            status['active_process']=dict(label=label,pid=proc.pid,log=log.name);write();rc=proc.wait()
        result=dict(label=label,exit_code=rc,seconds=time.monotonic()-start,log=log.name,log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())
        status['stages'].append(result);status.pop('active_process',None);write()
        if rc:raise RuntimeError('Historical stage failed: '+label+' exit='+str(rc))
        print('GRR_HISTORY_STAGE_OK '+json.dumps(result),flush=True)
        return log.read_text(encoding='utf-8',errors='replace')
    def run(label,script,args):
        cmd=list(base)
        if 'pilot' in label:cmd[cmd.index('--num-executors')+1]='2'
        return command(label,cmd+[str(ROOT/'scripts'/script)]+args)
    bundle=work/'team'
    def producer(target,pilot):
        args=['--root',target,'--source',a.source,'--closeout',str(bundle/'closeout'),'--code-sha256',a.code_sha256,'--project',str(ROOT),'--worker-project','grrproject']
        if pilot:args.append('--pilot')
        return args
    try:
        status['status']='TEAM_BUNDLE_VERIFYING';write()
        if not bundle.exists():command('00-download-team-bundle',['hdfs','dfs','-get','/user/yp2933_nyu_edu/global-risk-radar/team-2024-v1',str(bundle)])
        text=command('00-verify-team-bundle',[sys.executable,str(verifier),'--bundle',str(bundle)])
        if 'SUMMARY_OK 1189 452939604 201743 9116' not in text or 'BUNDLE_OK 1189 releases' not in text:raise ValueError('Unexpected team-bundle verification output')
        live=subprocess.check_output(['hdfs','dfs','-cat',a.source.rstrip('/')+'/closeout/releases.csv'])
        live_sha=hashlib.sha256(live).hexdigest()
        if live_sha!='3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680':raise ValueError('Live formal inventory hash mismatch')
        status['live_inventory_sha256']=live_sha;write()
        reader_env=dict(env,GRR_DELTA_JARS=str(bundle/'tools/delta-spark_2.12-3.3.3.jar')+','+str(bundle/'tools/delta-storage-3.3.3.jar'))
        returned={}
        for kind,expected in [('core',{'events':137364,'mentions':371418}),('gkg',{'gkg':151247})]:
            text=command('00-read-March25-'+kind,['bash',str(bundle/'tools/read_release.sh'),a.source.rstrip('/')+'/'+kind+'/20240325/release.json'],reader_env)
            counts={feed:int(n) for feed,n in re.findall(r'^FEED (events|mentions|gkg) ([0-9]+)\s*$',text,re.M)}
            ok=re.findall(r'^CONSUMER_OK .+$',text,re.M)
            if counts!=expected or len(ok)!=1:raise ValueError('Unexpected March 25 '+kind+' reader output')
            returned[kind]=dict(counts=counts,consumer_ok=ok[0])
        status['march25_readers']=returned;write()
        command('00-audit-environment',[sys.executable,'-c','import sys,pyarrow; assert sys.version_info[:2]==(3,11) and sys.flags.optimize==0 and pyarrow.__version__=="16.1.0"; print("AUDIT_ENV_OK",sys.version,pyarrow.__version__)'])
        command('00-recorded-stream-audit',[sys.executable,str(bundle/'tools/audit_stream_snapshot.py'),str(bundle/'replay'),str(bundle/'reference'),str(work/'portable-audit.json')])
        if (work/'portable-audit.json').read_bytes()!=(bundle/'audit.json').read_bytes():raise ValueError('Portable stream audit differs from team reference')
        status['status']='PILOT_RUNNING';write()
        run('01-real-pilot','run_historical.py',producer(root+'-pilot',True))
        run('02-pilot-consumer','read_historical.py',[root+'-pilot','--report',str(work/'pilot-consumer.json')])
        status['status']='FULL_HISTORY_RUNNING';write()
        # The historical producer now returns normally at durable checkpoints.
        # Continue only those successful checkpoints; a killed/failed job still stops.
        for attempt in range(1,129):
            output=run('03-full-history-'+str(attempt).zfill(3),'run_historical.py',producer(root,False))
            events=[json.loads(line[len('GRR_HISTORY '):]) for line in output.splitlines() if line.startswith('GRR_HISTORY ')]
            if not events:raise ValueError('No producer completion evidence')
            if events[-1]['event'] in ('complete','already_complete'):break
            if events[-1]['event']!='batch_yield' or events[-1]['new_commits']!=2:raise ValueError('Producer did not checkpoint normally')
        else:raise ValueError('Historical checkpoint batch guard reached')
        status['status']='FULL_CONSUMER_RUNNING';write()
        run('04-full-consumer','read_historical.py',[root,'--report',str(work/'full-consumer.json')])
        status['status']='HISTORICAL_RUN_AND_CONSUMER_VERIFIED';write();print('GRR_HISTORY_ALL_DONE '+json.dumps(status),flush=True)
    except Exception as exc:
        status['status']='FAILED';status['error']=str(exc);write();raise


if __name__=='__main__':main()
