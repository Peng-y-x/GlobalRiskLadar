"""Bounded historical jobs; reuse revalidated Silver and stop on any job failure."""
import argparse
import hashlib
import json
import os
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
    for key in ('work','prior-work','code-sha256'):p.add_argument('--'+key,required=True)
    p.add_argument('--handoff-project',type=Path,required=True,help='Separate pinned upstream handoff checkout; see LAUNCHERS.md')
    a=p.parse_args();work=Path(a.work).resolve();prior=Path(a.prior_work).resolve()
    verifier=handoff_verifier(a.handoff_project)
    if work.parent!=Path('/home/hk4469_nyu_edu') or not work.name.startswith('grr-history-recovery.'):raise ValueError('Owner recovery work required')
    if prior!=Path('/home/hk4469_nyu_edu/grr-history.39ybm3ZK'):raise ValueError('Pinned original work required')
    if hashlib.sha256((work/'deployed-code.zip').read_bytes()).hexdigest()!=a.code_sha256:raise ValueError('Deployed archive hash changed')
    original=json.loads((prior/'status.json').read_text())
    if original['status']!='FAILED' or original['code_sha256']!='4e012b2000c278105abeabd0c9998b7fa5b55966800c876a1365dbea8bea74d2':raise ValueError('Unexpected original run')
    failed=original['stages'][-1]
    if failed['label']!='03-full-history' or failed['exit_code']!=1 or hashlib.sha256((prior/failed['log']).read_bytes()).hexdigest()!=failed['log_sha256']:raise ValueError('Original failure evidence changed')
    source=original['source'];oldroot=original['root'];root='/user/hk4469_nyu_edu/global-risk-radar/historical/'+work.name
    state=dict(status='PREPARING',work=str(work),root=root,source=source,code_sha256=a.code_sha256,
               prior_work=str(prior),prior_root=oldroot,prior_status_sha256=hashlib.sha256((prior/'status.json').read_bytes()).hexdigest(),
               stages=[],max_new_commits_per_job=2,automatic_failure_retries=0,publication='private; Git publication on hold')
    def write():
        pending=work/'status.pending.json';pending.write_text(json.dumps(state,indent=2)+'\n');pending.replace(work/'status.json')
    write()
    with tarfile.open(work/'worker-project.tgz','w:gz') as t:
        for key in ('src','configs'):t.add(ROOT/key,arcname=key)
    with zipfile.ZipFile(work/'grr-code.zip','x',compression=zipfile.ZIP_DEFLATED) as z:
        for f in (ROOT/'src/grr').rglob('*.py'):z.write(f,f.relative_to(ROOT/'src').as_posix())
    deps='/home/hk4469_nyu_edu/grr-private-stream.36EEx2Sc/deps'
    env={k:v for k,v in os.environ.items() if k not in ('PYSPARK_GATEWAY_PORT','PYSPARK_GATEWAY_SECRET','PYSPARK_DRIVER_PYTHON','SPARK_REMOTE','SPARK_CONNECT_MODE_ENABLED','_PYSPARK_DRIVER_CONN_INFO_PATH')}
    env.update(PYTHONPATH=os.pathsep.join([deps,str(ROOT/'src'),str(ROOT/'scripts')]),PYSPARK_PYTHON=sys.executable)
    base=['spark-submit','--master','yarn','--deploy-mode','client','--num-executors','8','--executor-cores','2','--executor-memory','3g','--driver-memory','1g',
          '--conf','spark.executor.memoryOverhead=1536','--conf','spark.dynamicAllocation.enabled=false','--conf','spark.sql.shuffle.partitions=64',
          '--conf','spark.sql.adaptive.enabled=true','--conf','spark.sql.session.timeZone=UTC','--conf','spark.sql.catalogImplementation=in-memory',
          '--conf','spark.sql.files.maxPartitionBytes=67108864','--conf','spark.driver.maxResultSize=128m','--conf','spark.executorEnv.PYTHONPATH=./grrdeps',
          '--archives',str(prior/'deps.tgz')+'#grrdeps,'+str(work/'worker-project.tgz')+'#grrproject','--py-files',str(work/'grr-code.zip')]
    def command(label,args,executors=None,spark=True):
        argv=list(base) if spark else []
        if executors:argv[argv.index('--num-executors')+1]=str(executors)
        argv+=args
        log=work/(label+'.log');started=time.monotonic()
        with log.open('x') as output:
            proc=subprocess.Popen(argv,env=env,stdout=output,stderr=subprocess.STDOUT,start_new_session=True,cwd=work)
            state['active_process']=dict(label=label,pid=proc.pid,log=log.name);write();rc=proc.wait()
        result=dict(label=label,exit_code=rc,seconds=time.monotonic()-started,log=log.name,log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())
        state['stages'].append(result);state.pop('active_process',None);write()
        if rc:raise RuntimeError('Stage failed; no automatic retry: '+label+' exit='+str(rc))
        print('GRR_RECOVERY_STAGE_OK '+json.dumps(result),flush=True)
        return log.read_text(errors='replace')
    def producer(target,pilot=False):
        args=[str(ROOT/'scripts/run_historical.py'),'--root',target,'--source',source,'--closeout',str(prior/'team/closeout'),
              '--code-sha256',a.code_sha256,'--project',str(ROOT),'--worker-project','grrproject','--max-new-commits','2']
        if pilot:args+=['--pilot']
        else:args+=['--reuse-silver-root',oldroot]
        return args
    def consumer(target,report):return [str(ROOT/'scripts/read_historical.py'),target,'--report',str(work/report)]
    try:
        state['status']='VERIFYING_INPUTS';write()
        checked=command('00-bundle',[sys.executable,str(verifier),'--bundle',str(prior/'team')],spark=False)
        if 'SUMMARY_OK 1189 452939604 201743 9116' not in checked or 'BUNDLE_OK 1189 releases' not in checked:raise ValueError('Unexpected team bundle')
        live=subprocess.check_output(['hdfs','dfs','-cat',source+'/closeout/releases.csv'])
        if hashlib.sha256(live).hexdigest()!='3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680':raise ValueError('Live allowlist changed')
        state['status']='PILOT_RUNNING';write()
        command('01-recovery-pilot',producer(root+'-pilot',True),executors=2)
        command('02-recovery-pilot-consumer',consumer(root+'-pilot','pilot-consumer.json'),executors=2)
        state['status']='BOUNDED_HISTORY_RUNNING';write()
        for i in range(1,129):
            output=command('03-history-batch-'+str(i).zfill(3),producer(root))
            events=[json.loads(line[len('GRR_HISTORY '):]) for line in output.splitlines() if line.startswith('GRR_HISTORY ')]
            if not events:raise ValueError('No batch completion evidence')
            if events[-1]['event'] in ('complete','already_complete'):break
            if events[-1]['event']!='batch_yield' or events[-1]['new_commits']!=2:raise ValueError('Batch did not checkpoint normally')
        else:raise ValueError('Recovery batch guard reached')
        state['status']='FULL_CONSUMER_RUNNING';write()
        command('04-full-consumer',consumer(root,'full-consumer.json'))
        state['status']='HISTORICAL_RUN_AND_CONSUMER_VERIFIED';write();print('GRR_RECOVERY_ALL_DONE '+json.dumps(state),flush=True)
    except Exception as error:
        state['status']='FAILED';state['error']=str(error);write();raise


if __name__=='__main__':main()
