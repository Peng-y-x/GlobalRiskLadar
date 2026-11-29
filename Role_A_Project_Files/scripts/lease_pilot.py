import csv, sqlite3, subprocess, sys, time, uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

DB='pilot-ledger.sqlite'
def conn():
    db=sqlite3.connect(DB, timeout=20, isolation_level=None)
    db.execute('PRAGMA busy_timeout=20000')
    return db

def claim(files, token, ttl):
    db=conn()
    try:
        db.execute('BEGIN IMMEDIATE')
        now=time.time()
        for key in files:
            n=db.execute("UPDATE files SET state='running', token=?, until=?, attempts=attempts+1 WHERE name=? AND (state='pending' OR (state='running' AND until<=?))",(token,now+ttl,key,now)).rowcount
            if n!=1:
                db.rollback()
                return False
        db.commit()
        return True
    finally:
        db.close()

def update(files, token, finish=False):
    db=conn()
    try:
        db.execute('BEGIN IMMEDIATE')
        now=time.time()
        for key in files:
            state='committed' if finish else 'running'
            n=db.execute("UPDATE files SET state=?,until=? WHERE name=? AND token=? AND state='running' AND until>?",(state,now+10,key,token,now)).rowcount
            if n!=1:
                raise RuntimeError('Stale lease')
        db.commit()
    finally:
        db.close()

def launch(files, token, base, mode):
    with open('ledger-'+mode+'.log','w') as log:
        with subprocess.Popen(['bash','run_delta.sh',base,mode],stdout=log,stderr=subprocess.STDOUT) as p:
            while p.poll() is None:
                update(files,token)
                time.sleep(1)
            return p.returncode

def main():
    base=sys.argv[1]
    rows=list(csv.DictReader(open('sample.tsv'),delimiter='\t'))
    files=sorted(r['filename'] for r in rows)
    db=conn()
    db.execute("CREATE TABLE files(name TEXT PRIMARY KEY, md5 TEXT NOT NULL, expected_rows INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending', token TEXT, until REAL, attempts INTEGER NOT NULL DEFAULT 0)")
    db.executemany('INSERT INTO files(name,md5,expected_rows) VALUES(?,?,?)',[(r['filename'],r['md5'],int(r['rows'])) for r in rows])
    gate=Barrier(2)
    def compete(token):
        gate.wait()
        return token if claim(files,token,10) else None
    with ThreadPoolExecutor(2) as pool:
        owners=list(filter(None,pool.map(compete,[uuid.uuid4().hex,uuid.uuid4().hex])))
    assert len(owners)==1
    print('CLAIM_OK two independent SQLite connections, one winner',flush=True)
    rc=launch(files,owners[0],base,'interrupt')
    assert rc!=0 and 'INJECTED_STOP after Delta writes' in Path('ledger-interrupt.log').read_text()
    assert db.execute("SELECT count(*) FROM files WHERE state='committed'").fetchone()[0]==0
    token=uuid.uuid4().hex
    deadline=time.monotonic()+20
    while not claim(files,token,10):
        if time.monotonic()>deadline:
            raise RuntimeError('Lease recovery timed out')
        time.sleep(1)
    try:
        update(files,owners[0],True)
    except RuntimeError:
        print('FENCE_OK expired owner rejected',flush=True)
    else:
        raise RuntimeError('Old owner retained write access')
    assert launch(files,token,base,'recover')==0
    assert 'DELTA_RECOVERY_OK' in Path('ledger-recover.log').read_text()
    update(files,token,True)
    assert not claim(files,uuid.uuid4().hex,10)
    summary=db.execute("SELECT count(*),sum(expected_rows),min(attempts),max(attempts) FROM files WHERE state='committed'").fetchone()
    assert summary==(len(files),sum(int(r['rows']) for r in rows),2,2)
    print('LEDGER_RECOVERY_OK files,rows,min_attempts,max_attempts',summary)
    db.close()
if __name__=='__main__':
    main()
