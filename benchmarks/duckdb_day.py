"""D05 local March 25 comparison. Run from the repo root using requirements-duckdb.txt."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import platform
import shutil
import sys
import statistics
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import duckdb
import psutil

HERE = Path(__file__).resolve().parent
ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / 'src'))
from grr.serving.validation_handoff import load_handoff

SOURCE = ROOT / 'data/local/p4-16692'
HISTORY = ROOT / 'data/local/p4-16830'
DAY = '2024-03-25'
KEY = 'region_kind,region_id,feature_day'
CHECKS = {
    'w2': [('daily', "SELECT * FROM features WHERE feature_day=DATE '2024-03-25'", KEY)],
    'w3': [('pairs', 'SELECT * FROM associations', KEY+',document_id'),
           ('regions', 'SELECT * FROM coverage', KEY)],
    'w4': [('target_baselines', 'SELECT * FROM core_baselines', KEY+',component'),
           ('persistence', 'SELECT * FROM persistence_baselines', KEY),
           ('thresholds', 'SELECT * FROM risk_scores', KEY+',variant,model_version'),
           ('exposure', 'SELECT * FROM expected_exposure', 'asset_id')],
}
TOLERANCE = 1e-9


def sha(path):
    h = sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024*1024), b''):
            h.update(block)
    return h.hexdigest()


def check_inputs():
    sums = SOURCE/'SHA256SUMS'
    if sha(sums) != '0dc2269d73ce4fd151338e77766fb2675b57120d273742cc0be87253f6b7e9a6':
        raise ValueError('Unexpected input inventory')
    files = {}
    read_inventory(SOURCE, files)
    if sha(HISTORY/'SHA256SUMS') != '7d4b6ef2a057ad94fcc1f87525e21492545b60d07d3fa748ed91e0867f11ebf1':
        raise ValueError('Unexpected history inventory')
    read_inventory(HISTORY, files)
    return files


def read_inventory(folder, files):
    sums = folder/'SHA256SUMS'
    for line in sums.read_text().splitlines():
        expected, name = line.split(None, 1)
        path = folder/name
        if sha(path) != expected:
            raise ValueError('Changed input: ' + name)
        if path.suffix == '.parquet':
            files.setdefault(path.parent.name, []).append(path)


def compare(db, actual, expected, keys):
    # Unique, equal keys are mandatory before a numerical comparison.
    db.execute(f'CREATE OR REPLACE TEMP VIEW gold AS {expected}')
    for name in (actual, 'gold'):
        counts = db.execute(f'SELECT count(*), count(DISTINCT ({keys})) FROM {name}').fetchone()
        if counts[0] == 0 or counts[0] != counts[1]:
            raise ValueError(f'Empty or duplicate keys in {name}')
    cols = db.execute(f'DESCRIBE {actual}').fetchall()
    checks = []
    for field, dtype, *_ in cols:
        if field in keys.split(','):
            continue
        if dtype in ('DOUBLE','FLOAT'):
            checks.append(f'coalesce(abs(a.{field} - b.{field}) <= {TOLERANCE}, '
                          f'a.{field} IS NULL AND b.{field} IS NULL)')
        else:
            checks.append(f'a.{field} IS NOT DISTINCT FROM b.{field}')
    first = keys.split(',')[0]
    bad = db.execute(f"""SELECT count(*) FROM {actual} a FULL JOIN gold b USING({keys})
        WHERE a.{first} IS NULL OR b.{first} IS NULL OR NOT ({" AND ".join(checks)})""").fetchone()[0]
    if bad:
        raise ValueError(f'{actual}: {bad} mismatched rows')
    return counts[0]


def attempt(workload, files, expected, query, temp):
    process = psutil.Process()
    with duckdb.connect(config={'threads':4,'memory_limit':'4GB','temp_directory':temp}) as db:
        db.execute("SET TimeZone='UTC'")
        for name, paths in files.items():
            db.read_parquet([str(path) for path in paths]).create_view(name)
        if workload == 'w4':
            db.read_json(str(ROOT/'reports/person3/cohort/asset_cells.jsonl')).create_view('mapping')
            db.execute('CREATE TABLE expected_exposure(asset_id VARCHAR, observed_cells BIGINT, coverage DOUBLE, score DOUBLE)')
            db.executemany('INSERT INTO expected_exposure VALUES (?,?,?,?)', expected)
            db.execute("""CREATE MACRO standardize(x,mu,sd) AS CASE
                WHEN sd=0 AND abs(x-mu)<=1e-12 THEN 0.0 WHEN sd>0 THEN (x-mu)/sd END""")
        cpu_start = process.cpu_times()
        start = perf_counter()
        db.execute(query)
        seconds = perf_counter()-start
        cpu_end = process.cpu_times()
        stats = dict(cpu_user_s=cpu_end.user-cpu_start.user, cpu_system_s=cpu_end.system-cpu_start.system,
                     rss_after_sql_bytes=process.memory_info().rss,
                     spill_remaining_bytes=sum(p.stat().st_size for p in Path(temp).rglob('*') if p.is_file()))
        if workload == 'w4':
            db.execute("CREATE VIEW target_baselines AS SELECT * FROM standardized WHERE feature_day=DATE '2024-03-25'")
        counts = {name:compare(db,name,ref,keys) for name,ref,keys in CHECKS[workload]}
        return dict(seconds=seconds, matched_rows=counts, **stats)


def main():
    files = check_inputs()
    handoff = load_handoff(Path.home()/'Downloads/GRR_Person3_Core_Retrospective_Dashboard_Handoff.zip')
    expected = [(aid, r['observed_cells'], r['coverage'], r['score'])
                for (aid, day), r in handoff['exposure'].items() if day == DAY]
    run = ROOT/'outputs/benchmarks'/('duckdb-'+uuid4().hex)
    run.mkdir(parents=True)
    print('EVIDENCE', run, flush=True)
    metadata = dict(date=DAY, started=datetime.now(timezone.utc).isoformat(), engine=duckdb.__version__,
                    platform=platform.platform(), python=platform.python_version(), threads=4, memory='4GB',
                    ram_bytes=psutil.virtual_memory().total, free_bytes=shutil.disk_usage(run).free,
                    cache='uncontrolled', tolerance=TOLERANCE, validation_manifest=handoff['manifest_sha'],
                    inventory=sha(SOURCE/'SHA256SUMS'), runner=sha(Path(__file__)),
                    source_application='application_1788279331828_16692',
                    history_application='application_1788279331828_16830',
                    history_inventory=sha(HISTORY/'SHA256SUMS'),
                    limits=['W3 uses shared parsed assignments', 'W4 uses archived prior daily scores'])
    metadata['inputs'] = {name: dict(rows=table['rows'], parquet_bytes=sum(p.stat().st_size for p in files[name]))
                          for name, table in json.loads((SOURCE/'data/manifest.json').read_text())['tables'].items()}
    metadata['queries'] = {k:sha(HERE/(k+'.sql')) for k in CHECKS}
    metadata['queries']['thresholds'] = sha(HERE/'thresholds.sql')
    for name, table in json.loads((HISTORY/'data/history_manifest.json').read_text())['tables'].items():
        metadata['inputs'][name] = dict(rows=table['rows'], parquet_bytes=sum(p.stat().st_size for p in files[name]))
    (run/'manifest.json').write_text(json.dumps(metadata, indent=2))
    summary = {}
    with (run/'results.jsonl').open('x') as log:
        for workload in CHECKS:
            query = (HERE/(workload+'.sql')).read_text()
            if workload == 'w4':
                query += '\n' + (HERE/'thresholds.sql').read_text()
            times = []
            for i in range(4):
                result = dict(workload=workload, iteration=i, warmup=i==0)
                try:
                    with TemporaryDirectory(dir=run) as temp:
                        result.update(attempt(workload, files, expected, query, temp))
                    result['status'] = 'ok'
                except Exception as exc:
                    result.update(status='failed', reason=str(exc))
                    raise
                finally:
                    print(json.dumps(result), file=log, flush=True)
                    print(result, flush=True)
                if i:
                    times.append(result['seconds'])
            summary[workload] = dict(median_s=statistics.median(times), min_s=min(times), max_s=max(times),
                                     matched_rows=result['matched_rows'])
    (run/'summary.json').write_text(json.dumps(summary, indent=2))
    print('DUCKDB_DAY_OK')


if __name__ == '__main__':
    main()
