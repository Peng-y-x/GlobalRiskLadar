"""Independent SQL aggregation audit against the frozen B04 selected tables."""
import argparse
import json
import math
from pathlib import Path
import sqlite3
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from grr.transform.silver_store import verify_release,read_table,sha
from grr.transform.silver_schema import logical


def audit(parent,packet):
    receipt=verify_release(parent)
    manifest=json.loads((parent/'release.json').read_text())
    entries={r['dataset']:r for r in manifest['outputs']}
    tables={name:[logical(r) for r in read_table(parent,entries[name])] for name in ('selected_events','event_regions','event_documents')}
    snapshot=json.loads((packet/'snapshot.json').read_text())
    context=snapshot['context'];asof=manifest['as_of_context']
    if context['cutoff']!=asof['cutoff'] or context['start']>'2026-11-28T23:00:00Z' or context['end']<='2026-11-28T23:00:00Z':
        raise ValueError('Audit requires the B04 pilot selection/cutoff')
    db=sqlite3.connect(':memory:');db.row_factory=sqlite3.Row
    db.executescript('''
    CREATE TABLE events(event_key TEXT PRIMARY KEY, day TEXT, quad INTEGER, goldstein REAL);
    CREATE TABLE assignments(kind TEXT, region TEXT, event_key TEXT, PRIMARY KEY(kind,region,event_key));
    CREATE TABLE docs(event_key TEXT, doc TEXT, tone REAL, available TEXT, record TEXT, observation TEXT, PRIMARY KEY(event_key,doc));
    ''')
    db.executemany('INSERT INTO events VALUES (?,?,?,?)',[(r['event_key'],r['available_at'][:10],r['quad_class'],r['goldstein']) for r in tables['selected_events']])
    db.executemany('INSERT INTO assignments VALUES (?,?,?)',[(r['region_kind'],r['region_id'],r['event_key']) for r in tables['event_regions']])
    db.executemany('INSERT INTO docs VALUES (?,?,?,?,?,?)',[(r['event_key'],r['document_id'],r['tone'],r['available_at'],r['record_id'],r['observation_id']) for r in tables['event_documents']])
    sql='''
    WITH weights AS (SELECT event_key,COUNT(*) AS m FROM docs GROUP BY event_key),
    event_stats AS (
      SELECT a.kind,a.region,e.day,COUNT(*) AS event_count,
        SUM(CASE WHEN e.quad IN (3,4) THEN 1 ELSE 0 END) AS conflict_event_count,
        SUM(COALESCE(w.m,0)) AS event_document_count,
        SUM(CASE WHEN e.goldstein IS NOT NULL THEN -e.goldstein*COALESCE(w.m,0) ELSE 0 END) AS severity_numerator,
        SUM(CASE WHEN e.goldstein IS NOT NULL THEN COALESCE(w.m,0) ELSE 0 END) AS severity_denominator
      FROM assignments a JOIN events e USING(event_key) LEFT JOIN weights w USING(event_key)
      GROUP BY a.kind,a.region,e.day),
    ranked AS (
      SELECT a.kind,a.region,e.day,d.*,
        ROW_NUMBER() OVER(PARTITION BY a.kind,a.region,e.day,d.doc ORDER BY d.available DESC,d.record DESC,d.observation DESC) AS rn
      FROM assignments a JOIN events e USING(event_key) JOIN docs d USING(event_key)),
    tones AS (
      SELECT kind,region,day,COUNT(*) AS document_count,COUNT(tone) AS tone_document_count,COALESCE(SUM(tone),0) AS tone_sum
      FROM ranked WHERE rn=1 GROUP BY kind,region,day)
    SELECT x.*,COALESCE(t.document_count,0) AS document_count,COALESCE(t.tone_document_count,0) AS tone_document_count,
      COALESCE(t.tone_sum,0) AS tone_sum FROM event_stats x LEFT JOIN tones t USING(kind,region,day)
    '''
    sql_rows={(r['kind'],r['region'],r['day']):dict(r) for r in db.execute(sql)}
    actual={(r['region_kind'],r['region_id'],r['feature_day']):r for r in snapshot['features']}
    if set(sql_rows)!=set(actual):raise ValueError('SQL region/day key mismatch')
    max_error=0
    for key,expected in sql_rows.items():
        expected.update(volume_raw=expected['conflict_event_count']/expected['event_count'],
            severity_raw=expected['severity_numerator']/expected['severity_denominator'] if expected['severity_denominator'] else None,
            tone_raw=-expected['tone_sum']/expected['tone_document_count'] if expected['tone_document_count'] else None)
        for name in ('event_count','conflict_event_count','event_document_count','severity_denominator','document_count','tone_document_count'):
            if expected[name]!=actual[key][name]:raise ValueError('SQL exact count mismatch: '+name)
        for name in ('severity_numerator','tone_sum','volume_raw','severity_raw','tone_raw'):
            x,y=expected[name],actual[key][name]
            if x is None or y is None:
                if x is not y:raise ValueError('SQL null mismatch: '+name)
            elif not math.isclose(x,y,abs_tol=1e-9,rel_tol=1e-9):raise ValueError('SQL numeric mismatch: '+name)
            else:max_error=max(max_error,abs(x-y))
    return dict(status='B06_INDEPENDENT_SQL_AUDIT_OK',sqlite_version=sqlite3.sqlite_version,feature_rows=len(actual),
        exact_keys_and_counts=True,nulls_match=True,float_absolute_tolerance=1e-9,float_relative_tolerance=1e-9,
        maximum_observed_absolute_error=max_error,parent_manifest_sha256=receipt['manifest_sha256'],
        audit_script_sha256=sha(Path(__file__)),scope='aggregation from the frozen B04 selected pilot tables; B06 synthetic tests validate clocks and selection')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('parent',type=Path);parser.add_argument('packet',type=Path)
    args=parser.parse_args();print(json.dumps(audit(args.parent,args.packet),sort_keys=True))
