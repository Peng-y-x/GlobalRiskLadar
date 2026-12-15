"""Exercise the production threshold SQL with synthetic calendar boundaries."""
from pathlib import Path
import duckdb

with duckdb.connect() as db:
    db.execute("""
        CREATE TABLE scores AS SELECT 'country' region_kind, id region_id, 'core' variant,
            'v1' model_version, today_score AS score FROM (VALUES
            ('short',100),('equal',294),('above',295),('missing',NULL),('empty',30)) v(id,today_score);
        CREATE TABLE scores_prior AS
        SELECT region_kind,region_id,variant,model_version,
               DATE '2024-03-25' - i::INTEGER feature_day,
               IF(i=301 OR (region_id='short' AND i=300),NULL,i) AS score
        FROM scores CROSS JOIN range(0,302) r(i) WHERE region_id<>'empty';
        INSERT INTO scores_prior VALUES ('country','equal','core','v2','2024-01-01',1),
            ('country','above','core','v1','2023-03-25',1);
    """)
    db.execute(Path(__file__).with_name('thresholds.sql').read_text())
    actual = db.sql("""SELECT region_id,threshold_observed_days,threshold_valid_days,
        threshold_order_statistic_rank,threshold,reference_crossing FROM thresholds ORDER BY region_id""").fetchall()
    assert actual == [('above',301,300,294,294,True), ('empty',0,0,None,None,None),
                      ('equal',301,300,294,294,False), ('missing',301,300,294,294,None),
                      ('short',301,299,294,None,None)], actual
    print('THRESHOLD_BOUNDARIES_OK')
