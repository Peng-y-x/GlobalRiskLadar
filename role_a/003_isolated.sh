#!/usr/bin/env bash
# Run from a directory containing 001, 002 and the reviewed 003.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
unset PGHOST PGHOSTADDR PGUSER PGPORT PGDATABASE PGSERVICE PGOPTIONS PGPASSWORD
box=$(mktemp -d /tmp/grr003.XXXXXXXX)
trap 'if [[ -f "$box/data/postmaster.pid" ]]; then pg_ctl -D "$box/data" -m fast -w stop >/dev/null; fi' EXIT
initdb -D "$box/data" --no-locale --encoding=UTF8 --auth-local=peer --auth-host=reject >/dev/null
cat >>"$box/data/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$box'
unix_socket_permissions = 0700
port = 55483
shared_buffers = '12MB'
max_connections = 12
max_parallel_workers = 0
EOF
pg_ctl -D "$box/data" -l "$box/log" -w start >/dev/null
export PGHOST="$box" PGPORT=55483 PGUSER="$(id -un)" PGDATABASE=postgres
db(){ psql -XqAt -v ON_ERROR_STOP=1 "$@"; }
echo "ISOLATED $(db -c 'show server_version')"
test "$(db -c 'show data_directory')" = "$box/data"
db -c 'CREATE DATABASE grr'
export PGDATABASE=grr
db -f 001_namespaces.sql >/dev/null
db -f 002_team.sql >/dev/null
if [[ -f 003_as_received.sql ]]; then
  echo '02568971ba9cd4eff4edb0d8d629237799ff23a98a22b1a1d4f311682f71ea60  003_as_received.sql' | sha256sum -c -
  {
    sed '/^COMMIT;$/d' 003_as_received.sql
    cat <<'SQL'
INSERT INTO ops.dataset_releases VALUES ('probe-003','fixture','test','test','validated');
INSERT INTO serving.dashboard_releases VALUES ('probe-003','{}');
SELECT 'ORIGINAL_MISSING_ID_ACCEPTED',count(*) FROM serving.dashboard_releases;
ROLLBACK;
SQL
  } | db
  test "$(db -c "SELECT to_regclass('serving.dashboard_current') IS NULL")" = t
fi
db -f 003_dashboard.sql >/dev/null
db -f 003_dashboard.sql >/dev/null
db <<'EMPTY_CHECK'
-- Owner-side acceptance on a new, empty dashboard. Leaves no rows.
DO $check$
DECLARE rel text;
BEGIN
  IF (SELECT array_agg(version ORDER BY version) FROM ops.schema_migrations) IS DISTINCT FROM ARRAY[1,2,3]
      OR EXISTS (SELECT FROM serving.dashboard_current)
      OR EXISTS (SELECT FROM serving.dashboard_releases)
      OR EXISTS (SELECT FROM serving.dashboard_rows)
      OR (SELECT count(*) FROM pg_inherits WHERE inhparent='serving.dashboard_rows'::regclass) <> 11
      OR (SELECT count(*) FROM pg_index WHERE indexrelid IN
         ('serving.dashboard_asset_dates'::regclass,'serving.dashboard_cell_dates'::regclass)
         AND indisvalid AND indisready) <> 2 THEN
    RAISE EXCEPTION 'unexpected version, data or indexes';
  END IF;
  IF NOT has_schema_privilege('grr_p4','dev_4','CREATE')
     OR has_schema_privilege('grr_p4','serving','CREATE')
     OR NOT has_function_privilege('grr_publisher','serving.publish_dashboard(text)','EXECUTE')
     OR (SELECT count(*) FROM pg_roles WHERE rolname IN ('grr_p1','grr_p2','grr_p3','grr_p4')
         AND has_function_privilege(rolname,'serving.publish_dashboard(text)','EXECUTE')) <> 0 THEN
    RAISE EXCEPTION 'role mismatch';
  END IF;
  FOREACH rel IN ARRAY ARRAY['serving.dashboard_current','serving.dashboard_rows','serving.dashboard_releases']
  LOOP
    IF NOT has_table_privilege('grr_p4',rel,'SELECT')
       OR has_table_privilege('grr_p4',rel,'INSERT,UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('grr_publisher',rel,'INSERT,UPDATE,DELETE,TRUNCATE') THEN
      RAISE EXCEPTION 'unexpected privileges on %',rel;
    END IF;
  END LOOP;
END
$check$;
SELECT 'SCHEMA_OK','1,2,3','11 partitions','2 indexes','empty tables';
SET ROLE grr_p4;
SELECT 'P4_PIN',count(*) FROM serving.dashboard_current c
JOIN serving.dashboard_releases d USING (release_id)
JOIN ops.dataset_releases r USING (release_id)
WHERE c.singleton AND r.status='validated';
SELECT 'P4_RIGHTS',current_user,has_schema_privilege(current_user,'dev_4','CREATE'),
       has_table_privilege(current_user,'serving.dashboard_current','UPDATE'),
       has_function_privilege(current_user,'serving.publish_dashboard(text)','EXECUTE');
RESET ROLE;
EMPTY_CHECK
db <<'FIXTURE'
-- Only run in the disposable instance created by 003_isolated.sh.
SET ROLE grr_migrator;
BEGIN;
INSERT INTO ops.dataset_releases VALUES ('abort','fixture','test','test','staging');
INSERT INTO serving.dashboard_releases VALUES ('abort','{"release_id":"abort"}');
ROLLBACK;
DO $$
DECLARE item jsonb;
BEGIN
 IF EXISTS (SELECT FROM ops.dataset_releases WHERE release_id='abort') OR EXISTS (SELECT FROM serving.dashboard_releases) THEN
   RAISE EXCEPTION 'staging was not rolled back';
 END IF;
 INSERT INTO ops.dataset_releases
 SELECT k,'fixture','test','test',CASE WHEN k='stage' THEN 'staging' ELSE 'validated' END
 FROM unnest(ARRAY['1','a','b','stage','bronze']) k;
 FOREACH item IN ARRAY ARRAY['{}'::jsonb,'{"release_id":null}','{"release_id":"wrong"}','{"release_id":1}'] LOOP
  BEGIN
   INSERT INTO serving.dashboard_releases VALUES ('1',item);
   RAISE EXCEPTION 'invalid manifest accepted';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
 END LOOP;
 INSERT INTO serving.dashboard_releases
 SELECT k,jsonb_build_object('release_id',k) FROM unnest(ARRAY['a','b','stage']) k;
 INSERT INTO serving.dashboard_rows
 SELECT k,d,'key',jsonb_build_object('release_id',k,'score',NULL,'reason','unavailable')
 FROM unnest(ARRAY['a','b']) k CROSS JOIN unnest(ARRAY['assets','asset_cells','scores','exposure','traffic',
    'labels_daily','disruptions','alerts','matches','alert_match_states','drivers']) d;
 BEGIN
  INSERT INTO serving.dashboard_rows VALUES ('a','scores','key','{}');
  RAISE EXCEPTION 'duplicate row accepted';
 EXCEPTION WHEN unique_violation THEN NULL;
 END;
 BEGIN
  INSERT INTO serving.dashboard_rows VALUES ('a','unknown','key','{}');
  RAISE EXCEPTION 'unknown dataset accepted';
 EXCEPTION WHEN check_violation THEN NULL;
 END;
END $$;
SELECT 'STAGE_OK','rollback','4 invalid manifests rejected','22 rows','duplicate and unknown dataset rejected';
RESET ROLE;
SET SESSION AUTHORIZATION grr_p4;
BEGIN;
CREATE TABLE dev_4.probe_003(n integer);
INSERT INTO dev_4.probe_003 VALUES(1);
ROLLBACK;
DO $$
BEGIN
 IF to_regclass('dev_4.probe_003') IS NOT NULL THEN RAISE EXCEPTION 'dev rollback failed'; END IF;
 BEGIN
  UPDATE serving.dashboard_current SET release_id='b';
  RAISE EXCEPTION 'unexpected pointer write';
 EXCEPTION WHEN insufficient_privilege THEN NULL;
 END;
 BEGIN
  PERFORM serving.publish_dashboard('a');
  RAISE EXCEPTION 'unexpected P4 activation';
 EXCEPTION WHEN insufficient_privilege THEN NULL;
 END;
END $$;
SELECT 'P4_DENIAL_OK',current_user,'dev write and rollback';
RESET SESSION AUTHORIZATION;
SET ROLE grr_publisher;
DO $$
DECLARE k text;
BEGIN
 FOREACH k IN ARRAY ARRAY['absent','stage','bronze'] LOOP
  BEGIN
   PERFORM serving.publish_dashboard(k);
   RAISE EXCEPTION 'invalid release activated';
  EXCEPTION WHEN raise_exception THEN
   IF SQLERRM <> 'Unknown or unvalidated dashboard release' THEN RAISE; END IF;
  END;
 END LOOP;
 BEGIN
  INSERT INTO serving.dashboard_current VALUES (true,'a');
  RAISE EXCEPTION 'publisher directly changed pointer';
 EXCEPTION WHEN insufficient_privilege THEN NULL;
 END;
END $$;
BEGIN;
SELECT serving.publish_dashboard('a');
ROLLBACK;
DO $$ BEGIN IF EXISTS (SELECT FROM serving.dashboard_current) THEN RAISE EXCEPTION 'first rollback failed'; END IF; END $$;
SELECT 'INVALID_CANDIDATES_REJECTED','first activation rollback empty';
SELECT serving.publish_dashboard('a');
SELECT serving.publish_dashboard('a');
BEGIN;
SELECT serving.publish_dashboard('b');
ROLLBACK;
RESET ROLE;
SET SESSION AUTHORIZATION grr_p4;
DO $$
DECLARE pinned text;
BEGIN
 SELECT c.release_id INTO STRICT pinned FROM serving.dashboard_current c
 JOIN serving.dashboard_releases d USING (release_id)
 JOIN ops.dataset_releases r USING (release_id)
 WHERE c.singleton AND r.status='validated' AND d.manifest->>'release_id'=c.release_id;
 IF pinned <> 'a' OR (SELECT count(*) FROM serving.dashboard_rows WHERE release_id=pinned
       AND payload->'score'='null'::jsonb AND payload->>'reason'='unavailable')<>11 THEN
   RAISE EXCEPTION 'pinned readback failed';
 END IF;
END $$;
PREPARE read_rows(text,text) AS SELECT row_key,payload FROM serving.dashboard_rows
 WHERE release_id=$1 AND dataset=$2 ORDER BY row_key LIMIT 50001;
EXECUTE read_rows('a','scores');
DEALLOCATE read_rows;
RESET SESSION AUTHORIZATION;
SET ROLE grr_publisher;
SELECT serving.publish_dashboard('b');
DO $$ BEGIN IF (SELECT release_id FROM serving.dashboard_current) IS DISTINCT FROM 'b' THEN RAISE EXCEPTION 'switch failed'; END IF; END $$;
SELECT serving.publish_dashboard('a');
DO $$ BEGIN
 IF (SELECT release_id FROM serving.dashboard_current) IS DISTINCT FROM 'a' OR EXISTS (SELECT FROM serving.active_release)
 THEN RAISE EXCEPTION 'rollback or base isolation failure'; END IF;
END $$;
RESET ROLE;
SELECT 'DRILL_OK','a retry','interrupted b kept a','a to b to a','base untouched';
FIXTURE
pg_ctl -D "$box/data" -m fast -w stop >/dev/null
test ! -f "$box/data/postmaster.pid"
echo ISOLATED_STOPPED
if [[ "$box" =~ ^/tmp/grr003\.[a-zA-Z0-9]{8}$ && -O "$box" && ! -L "$box" ]];then rm -r -- "$box";fi
