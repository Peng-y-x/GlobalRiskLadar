#!/usr/bin/env bash
# Check either the real catalog as its operator or a private publication exercise.
set -euo pipefail
umask 077
src=$(cd "$(dirname "$0")" && pwd)
unset PGSERVICE PGPASSWORD PGOPTIONS PGHOSTADDR
mode=${1:?use shared or drill}
if [[ "$mode" == shared ]]; then
  [[ $(whoami) == yp2933_nyu_edu ]]
  export PGHOST=/tmp/grr-db-$(id -u) PGUSER=grr_admin PGPORT=55437
elif [[ "$mode" == drill ]]; then
  export PGHOST=$(mktemp -d) PGUSER=$(whoami) PGPORT=15538
  initdb -D "$PGHOST/data" --auth-local=peer --auth-host=reject --no-locale --encoding=UTF8 >/dev/null
  pg_ctl -D "$PGHOST/data" -l "$PGHOST/log" -o "-k $PGHOST -p $PGPORT -c listen_addresses='' -c shared_buffers=12MB" -w start
  trap 'pg_ctl -D "$PGHOST/data" -m fast -w stop >/dev/null' EXIT
  createdb grr
else
  exit 2
fi
export PGDATABASE=grr
sql() { psql -XqAt -v ON_ERROR_STOP=on "dbname=grr requirepeer=$(whoami)" "$@"; }
date -u '+%FT%TZ'
if [[ $mode == drill ]]; then
  for i in 1 2; do
    sql -f "$src/001_namespaces.sql" >/dev/null
    sql -f "$src/002_team.sql" >/dev/null
  done
  sql -c "SET ROLE grr_migrator; INSERT INTO ops.dataset_releases VALUES
    ('before','fixture/b11-as-published','fixture-v1','test','validated'),
    ('after','fixture/b11-restated','fixture-v1','test','staging');"
  sql -c "SET ROLE grr_publisher; SELECT serving.publish('before');"
fi
[[ $(sql -c "SELECT count(*) FROM ops.schema_migrations WHERE version IN (1,2)") == 2 ]]
[[ $(sql -c "SELECT current_setting('listen_addresses')=''") == t ]]
for i in 1 2 3 4; do
  sql -v i="$i" <<'SQL'
BEGIN;
SET LOCAL ROLE grr_p:i;
DO $$
DECLARE n int; found_count int;
BEGIN
  SELECT count(*) INTO found_count FROM ops.dataset_releases WHERE status='validated';
  IF found_count<1 THEN RAISE EXCEPTION 'No readable release'; END IF;
  FOR n IN 1..4 LOOP
    IF has_schema_privilege('dev_'||n,'CREATE')<>(current_user='grr_p'||n) THEN
      RAISE EXCEPTION 'Schema boundary failure';
    END IF;
  END LOOP;
  IF has_function_privilege('serving.publish(text)','EXECUTE') THEN RAISE EXCEPTION 'Unexpected publisher'; END IF;
  BEGIN
    UPDATE serving.active_release SET release_id=release_id;
    RAISE EXCEPTION 'Reader can write';
  EXCEPTION WHEN insufficient_privilege THEN NULL; END;
  BEGIN
    UPDATE ops.dataset_releases SET status='validated';
    RAISE EXCEPTION 'Reader can approve';
  EXCEPTION WHEN insufficient_privilege THEN NULL; END;
END $$;
CREATE TABLE dev_:i.probe_i03(k integer);
INSERT INTO dev_:i.probe_i03 VALUES(1);
SELECT current_user,'READ_OK',count(*),'WRITE_ROLLED_BACK' FROM dev_:i.probe_i03;
ROLLBACK;
SQL
  [[ $(sql -c "SELECT to_regclass('dev_$i.probe_i03') IS NULL") == t ]]
done
if [[ $mode == shared ]]; then
  [[ $(sql -c "SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL") == 0 ]]
  [[ $(sql -c "SELECT count(*) FROM pg_ident_file_mappings WHERE map_name='team' AND error IS NULL") == 4 ]]
  [[ $(sql -c "SELECT count(*) FROM serving.bronze_catalog WHERE release_id='formal-2024-22yH5g' AND accepted_rows=452939604") == 1 ]]
  echo 'SHARED_ROLES_OK mapped=4 role_checks=4 shared_write=denied'
  bash "$src/team_db.sh" check
  exit
fi
read_active() { sql -c 'SET ROLE grr_reader; SELECT release_id FROM serving.active_release'; }
[[ $(read_active) == before ]]
if sql -c "SET ROLE grr_publisher; SELECT serving.publish('after')" 2>"$PGHOST/invalid"; then exit 1; fi
grep -q 'not passed validation' "$PGHOST/invalid"
promotion="BEGIN; SET LOCAL ROLE grr_migrator; UPDATE ops.dataset_releases SET status='validated' WHERE release_id='after';
 SET LOCAL ROLE grr_publisher; SELECT serving.publish('after');"
PGAPPNAME=grr_i03_candidate sql -c "$promotion SELECT pg_sleep(60); COMMIT;" >"$PGHOST/writer" 2>&1 &
writer=$!
pid=""
for _ in $(seq 1 60); do
  pid=$(sql -c "SELECT pid FROM pg_stat_activity WHERE application_name='grr_i03_candidate' AND wait_event='PgSleep'")
  [[ -n "$pid" ]] && break
  sleep 0.2
done
[[ "$pid" =~ ^[0-9]+$ ]]
for _ in 1 2 3; do [[ $(read_active) == before ]]; done
[[ $(sql -c "SELECT pg_terminate_backend($pid)") == t ]]
if wait "$writer"; then exit 1; fi
[[ $(read_active) == before ]]
[[ $(sql -c "SELECT status FROM ops.dataset_releases WHERE release_id='after'") == staging ]]
sql -c "$promotion COMMIT;"
[[ $(read_active) == after ]]
echo 'I03_PG_OK unvalidated=denied reads_during=3 interruption=before retry=after'
date -u '+%FT%TZ'
