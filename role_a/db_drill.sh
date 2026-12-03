#!/usr/bin/env bash
# Isolated, socket-only PostgreSQL. Never uses or alters a shared endpoint.
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
dbdir=$(mktemp -d)
bindir=$(dirname "$(command -v postgres)")
"$bindir/initdb" -D "$dbdir/data" -A trust --no-locale >"$dbdir/init.log"
export PGHOST="$dbdir" PGPORT=15432 PGDATABASE=postgres PGUSER=$(whoami)
"$bindir/pg_ctl" -D "$dbdir/data" -l "$dbdir/server.log" -o "-k $dbdir -p $PGPORT -c listen_addresses=''" -w start
trap '"$bindir/pg_ctl" -D "$dbdir/data" -m fast -w stop >/dev/null' EXIT
sql() { "$bindir/psql" -XqAt --set=ON_ERROR_STOP=on "$@"; }
sql -f "$src/001_namespaces.sql" >/dev/null
sql -f "$src/001_namespaces.sql" >/dev/null
sql -c "SET ROLE grr_publisher; INSERT INTO ops.dataset_releases VALUES('first','fixture/first','v1','test','validated'),('next','fixture/next','v1','test','staging'); SELECT serving.publish('first');"
for i in 1 2 3 4; do
  sql -c "BEGIN; SET ROLE grr_dev_$i; CREATE TABLE dev_$i.write_test(n int); ROLLBACK;"
done
if sql -c "SET ROLE grr_reader; UPDATE serving.active_release SET release_id='next'" 2>"$dbdir/denied"; then exit 1; fi
grep -q 'permission denied' "$dbdir/denied"
if sql -c "SET ROLE grr_publisher; SELECT serving.publish('next')" 2>"$dbdir/invalid"; then exit 1; fi
grep -q 'not passed validation' "$dbdir/invalid"
# Simulate loss of the publication session before commit. A second session reads throughout.
PGAPPNAME=grr_drill_writer sql -c "BEGIN; SET ROLE grr_publisher; UPDATE ops.dataset_releases SET status='validated' WHERE release_id='next'; SELECT serving.publish('next'); SELECT pg_sleep(30); COMMIT;" >"$dbdir/writer" 2>&1 &
writer=$!
pid=""
for _ in $(seq 1 60); do
  pid=$(sql -c "SELECT pid FROM pg_stat_activity WHERE application_name='grr_drill_writer' AND wait_event='PgSleep'")
  [[ -n "$pid" ]] && break
  sleep 0.2
done
[[ -n "$pid" ]]
read_active() { sql -c 'SET ROLE grr_reader; SELECT release_id FROM serving.active_release'; }
[[ $(read_active) == first ]]
sql -c "SELECT pg_terminate_backend($pid)" | grep -q t
wait "$writer" && exit 1
[[ $(read_active) == first ]]
sql -c "BEGIN; SET ROLE grr_publisher; UPDATE ops.dataset_releases SET status='validated' WHERE release_id='next'; SELECT serving.publish('next'); COMMIT;"
[[ $(read_active) == next ]]
echo "PG_DRILL_OK migrations=1 reapplied=yes isolated_roles=4 reader_write=denied interrupted_pointer=first validated_pointer=next"
