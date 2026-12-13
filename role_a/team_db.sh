#!/usr/bin/env bash
# Run on the master. No TCP, passwords, forwarded sockets or project-wide admin grants.
set -euo pipefail
umask 077
src=$(cd "$(dirname "$0")" && pwd)
owner=yp2933_nyu_edu
sock="/tmp/grr-db-$(id -u "$owner")"
data="$HOME/global-risk-radar/postgres-v1"
port=55437
unset PGSERVICE PGOPTIONS PGPASSWORD PGDATABASE PGUSER PGHOST PGPORT PGHOSTADDR
sql() {
  psql -XqAt -v ON_ERROR_STOP=on "host=$sock port=$port requirepeer=$owner dbname=$1 user=$2" "${@:3}"
}
if [[ "$1" == check ]]; then
  i=${2:-1}
  [[ $i =~ ^[1-4]$ ]] || exit 2
  result=$(sql grr "grr_p$i" -v i="$i" <<'SQL'
SELECT current_user,release_id,accepted_rows,coverage FROM serving.bronze_catalog;
BEGIN;
CREATE TABLE dev_:i.grr_peer_probe(n integer);
INSERT INTO dev_:i.grr_peer_probe VALUES(1);
SELECT 'WRITE_OK',count(*) FROM dev_:i.grr_peer_probe;
ROLLBACK;
SELECT 'ROLLBACK_OK' WHERE to_regclass('dev_' || :'i' || '.grr_peer_probe') IS NULL;
SELECT 'READER_ONLY' WHERE NOT has_table_privilege('serving.active_release','UPDATE')
  AND NOT has_function_privilege('serving.publish(text)','EXECUTE');
SQL
)
  printf '%s\n' "$result"
  expected="grr_p$i|formal-2024-22yH5g|452939604|CLOSED_WITH_EXCLUSIONS"
  [[ "$result" == "$expected"$'\nWRITE_OK|1\nROLLBACK_OK\nREADER_ONLY' ]] || exit 1
  exit 0
fi
[[ $(whoami) == "$owner" && $(hostname -s) == nyu-dataproc-m ]]
if [[ "$1" == init ]]; then
  [[ $# == 4 && ! -e "$data" && ! -e "$sock" ]]
  shift
  users=("$owner" "$@")
  [[ $(for u in "${users[@]}"; do [[ $u =~ ^[a-z0-9_]+$ ]] && id -u "$u"; done | sort -u | wc -l) == 4 ]]
  mkdir -m 700 "$data"
  initdb -D "$data/data" -U grr_admin --auth-local=peer --auth-host=reject --encoding=UTF8 --no-locale >/dev/null
  cat >"$data/data/pg_hba.conf" <<'HBA'
local all grr_admin peer map=admins
local grr grr_p1,grr_p2,grr_p3,grr_p4 peer map=team
local all all reject
HBA
  echo "admins $owner grr_admin" >"$data/data/pg_ident.conf"
  for i in 1 2 3 4; do echo "team ${users[i-1]} grr_p$i"; done >>"$data/data/pg_ident.conf"
  cat >>"$data/data/postgresql.conf" <<PG
listen_addresses = ''
unix_socket_directories = '$sock'
port = $port
shared_buffers = '16MB'
work_mem = '1MB'
max_connections = 16
max_parallel_workers = 0
PG
elif [[ "$1" == start ]]; then
  [[ -f "$data/data/PG_VERSION" ]]
elif [[ "$1" != migrate ]]; then
  echo 'Usage: team_db.sh init P2_LOGIN P3_LOGIN P4_LOGIN | start | migrate | check PERSON_NUMBER' >&2
  exit 2
fi
if [[ "$1" != migrate ]]; then
  if [[ ! -e $sock ]]; then mkdir -m 711 "$sock"; fi
  [[ -d "$sock" && ! -L "$sock" && -O "$sock" && $(stat -c %a "$sock") == 711 ]]
  pg_ctl -D "$data/data" -l "$data/server.log" -w start
fi
if [[ $(sql postgres grr_admin -c "SELECT count(*) FROM pg_database WHERE datname='grr'") == 0 ]]; then
  sql postgres grr_admin -c 'CREATE DATABASE grr'
fi
sql grr grr_admin -f "$src/001_namespaces.sql" >/dev/null
sql grr grr_admin -f "$src/002_team.sql" >/dev/null
index="$HOME/global-risk-radar/formal-2024-22yH5g/closeout/releases.csv"
digest=3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680
echo "$digest  $index" | sha256sum -c -
sql grr grr_admin -v digest="$digest" <<'SQL'
BEGIN;
SET LOCAL ROLE grr_migrator;
INSERT INTO ops.dataset_releases VALUES
('formal-2024-22yH5g','/user/yp2933_nyu_edu/global-risk-radar/formal/formal-2024-22yH5g/closeout/releases.csv',
 'grr.bronze.v1','ab4b487dab3be98315bbae3d7bf4e288acd37265824b06bd6c52f7a6b0f4bd58','validated')
ON CONFLICT DO NOTHING;
INSERT INTO ops.bronze_inventory VALUES
('formal-2024-22yH5g',:'digest',1189,201743,452939604,0,'CLOSED_WITH_EXCLUSIONS')
ON CONFLICT DO NOTHING;
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM serving.bronze_catalog WHERE release_id='formal-2024-22yH5g'
    AND accepted_rows=452939604 AND release_days=1189 AND source_zips=201743 AND rejected_rows=0
    AND index_sha256='3d1e8f38966abfff8c7826be0ad226da004a308fb1d3f9677a1f861738e7f680') THEN
   RAISE EXCEPTION 'Unexpected immutable inventory';
 END IF;
END $$;
COMMIT;
SELECT 'PG_SHARED_OK',current_setting('server_version'),current_setting('listen_addresses')='',
  (SELECT count(*) FROM ops.schema_migrations),(SELECT count(*) FROM serving.bronze_catalog);
SQL
