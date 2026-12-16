#!/usr/bin/env bash
# Test install.sh and add-app.sh in a throwaway Ubuntu 24.04 container (the
# VPS release), with its own Postgres. Needs Docker. Touches nothing else.
#
#   deploy/pgbouncer/test_install.sh
# shellcheck disable=SC2016   # '$$' and similar are for SQL, not the shell
set -euo pipefail

if [[ ${1:-} != --inside ]]; then
    repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
    # systemd must be process 1, as on the VPS, so the container is privileged.
    c=$(docker run -d --privileged --cgroupns=private --tmpfs /run --tmpfs /run/lock \
        -v "$repo:/repo:ro" ubuntu:24.04 bash -c \
        'apt-get update -qq && apt-get install -y -qq systemd systemd-sysv >/dev/null 2>&1; exec /sbin/init')
    trap 'docker rm -f "$c" >/dev/null' EXIT
    for _ in $(seq 1 120); do
        docker exec "$c" systemctl is-system-running 2>/dev/null | grep -qE 'running|degraded' && break
        sleep 1
    done
    docker exec "$c" /repo/deploy/pgbouncer/test_install.sh --inside
    exit
fi

fails=0
ok()   { echo "ok    $1"; }
bad()  { echo "FAIL  $1"; fails=$((fails + 1)); }
pass() { local n=$1; shift; if out=$("$@" 2>&1); then ok "$n"; else bad "$n: $out"; fi; }
# deny NAME PATTERN CMD...: CMD must fail, with PATTERN in the message
deny() { local n=$1 p=$2; shift 2
         if out=$("$@" 2>&1); then bad "$n: was accepted"
         elif grep -qiE "$p" <<< "$out"; then ok "$n"; else bad "$n: $out"; fi; }
is()   { if [[ $2 == "$3" ]]; then ok "$1"; else bad "$1: got '$2', expected '$3'"; fi; }
q()    { psql -XqAt -v ON_ERROR_STOP=1 "$@"; }
su_pg() { (cd / && runuser -u postgres -- "$@"); }

apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq postgresql postgresql-contrib openssl iproute2 >/dev/null 2>&1
systemctl start postgresql
su_pg psql -Xq -c "CREATE ROLE spp LOGIN PASSWORD 'ownerpw'" -c "CREATE DATABASE spp OWNER spp"
OWNER=postgresql://spp:ownerpw@127.0.0.1:5432/spp
q "$OWNER" -f /repo/schema/01_schema.sql >/dev/null
q "$OWNER" -v seed_from=2026-11-01 -v seed_to=2026-12-31 -f /repo/schema/02_seed.sql >/dev/null
q "$OWNER" -c "INSERT INTO rt_lmp (timestamp_id, interval_central, settlement_location, lmp)
    SELECT id, ts_central, 'N' || n, n FROM timestamps, generate_series(1, 20) n
    WHERE ts_central >= '2026-12-01' AND ts_central < '2026-12-08'"

echo "--- install"
pass "install" /repo/deploy/pgbouncer/install.sh
if ((fails)); then tail -n 20 /var/log/postgresql/pgbouncer.log; exit 1; fi
before=$(cat /etc/pgbouncer/userlist.txt)
printf 'max_client_conn = 1500\n' >> /etc/pgbouncer/local.ini
pass "install again" /repo/deploy/pgbouncer/install.sh
is "the lookup password does not change" "$(cat /etc/pgbouncer/userlist.txt)" "$before"
admin() { su_pg psql -XqAt -h /var/run/postgresql -p 6432 -U pgbouncer -d pgbouncer -c "$1"; }
is "systemd file limit applies" "$(systemctl show -p LimitNOFILE --value pgbouncer)" 10000
is "local.ini is kept and has priority" "$(admin 'SHOW CONFIG' | awk -F'|' '$1=="max_client_conn"{print $2}')" 1500

cp -p /etc/pgbouncer/local.ini /tmp/local.ini; echo '[pgbouncer]' >> /etc/pgbouncer/local.ini
deny "a section line in local.ini is refused" "section" /repo/deploy/pgbouncer/install.sh
cp -p /tmp/local.ini /etc/pgbouncer/local.ini

echo "--- access"
dsn() { /repo/deploy/pgbouncer/add-app.sh "$@" | grep -o 'postgresql://.*' | sed 's/<HOST>/127.0.0.1/'; }
APP=$(dsn dash)
is "application reads data" "$(q "$APP" -c "SELECT count(*) FROM rt_lmp WHERE settlement_location='N1'")" 2016
is "statement_timeout applies" "$(q "$APP" -c 'SHOW statement_timeout')" 30s
deny "write refused" "read-only transaction" q "$APP" -c "DELETE FROM rt_lmp"
deny "write refused when read-only is turned off" "permission denied" \
    q "$APP" -c "BEGIN; SET TRANSACTION READ WRITE; DELETE FROM rt_lmp; COMMIT"
deny "application cannot read password hashes" "permission denied" q "$APP" -c "SELECT * FROM pgbouncer.get_auth('app_dash')"
deny "owner refused through the pooler" "authentication failed|no such user" q "${OWNER/5432/6432}" -c 'SELECT 1'
su_pg psql -Xq -c "CREATE ROLE stranger LOGIN PASSWORD 'x'"
deny "login outside spp_read refused" "authentication failed|no such user" q postgresql://stranger:x@127.0.0.1:6432/spp -c 'SELECT 1'
deny "wrong password refused" "authentication failed" q postgresql://app_dash:x@127.0.0.1:6432/spp -c 'SELECT 1'
deny "admin console refused to applications" "login rejected|authentication|no such" q "${APP/\/spp\?//pgbouncer?}" -c 'SHOW POOLS'
deny "add-app refuses a duplicate" "exists" /repo/deploy/pgbouncer/add-app.sh dash
NEW=$(dsn dash --rotate)
is "rotated password works" "$(q "$NEW" -c 'SELECT 1')" 1
deny "old password refused" "authentication failed" q "$APP" -c 'SELECT 1'
APP=$NEW

ip addr add 10.99.0.1/32 dev lo
REMOTE=${APP/127.0.0.1/10.99.0.1}
is "other computer with TLS" "$(q "$REMOTE" -c 'SELECT 1')" 1
deny "other computer without TLS refused" "login rejected" q "${REMOTE/sslmode=require/sslmode=disable}" -c 'SELECT 1'

q "$OWNER" -c "SELECT ensure_month_partition('rt_lmp', '2027-03-01')" >/dev/null
is "new partition is readable" "$(q "$APP" -c 'SELECT count(*) FROM rt_lmp_y2027m03')" 0

echo "--- users x applications: 10 applications, 100 clients each"
cat > /tmp/q.sql <<'SQL'
\set n random(1, 20)
\set d random(1, 7)
SELECT timestamp_id, lmp FROM rt_lmp WHERE settlement_location = 'N' || :n::int
  AND timestamp_id >= '2026120' || :d::int || 'HB00MB00' AND timestamp_id < '2026120' || :d::int || 'HB24';
\sleep 500 ms
SQL
pids=()
for i in $(seq 1 10); do
    d=$(dsn "load$i")
    pgbench -n -M prepared -c 100 -j 2 -T 20 -f /tmp/q.sql "$d" > "/tmp/bench$i" 2>&1 & pids+=($!)
done
peak=0 clients=0
for _ in $(seq 1 36); do
    n=$(su_pg psql -XqAt -c "SELECT count(*) FROM pg_stat_activity WHERE datname='spp' AND usename <> 'postgres'")
    c=$(admin 'SHOW LISTS' | awk -F'|' '$1=="used_clients"{print $2}')
    if ((n > peak)); then peak=$n; fi
    if ((c > clients)); then clients=$c; rss=$(ps -o rss= -p "$(pidof pgbouncer)"); fi
    sleep 0.5
done
rc=0; for p in "${pids[@]}"; do wait "$p" || rc=1; done
is "all pgbench runs finish" "$rc" 0
if ((rc)); then tail -n 5 /tmp/bench*; fi
is "no failed queries" "$(cat /tmp/bench* | awk '/failed transactions/{s+=$5} END{print s+0}')" 0
if ((clients >= 1000)); then ok "$clients clients at the same time"; else bad "only $clients clients"; fi
if ((peak <= 24)); then ok "maximum $peak Postgres connections (limit 24)"; else bad "$peak Postgres connections"; fi
echo "info  PgBouncer memory with $clients TLS clients: $((rss / 1024)) MB"
echo "info  queries/s: $(cat /tmp/bench* | awk '/^tps/{s+=$3} END{printf "%d", s}')"

echo "--- backup"
pass "pg_dump as spp still works" pg_dump "$OWNER" -Fc -f /tmp/spp.dump
su_pg psql -Xq -c "DROP DATABASE spp WITH (FORCE)" -c "CREATE DATABASE spp OWNER spp"
pg_restore -d "$OWNER" --clean --if-exists /tmp/spp.dump >/tmp/restore.log 2>&1 || true
pass "install after a restore" /repo/deploy/pgbouncer/install.sh
is "application reads data after a restore" "$(q "$APP" -c "SELECT count(*) FROM rt_lmp WHERE settlement_location='N1'")" 2016
# spp cannot give objects to postgres: one error for the schema, one for the
# function. install.sh sets the owner again.
is "restore errors are only the owner of schema pgbouncer" \
    "$(grep -c 'error:' /tmp/restore.log || true)" \
    "$(grep -cE '^Command was: ALTER (SCHEMA pgbouncer|FUNCTION pgbouncer\.)' /tmp/restore.log || true)"

echo
if ((fails)); then echo "$fails FAILED"; tail -n 20 /var/log/postgresql/pgbouncer.log; exit 1; fi
echo "all passed"
