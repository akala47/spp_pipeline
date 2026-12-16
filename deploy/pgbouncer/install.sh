#!/usr/bin/env bash
# Install or update PgBouncer on the VPS, next to Postgres. Safe to run again.
#
#   sudo deploy/pgbouncer/install.sh
#
# Needs: Ubuntu, Postgres on this VPS, and the database "spp" with its schema
# (DEPLOY_VPS.md, steps 5 and 8). It does not change Postgres settings,
# pg_hba.conf, the firewall or .env. The pipeline continues to use port 5432.
#
# An update restarts PgBouncer: the applications must connect again.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ETC=/etc/pgbouncer
DB=spp

[[ $EUID -eq 0 ]] || { echo "ERROR: run with sudo" >&2; exit 1; }

pg() { (cd / && runuser -u postgres -- psql -X -q -v ON_ERROR_STOP=1 -d "$DB" "$@"); }

pg -c 'SELECT 1 FROM timestamps LIMIT 1' >/dev/null || {
    echo "ERROR: cannot read table timestamps in database $DB. Do steps 5 and 8 first." >&2
    exit 1
}

if ! command -v pgbouncer >/dev/null; then
    apt-get update -q
    DEBIAN_FRONTEND=noninteractive apt-get install -y -q pgbouncer
fi
version=$(pgbouncer --version | awk 'NR==1 {print $2}')
if [[ $(printf '%s\n' 1.21.0 "$version" | sort -V | head -1) != 1.21.0 ]]; then
    echo "ERROR: PgBouncer $version is too old (1.21 or later is necessary)" >&2
    exit 1
fi

# A second [pgbouncer] line sets every setting back to its default, without a
# message: no login rules, no limits. Refuse it.
if grep -qE '^[[:space:]]*\[' "$ETC/local.ini" 2>/dev/null; then
    echo "ERROR: remove the [section] lines from $ETC/local.ini" >&2
    exit 1
fi

echo "==> roles"
pg < "$HERE/roles.sql"

# The password of pgbouncer_auth: made one time, then kept.
password=$(sed -n 's/^"pgbouncer_auth" "\([0-9a-f]*\)"$/\1/p' "$ETC/userlist.txt" 2>/dev/null || true)
[[ -n $password ]] || password=$(openssl rand -hex 24)
# stdin, not arguments: other users can see arguments in `ps`.
pg <<SQL
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET password_encryption = 'scram-sha-256';
ALTER ROLE pgbouncer_auth PASSWORD '$password';
SQL

echo "==> configuration"
if [[ -f $ETC/pgbouncer.ini && ! -f $ETC/pgbouncer.ini.orig ]]; then
    cp -p "$ETC/pgbouncer.ini" "$ETC/pgbouncer.ini.orig"
fi
(umask 077; printf '"pgbouncer_auth" "%s"\n' "$password" > "$ETC/userlist.txt.new")
chown postgres:postgres "$ETC/userlist.txt.new"
chmod 640 "$ETC/userlist.txt.new"
mv "$ETC/userlist.txt.new" "$ETC/userlist.txt"
install -o postgres -g postgres -m 640 "$HERE/pgbouncer.ini" "$HERE/pgbouncer_hba.conf" "$ETC/"
if [[ ! -f $ETC/local.ini ]]; then
    printf '; Settings for this VPS only. install.sh does not replace this file.\n; Write "key = value" lines only. No [section] lines.\n' > "$ETC/local.ini"
    chown postgres:postgres "$ETC/local.ini"
    chmod 640 "$ETC/local.ini"
fi
install -D -m 644 "$HERE/systemd-override.conf" /etc/systemd/system/pgbouncer.service.d/spp.conf

echo "==> restart"
systemctl daemon-reload
systemctl enable -q pgbouncer
systemctl restart pgbouncer

for _ in $(seq 1 20); do
    if (cd / && runuser -u postgres -- psql -X -qAt -h /var/run/postgresql -p 6432 -U pgbouncer -d pgbouncer -c 'SHOW VERSION') 2>/dev/null; then
        echo "OK: PgBouncer listens on port 6432. Next: sudo deploy/pgbouncer/add-app.sh <name>"
        exit 0
    fi
    sleep 0.5
done
echo "ERROR: PgBouncer does not answer. See /var/log/postgresql/pgbouncer.log" >&2
exit 1
