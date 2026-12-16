#!/usr/bin/env bash
# Make a read-only login for one application, and print its DSN one time.
#
#   sudo deploy/pgbouncer/add-app.sh NAME            # makes login app_NAME
#   sudo deploy/pgbouncer/add-app.sh NAME --rotate   # new password
#
# One login for each APPLICATION, not for each user: each login has its own
# pool, so a login for each user would divide the pool into useless pieces.
# No PgBouncer restart is necessary.
set -euo pipefail

name=${1:-} action=${2:-}
if [[ ! $name =~ ^[a-z][a-z0-9_]{0,30}$ || ( -n $action && $action != --rotate ) ]]; then
    echo "usage: sudo $0 NAME [--rotate]   (NAME: a-z 0-9 _, starts with a letter)" >&2
    exit 2
fi
[[ $EUID -eq 0 ]] || { echo "ERROR: run with sudo" >&2; exit 1; }

role=app_$name
pg() { (cd / && runuser -u postgres -- psql -X -qAt -v ON_ERROR_STOP=1 -d spp "$@"); }

exists=$(pg -c "SELECT count(*) FROM pg_roles WHERE rolname = '$role'")
if [[ $exists == 1 && $action != --rotate ]]; then
    echo "ERROR: $role exists. Use --rotate for a new password." >&2
    exit 1
elif [[ $exists == 0 && $action == --rotate ]]; then
    echo "ERROR: $role does not exist." >&2
    exit 1
fi

password=$(openssl rand -hex 24)
create=""
[[ $exists == 1 ]] || create="CREATE ROLE $role LOGIN IN ROLE spp_read;
ALTER ROLE $role SET default_transaction_read_only = on;
ALTER ROLE $role SET statement_timeout = '30s';"

# stdin, not arguments: other users can see arguments in `ps`.
pg <<SQL
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET password_encryption = 'scram-sha-256';
BEGIN;
$create
ALTER ROLE $role PASSWORD '$password';
COMMIT;
SQL

cat <<MSG
$role is ready. Save this DSN now; the password is not shown again:

  postgresql://$role:$password@<HOST>:6432/spp?sslmode=require

<HOST>: 127.0.0.1 on the VPS, host.docker.internal in a container on the VPS,
or the VPS address from another computer (DEPLOY_VPS.md, step 17.3).
MSG
