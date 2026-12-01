#!/usr/bin/env bash
# Nightly backup of the warehouse database to Cloudflare R2. See DEPLOY_VPS.md,
# step 13, "Back up the database".
#
# Started by the systemd user timer deploy/systemd/spp-backup.timer (02:40
# Central). Can also be run by hand:
#
#   deploy/vps/backup.sh --check     # check settings, tools, database and R2; upload nothing
#   deploy/vps/backup.sh             # what the timer runs
#   deploy/vps/backup.sh --list      # list the backups in R2
#   deploy/vps/backup.sh --fetch daily/spp_2026-12-01_024000.dump
#                                    # download one backup into BACKUP_LOCAL_DIR/restore/
#                                    # and check its sha256 (for a restore)
#
# Steps:
#   1. pg_dump -Fc into BACKUP_LOCAL_DIR (one consistent snapshot of all tables).
#   2. pg_restore --list on the file: the dump must be readable.
#   3. Optional: encrypt with age to BACKUP_AGE_RECIPIENT (a public key; the
#      private key is not on the VPS, so the VPS cannot read old backups).
#   4. Upload to r2://R2_BUCKET/BACKUP_PREFIX/daily/ with a .sha256 file, and
#      check the size in R2. On BACKUP_WEEKLY_DAY also copy to weekly/, on the
#      first day of the month also to monthly/ (server-side copies).
#   5. Delete local dumps older than BACKUP_LOCAL_KEEP_DAYS.
#
# The script never deletes anything in R2. Set the retention with R2 lifecycle
# rules on the daily/, weekly/ and monthly/ prefixes (DEPLOY_VPS.md).
#
# Settings: ${SPP_BACKUP_CONFIG:-~/.config/spp-backup/backup.env}, KEY=VALUE
# lines (not run as shell code). A variable already set in the environment wins.
#
#   R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET   required
#   BACKUP_PG_DSN           postgresql://spp@localhost:5432/spp (password in ~/.pgpass)
#   BACKUP_PREFIX           spp
#   BACKUP_AGE_RECIPIENT    (empty = no encryption)  age1... public key
#   BACKUP_LOCAL_DIR        ~/backups
#   BACKUP_LOCAL_KEEP_DAYS  3
#   BACKUP_WEEKLY_DAY       7  (1 = Monday ... 7 = Sunday)
#   BACKUP_HEALTHCHECK_URL  (empty = no ping) pinged on success, <url>/fail on failure
#
# State and logs: ${XDG_STATE_HOME:-~/.local/state}/spp-backup/
#   backup.log    full log of each run (also in journalctl --user -u spp-backup)
#   history.tsv   one line per run: time, result, object, size, message
#
# Exit status: 0 = backup uploaded (or --check / --list / --fetch passed);
#              1 = backup failed;
#              3 = cannot run (configuration, missing tool, lock).
set -euo pipefail

# ----------------------------------------------------------------- settings
CONFIG_FILE="${SPP_BACKUP_CONFIG:-$HOME/.config/spp-backup/backup.env}"
if [[ -f "$CONFIG_FILE" ]]; then
    while IFS= read -r line || [[ -n "$line" ]]; do
        [[ "$line" =~ ^[[:space:]]*([A-Z_][A-Z0-9_]*)=(.*)$ ]] || continue
        key="${BASH_REMATCH[1]}"; val="${BASH_REMATCH[2]}"
        val="${val%"${val##*[![:space:]]}"}"                 # trailing spaces
        if [[ "$val" =~ ^\"(.*)\"$ || "$val" =~ ^\'(.*)\'$ ]]; then val="${BASH_REMATCH[1]}"; fi
        [[ -n "${!key+x}" ]] || export "$key=$val"
    done < "$CONFIG_FILE"
    unset line key val
fi

R2_ACCOUNT_ID="${R2_ACCOUNT_ID:-}"
R2_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:-}"
R2_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:-}"
R2_BUCKET="${R2_BUCKET:-}"
R2_ENDPOINT="${R2_ENDPOINT:-https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com}"
BACKUP_PG_DSN="${BACKUP_PG_DSN:-postgresql://spp@localhost:5432/spp}"
BACKUP_PREFIX="${BACKUP_PREFIX:-spp}"
BACKUP_PREFIX="${BACKUP_PREFIX%/}"
BACKUP_AGE_RECIPIENT="${BACKUP_AGE_RECIPIENT:-}"
BACKUP_LOCAL_DIR="${BACKUP_LOCAL_DIR:-$HOME/backups}"
BACKUP_LOCAL_KEEP_DAYS="${BACKUP_LOCAL_KEEP_DAYS:-3}"
BACKUP_WEEKLY_DAY="${BACKUP_WEEKLY_DAY:-7}"
BACKUP_HEALTHCHECK_URL="${BACKUP_HEALTHCHECK_URL:-}"
STATE_DIR="${SPP_BACKUP_STATE_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/spp-backup}"

MODE=backup
FETCH=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --check) MODE=check ;;
        --list)  MODE=list ;;
        --fetch) MODE=fetch; FETCH="${2:-}"; shift
                 [[ "$FETCH" =~ ^(daily|weekly|monthly)/spp_[0-9_-]+\.dump(\.age)?$ ]] || {
                     echo "--fetch needs daily|weekly|monthly/spp_<date>.dump[.age] (see --list)" >&2; exit 3; } ;;
        -h|--help) sed -n '2,49p' "$0"; exit 0 ;;
        *) echo "unknown option: $1" >&2; exit 3 ;;
    esac
    shift
done

mkdir -p "$STATE_DIR"
LOG_FILE="$STATE_DIR/backup.log"
HISTORY_FILE="$STATE_DIR/history.tsv"
RUN_ID="$(date '+%Y%m%dT%H%M%S')-$$"
OBJECT=""
SIZE=""
REPORTED=0
WORK_FILES=()
LOCK_DIR=""

# ----------------------------------------------------------------- helpers
log() {
    local line
    line="$(date '+%Y-%m-%d %H:%M:%S %Z') [$RUN_ID] $*"
    echo "$line"
    echo "$line" >> "$LOG_FILE"
}

# Pings the health check URL. The URL goes to curl on stdin, not on the
# command line (ps shows that). $1 = "" or "/fail"; $2 = message (POST body).
ping_healthcheck() {
    [[ -n "$BACKUP_HEALTHCHECK_URL" ]] || return 0
    printf 'url = "%s%s"\n' "${BACKUP_HEALTHCHECK_URL%/}" "$1" |
        curl -fsS -m 10 --retry 3 -o /dev/null -K - --data-raw "$2" >/dev/null 2>&1 ||
        log "WARNING: health check ping failed"
}

finish() {    # exit_code result message
    log "$2: $3"
    printf '%s\t%s\t%s\t%s\t%s\n' "$(date '+%Y-%m-%d %H:%M:%S %Z')" "$2" \
        "${OBJECT:--}" "${SIZE:--}" "$3" >> "$HISTORY_FILE"
    REPORTED=1
    if [[ "$1" == 0 ]]; then
        ping_healthcheck "" "$3"
    else
        ping_healthcheck "/fail" "$2: $3"
    fi
    exit "$1"
}

fail() { finish 1 failed "$1"; }

# shellcheck disable=SC2329  # run by the EXIT trap
on_exit() {
    local rc=$?
    local f
    for f in "${WORK_FILES[@]+"${WORK_FILES[@]}"}"; do rm -f "$f"; done
    [[ -z "$LOCK_DIR" ]] || rmdir "$LOCK_DIR" 2>/dev/null || true
    if [[ "$rc" != 0 && "$REPORTED" == 0 && "$MODE" == backup ]]; then
        REPORTED=1
        finish 1 failed "stopped by an unexpected error (exit $rc); see $LOG_FILE"
    fi
}
trap on_exit EXIT

file_size() { wc -c < "$1" | tr -d ' '; }

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d' ' -f1
    else
        shasum -a 256 "$1" | cut -d' ' -f1
    fi
}

# rclone remote "sppr2" from environment variables only: no rclone.conf, and
# the keys are not on the command line.
export RCLONE_CONFIG_SPPR2_TYPE=s3
export RCLONE_CONFIG_SPPR2_PROVIDER=Cloudflare
export RCLONE_CONFIG_SPPR2_ENDPOINT="$R2_ENDPOINT"
export RCLONE_CONFIG_SPPR2_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID"
export RCLONE_CONFIG_SPPR2_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
export RCLONE_CONFIG_SPPR2_NO_CHECK_BUCKET=true    # the token cannot create buckets
export RCLONE_CONFIG_SPPR2_ACL=private
REMOTE="sppr2:$R2_BUCKET/$BACKUP_PREFIX"

rc_lone() { rclone --retries 5 --low-level-retries 10 "$@" >>"$LOG_FILE" 2>&1; }

# ---------------------------------------------------------- configuration
missing=""
for v in R2_ACCOUNT_ID R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_BUCKET; do
    [[ -n "${!v}" ]] || missing="$missing $v"
done
if [[ -n "$missing" ]]; then
    REPORTED=1; log "error: not set:$missing (in $CONFIG_FILE)"; exit 3
fi
if ! [[ "$BACKUP_LOCAL_KEEP_DAYS" =~ ^[0-9]+$ && "$BACKUP_WEEKLY_DAY" =~ ^[1-7]$ ]]; then
    REPORTED=1; log "error: BACKUP_LOCAL_KEEP_DAYS must be a number and BACKUP_WEEKLY_DAY 1-7"; exit 3
fi
tools="rclone"
[[ "$MODE" == list || "$MODE" == fetch ]] || tools="$tools pg_dump pg_restore"
[[ -z "$BACKUP_AGE_RECIPIENT" || "$MODE" == list || "$MODE" == fetch ]] || tools="$tools age"
for t in $tools; do
    command -v "$t" >/dev/null 2>&1 || { REPORTED=1; log "error: $t is not installed"; exit 3; }
done

if [[ "$MODE" == list ]]; then
    REPORTED=1
    for p in daily weekly monthly; do
        echo "== $p"
        rclone lsl "$REMOTE/$p/" --exclude '*.sha256' 2>>"$LOG_FILE" | sort -k2,3 || true
    done
    exit 0
fi

if [[ "$MODE" == fetch ]]; then
    REPORTED=1
    dest="$BACKUP_LOCAL_DIR/restore"
    mkdir -p "$dest"; chmod 700 "$dest"
    f="$(basename "$FETCH")"
    if ! rc_lone copyto "$REMOTE/$FETCH" "$dest/$f" || ! rc_lone copyto "$REMOTE/$FETCH.sha256" "$dest/$f.sha256"; then
        log "fetch: download of $FETCH failed (see $LOG_FILE; --list shows the names)"; exit 1
    fi
    want="$(cut -d' ' -f1 "$dest/$f.sha256")"
    if [[ "$(sha256 "$dest/$f")" != "$want" ]]; then
        log "fetch: sha256 does NOT match for $dest/$f: do not restore this file"; exit 1
    fi
    log "fetch: OK, sha256 matches: $dest/$f"
    exit 0
fi

# ---------------------------------------------------------------- the lock
if command -v flock >/dev/null 2>&1; then
    exec 9>"$STATE_DIR/lock.flock"
    flock -n 9 || { REPORTED=1; echo "another backup is running" >&2; exit 3; }
else
    if ! mkdir "$STATE_DIR/lock" 2>/dev/null; then
        REPORTED=1; echo "another backup is running ($STATE_DIR/lock)" >&2; exit 3
    fi
    LOCK_DIR="$STATE_DIR/lock"
fi

# ------------------------------------------------------------------ --check
if [[ "$MODE" == check ]]; then
    REPORTED=1
    log "---- check (bucket $R2_BUCKET, prefix $BACKUP_PREFIX, encryption ${BACKUP_AGE_RECIPIENT:+on}${BACKUP_AGE_RECIPIENT:-off})"
    ok=1
    if pg_dump --schema-only -f /dev/null "$BACKUP_PG_DSN" >>"$LOG_FILE" 2>&1; then
        log "check: database: OK"
    else
        log "check: database: FAILED (pg_dump --schema-only; see $LOG_FILE; ~/.pgpass?)"; ok=0
    fi
    probe="$STATE_DIR/check-$RUN_ID.txt"
    WORK_FILES+=("$probe")
    echo "spp-backup write check $RUN_ID" > "$probe"
    if rc_lone copyto "$probe" "$REMOTE/check/last-check.txt"; then
        log "check: R2 write to $R2_BUCKET/$BACKUP_PREFIX/check/: OK"
    else
        log "check: R2 write: FAILED (see $LOG_FILE; keys, bucket name, account id?)"; ok=0
    fi
    if [[ -n "$BACKUP_AGE_RECIPIENT" ]]; then
        if echo test | age -r "$BACKUP_AGE_RECIPIENT" >/dev/null 2>>"$LOG_FILE"; then
            log "check: age recipient: OK"
        else
            log "check: age recipient: FAILED (BACKUP_AGE_RECIPIENT must be an age1... public key)"; ok=0
        fi
    fi
    if [[ "$ok" == 1 ]]; then log "check: all OK"; exit 0; fi
    exit 1
fi

# -------------------------------------------------------------------- main
log "---- backup start (bucket $R2_BUCKET, prefix $BACKUP_PREFIX)"
mkdir -p "$BACKUP_LOCAL_DIR"
chmod 700 "$BACKUP_LOCAL_DIR"
umask 077

name="spp_$(date '+%Y-%m-%d_%H%M%S').dump"
dump="$BACKUP_LOCAL_DIR/$name"
partial="$dump.partial"
WORK_FILES+=("$partial")

start=$(date +%s)
if ! pg_dump -Fc -f "$partial" "$BACKUP_PG_DSN" >>"$LOG_FILE" 2>&1; then
    fail "pg_dump failed (output in $LOG_FILE)"
fi
mv "$partial" "$dump"
log "pg_dump: $(file_size "$dump") bytes in $(( $(date +%s) - start ))s -> $dump"

if ! entries="$(pg_restore --list "$dump" 2>>"$LOG_FILE")"; then
    fail "pg_restore --list cannot read $dump"
fi
tables="$(printf '%s\n' "$entries" | grep -c ' TABLE DATA ' || true)"
if [[ "$tables" == 0 ]]; then
    fail "the dump has no TABLE DATA entries"
fi
log "pg_restore --list: OK ($tables tables with data)"

upload="$dump"
if [[ -n "$BACKUP_AGE_RECIPIENT" ]]; then
    upload="$dump.age"
    WORK_FILES+=("$upload")
    if ! age -r "$BACKUP_AGE_RECIPIENT" -o "$upload" "$dump" 2>>"$LOG_FILE"; then
        fail "age encryption failed"
    fi
    log "age: encrypted"
fi
SIZE="$(file_size "$upload")"
sumfile="$upload.sha256"
WORK_FILES+=("$sumfile")
printf '%s  %s\n' "$(sha256 "$upload")" "$(basename "$upload")" > "$sumfile"

OBJECT="$BACKUP_PREFIX/daily/$(basename "$upload")"
if ! rc_lone copyto --immutable "$upload" "$REMOTE/daily/$(basename "$upload")"; then
    fail "upload to R2 failed (output in $LOG_FILE)"
fi
if ! rc_lone copyto --immutable "$sumfile" "$REMOTE/daily/$(basename "$sumfile")"; then
    fail "upload of the .sha256 file to R2 failed"
fi
remote_size="$(rclone lsf --format s "$REMOTE/daily/$(basename "$upload")" 2>>"$LOG_FILE" || true)"
if [[ "$remote_size" != "$SIZE" ]]; then
    fail "size in R2 is '${remote_size}', local is $SIZE"
fi
log "upload: OK ($R2_BUCKET/$OBJECT, $SIZE bytes)"

extra=""
copy_to() {   # weekly|monthly
    local f
    for f in "$(basename "$upload")" "$(basename "$sumfile")"; do
        rc_lone copyto --immutable "$REMOTE/daily/$f" "$REMOTE/$1/$f" || return 1
    done
}
if [[ "$(date +%u)" == "$BACKUP_WEEKLY_DAY" ]]; then
    copy_to weekly || fail "copy to weekly/ failed (the daily backup is in R2)"
    extra="$extra +weekly"
fi
if [[ "$(date +%d)" == 01 ]]; then
    copy_to monthly || fail "copy to monthly/ failed (the daily backup is in R2)"
    extra="$extra +monthly"
fi

find "$BACKUP_LOCAL_DIR" -maxdepth 1 -name 'spp_*.dump' -mtime +"$BACKUP_LOCAL_KEEP_DAYS" -print -delete |
    sed 's/^/    removed local /' | tee -a "$LOG_FILE"

finish 0 ok "$OBJECT ($SIZE bytes, $tables tables)$extra in $(( $(date +%s) - start ))s"
