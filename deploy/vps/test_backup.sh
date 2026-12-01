#!/usr/bin/env bash
# Test of deploy/vps/backup.sh with stub pg_dump, pg_restore, rclone, age and
# curl. Nothing here touches a database, R2 or the network.
#
#   deploy/vps/test_backup.sh            # from the repo root; CI runs it too
#
# The rclone stub keeps the "bucket" in a temp folder, so the test can look at
# what was uploaded.
set -uo pipefail
REPO="${1:-$(git rev-parse --show-toplevel)}"
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT
mkdir -p "$T/stubs" "$T/home" "$T/r2"
SCRIPT="$REPO/deploy/vps/backup.sh"

# ---- stubs
cat > "$T/stubs/pg_dump" <<'EOF'
#!/usr/bin/env bash
echo "pg_dump $*" >> "$T/calls"
[[ -f "$T/pg_dump_fail" ]] && { echo "connection refused" >&2; exit 1; }
out=""; prev=""
for a in "$@"; do [[ "$prev" == -f ]] && out="$a"; prev="$a"; done
[[ "$out" == /dev/null ]] && exit 0
printf 'PGDMP fake dump\n' > "$out"
EOF
cat > "$T/stubs/pg_restore" <<'EOF'
#!/usr/bin/env bash
f="${*: -1}"
grep -q PGDMP "$f" || { echo "not a dump" >&2; exit 1; }
echo "1; 0 0 SCHEMA - public spp"
[[ -f "$T/no_tables" ]] && exit 0
echo "2; 0 0 TABLE DATA public mw_updates spp"
echo "3; 0 0 TABLE DATA public lmp spp"
EOF
cat > "$T/stubs/age" <<'EOF'
#!/usr/bin/env bash
out=""; prev=""
for a in "$@"; do [[ "$prev" == -o ]] && out="$a"; prev="$a"; done
in="${*: -1}"
if [[ -z "$out" ]]; then printf 'AGE '; cat; exit 0; fi
{ printf 'AGE '; cat "$in"; } > "$out"
EOF
cat > "$T/stubs/rclone" <<'EOF'
#!/usr/bin/env bash
echo "rclone $*" >> "$T/rclone.args"
env | grep '^RCLONE_CONFIG_SPPR2' | sort > "$T/rclone.env"
path() { echo "$T/r2/${1#sppr2:}"; }
args=(); for a in "$@"; do [[ "$a" == --* ]] || args+=("$a"); done
# drop the values of --retries N / --low-level-retries N / --format s
clean=(); skip=0
for a in "$@"; do
  if [[ "$skip" == 1 ]]; then skip=0; continue; fi
  case "$a" in --retries|--low-level-retries|--format|--exclude) skip=1 ;; --*) ;; *) clean+=("$a") ;; esac
done
set -- "${clean[@]}"
case "$1" in
  copyto)
    [[ -f "$T/upload_fail" ]] && { echo "403 Forbidden" >&2; exit 1; }
    if [[ "$2" == sppr2:* ]]; then src="$(path "$2")"; else src="$2"; fi
    if [[ "$3" == sppr2:* ]]; then dst="$(path "$3")"; else dst="$3"; fi
    if [[ -f "$dst" ]] && ! cmp -s "$src" "$dst"; then echo "immutable: $3 exists" >&2; exit 1; fi
    mkdir -p "$(dirname "$dst")"; cp "$src" "$dst"
    [[ -f "$T/corrupt" && "$src" != *.sha256 ]] && printf 'x' >> "$dst"
    exit 0 ;;
  lsf) f="$(path "$2")"; [[ -f "$f" ]] && wc -c < "$f" | tr -d ' '; exit 0 ;;
  lsl) d="$(path "$2")"; [[ -d "$d" ]] && for f in "$d"*; do [[ "$f" == *.sha256 ]] || echo "  $(wc -c < "$f" | tr -d ' ') $(basename "$f")"; done; exit 0 ;;
esac
EOF
cat > "$T/stubs/curl" <<'EOF'
#!/usr/bin/env bash
echo "ARGS: $*" >> "$T/curl.args"
cat >> "$T/curl.stdin"
EOF
chmod +x "$T/stubs/"*

export T PATH="$T/stubs:$PATH" HOME="$T/home"
export SPP_BACKUP_STATE_DIR="$T/state" SPP_BACKUP_CONFIG="$T/backup.env"
export BACKUP_LOCAL_DIR="$T/backups"
cat > "$T/backup.env" <<'EOF'
# test settings
R2_ACCOUNT_ID=acct123
R2_ACCESS_KEY_ID="AKFAKE_KEY_ID"
R2_SECRET_ACCESS_KEY='FAKE_R2_SECRET_456'
R2_BUCKET=spp-backups
BACKUP_HEALTHCHECK_URL=https://hc.example/ping/FAKE_HC_UUID
EOF

PASS=0; FAIL=0
pass() { PASS=$((PASS+1)); echo "PASS  $1"; }
fail() { FAIL=$((FAIL+1)); echo "FAIL  $1"; }
expect() {   # name command... -> PASS when the command succeeds
    local name="$1"; shift
    if "$@"; then pass "$name"; else fail "$name"; fi
}
check() {   # name expected_rc pattern_in_last_history rc
    local last
    last="$(tail -n 1 "$T/state/history.tsv" 2>/dev/null)"
    if [[ "$4" == "$2" && "$last" == *"$3"* ]]; then pass "$1   [$last]"
    else fail "$1   rc=$4 (want $2) last=[$last] want *$3*"; fi
}
run() { : > "$T/calls"; : > "$T/curl.stdin"; bash "$SCRIPT" "$@" > "$T/out" 2>&1; echo $?; }
daily() { find "$T/r2/spp-backups/spp/daily" -type f -name "$1" 2>/dev/null | head -n 1; }
no_partial() { ! ls "$T/backups"/*.partial >/dev/null 2>&1; }
secrets_hidden() {
    ! grep -qE 'FAKE_R2_SECRET|AKFAKE|FAKE_HC_UUID' "$T/rclone.args" "$T/curl.args" "$T/out" "$T/state/backup.log"
}
pinged() { grep -q "ping/FAKE_HC_UUID$1\"" "$T/curl.stdin"; }

# ---- missing settings
mv "$T/backup.env" "$T/backup.env.off"
rc=$(run); expect "no settings -> rc 3 (rc=$rc)" test "$rc" = 3
expect "names the missing settings" grep -q "R2_BUCKET" "$T/out"
mv "$T/backup.env.off" "$T/backup.env"

# ---- normal backup
export BACKUP_WEEKLY_DAY=$(( $(date +%u) % 7 + 1 ))    # not today
rc=$(run); check "backup -> ok" 0 "ok" "$rc"
obj="$(daily 'spp_*.dump')"
expect "dump uploaded to spp/daily/" test -n "$obj"
expect ".sha256 uploaded and matches" bash -c "cd '$(dirname "$obj")' && \
    { command -v sha256sum >/dev/null && sha256sum -c '$(basename "$obj").sha256' || shasum -a 256 -c '$(basename "$obj").sha256'; } >/dev/null"
expect "local copy kept" bash -c "ls '$T/backups'/spp_*.dump >/dev/null"
expect "no weekly copy on another day" test ! -d "$T/r2/spp-backups/spp/weekly"
expect "health check pinged (success)" pinged ""
expect "keys go to rclone by env, endpoint from account id" \
    grep -q 'RCLONE_CONFIG_SPPR2_ENDPOINT=https://acct123.r2.cloudflarestorage.com' "$T/rclone.env"
expect "uploads are --immutable" grep -q -- '--immutable' "$T/rclone.args"
expect "secrets not in args or logs" secrets_hidden
expect "no .partial left" no_partial

# ---- weekly copy
BACKUP_WEEKLY_DAY="$(date +%u)"; export BACKUP_WEEKLY_DAY
rc=$(run); check "weekly day -> ok +weekly" 0 "+weekly" "$rc"
expect "weekly copy exists" bash -c "ls '$T/r2/spp-backups/spp/weekly'/spp_*.dump >/dev/null"
export BACKUP_WEEKLY_DAY=$(( $(date +%u) % 7 + 1 ))

# ---- failures
touch "$T/pg_dump_fail"
rc=$(run); check "pg_dump fails -> failed" 1 "pg_dump failed" "$rc"
expect "health check pinged /fail" pinged "/fail"
expect "no .partial left after pg_dump failure" no_partial
rm "$T/pg_dump_fail"

touch "$T/no_tables"
rc=$(run); check "dump without table data -> failed" 1 "no TABLE DATA" "$rc"
rm "$T/no_tables"

touch "$T/upload_fail"
rc=$(run); check "upload fails -> failed" 1 "upload to R2 failed" "$rc"
rm "$T/upload_fail"

touch "$T/corrupt"
rc=$(run); check "size differs in R2 -> failed" 1 "size in R2" "$rc"
rm "$T/corrupt"

# ---- encryption
export BACKUP_AGE_RECIPIENT=age1fakerecipient
rm -rf "$T/r2/spp-backups/spp/daily"
rc=$(run); check "encrypted backup -> ok" 0 ".dump.age" "$rc"
expect "uploaded file is the encrypted one" bash -c "grep -q '^AGE ' '$(daily 'spp_*.dump.age')'"
expect "no plaintext dump uploaded" test -z "$(daily 'spp_*.dump')"
expect "no .age file left locally" bash -c "! ls '$T/backups'/*.age >/dev/null 2>&1"
unset BACKUP_AGE_RECIPIENT

# ---- local retention
touch -t 202001010000 "$T/backups/spp_2020-01-01_024000.dump"
touch -t 202001010000 "$T/backups/keep_me.txt"
rc=$(run); check "backup with old local dump -> ok" 0 "ok" "$rc"
expect "old local dump removed" test ! -f "$T/backups/spp_2020-01-01_024000.dump"
expect "other files left alone" test -f "$T/backups/keep_me.txt"

# ---- --check and --list
rc=$(run --check); expect "--check passes (rc=$rc)" test "$rc" = 0
expect "--check wrote the probe to check/" test -f "$T/r2/spp-backups/spp/check/last-check.txt"
touch "$T/pg_dump_fail"
rc=$(run --check); expect "--check with database down -> rc 1 (rc=$rc)" test "$rc" = 1
rm "$T/pg_dump_fail"
rc=$(run --list); expect "--list shows daily backups (rc=$rc)" grep -q 'spp_.*\.dump' "$T/out"
name="daily/$(basename "$(daily 'spp_*.dump')")"
rc=$(run --fetch "$name"); expect "--fetch downloads and checks sha256 (rc=$rc)" test "$rc" = 0
expect "--fetch put the file in restore/" test -f "$T/backups/restore/$(basename "$name")"
printf 'tampered' >> "$T/r2/spp-backups/spp/$name"
rc=$(run --fetch "$name"); expect "--fetch with wrong sha256 -> rc 1 (rc=$rc)" test "$rc" = 1
rc=$(run --fetch '../../etc/passwd'); expect "--fetch rejects a bad name -> rc 3 (rc=$rc)" test "$rc" = 3

# ---- lock
if command -v flock >/dev/null; then
    exec 8>"$T/state/lock.flock"; flock -n 8
    rc=$(run); exec 8>&-
else
    mkdir "$T/state/lock"; rc=$(run); rmdir "$T/state/lock"
fi
expect "lock held -> rc 3 (rc=$rc)" test "$rc" = 3

echo; echo "PASS=$PASS FAIL=$FAIL"
[[ "$FAIL" == 0 ]]
