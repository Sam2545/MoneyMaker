#!/bin/bash
# Takes a fresh snapshot on the host running the monitor, copies it here and verifies it.
# VPS:      scripts/pull_backup.sh ubuntu@<ip> [DEST]
# Mac mini: scripts/pull_backup.sh --mac you@mini.local [DEST]
set -euo pipefail

APP_USER="moneymaker"
REMOTE_REPO="/home/$APP_USER/MoneyMaker"
if [ "${1:-}" = "--mac" ]; then
    APP_USER=""
    REMOTE_REPO="${MONEYMAKER_REMOTE_REPO:-personal/MoneyMaker}"
    shift
fi
REMOTE_REPO="${MONEYMAKER_REMOTE_REPO:-$REMOTE_REPO}"
TARGET="${1:-}"
DEST="${2:-${MONEYMAKER_BACKUP_DIR:-data/backups}}"

usage() {
    cat >&2 <<EOF
usage: $0 [--mac] <ssh-target> [DEST]
  --mac       the monitor runs as the SSH user from ~/personal/MoneyMaker, as on the Mac mini
              (set MONEYMAKER_REMOTE_REPO to change the path, relative to the remote home)
  ssh-target  e.g. ubuntu@203.0.113.10 or you@mini.local
  DEST        local directory for the snapshot (default: $DEST)
Without --mac, runs as the moneymaker user via passwordless sudo, as on the VPS.
EOF
    exit 2
}

# Prints a progress message.
say() { printf '==> %s\n' "$*"; }

# Prints an error and exits.
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# Runs $* on the host from its repo, as the app user when one is set.
on_host() {
    if [ -n "$APP_USER" ]; then
        ssh "$TARGET" "sudo -u $APP_USER -H bash -lc 'cd $REMOTE_REPO && $*'"
    else
        ssh "$TARGET" "bash -lc 'cd $REMOTE_REPO && $*'"
    fi
}

# Streams the remote file $1, relative to the repo, to stdout.
remote_cat() {
    if [ -n "$APP_USER" ]; then
        ssh "$TARGET" "sudo -u $APP_USER cat '$REMOTE_REPO/$1'"
    else
        ssh "$TARGET" "cat '$REMOTE_REPO/$1'"
    fi
}

[ -n "$TARGET" ] || usage
case "$TARGET" in -*) usage ;; esac

say "snapshotting on $TARGET"
on_host "scripts/backup_db.sh" >&2

newest="$(on_host "ls -1t data/backups/matches-*.db.gz | head -n 1" | tr -d '\r')"
[ -n "$newest" ] || die "no snapshot found on $TARGET"
name="$(basename "$newest")"
install -d -m 700 "$DEST"

say "copying $name"
remote_cat "$newest" > "$DEST/.$name.part"
mv "$DEST/.$name.part" "$DEST/$name"
chmod 600 "$DEST/$name"

gzip -t -- "$DEST/$name" || die "$DEST/$name is not a valid gzip file"
if command -v sqlite3 >/dev/null 2>&1; then
    check="$(gunzip -c -- "$DEST/$name" > "$DEST/.verify.db" \
        && sqlite3 "$DEST/.verify.db" 'pragma integrity_check;' | head -n 1)"
    rm -f -- "$DEST/.verify.db"
    [ "$check" = "ok" ] || die "integrity check failed on the copy: $check"
    say "verified: integrity_check ok"
fi
say "wrote $DEST/$name ($(du -h "$DEST/$name" | cut -f1))"
