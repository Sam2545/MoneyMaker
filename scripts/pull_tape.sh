#!/bin/bash
# Moves the server's finished resting-order tape files to this machine, freeing the server's
# disk. A file is finished once its date (name-YYYY-MM-DD.csv) is before today in UTC and it
# has not been written for 10 minutes. Each file is copied to DEST as .part, checked against
# the server's SHA-256, renamed, and only then deleted on the server; a mismatch stops the run
# and deletes nothing. Server-side work runs at the lowest CPU and disk priority, so it never
# competes with live trading. Safe to run as often as wanted (launchd runs it hourly).
# Usage: scripts/pull_tape.sh [ssh-target] [DEST]
set -euo pipefail

TARGET="${1:-${MONEYMAKER_TAPE_HOST:-ashburn}}"
DEST="${2:-${MONEYMAKER_TAPE_DIR:-$HOME/personal/MoneyMaker/data/tape}}"
SRC="${MONEYMAKER_TAPE_SRC:-/home/moneymaker/research/tape}"
LOW="nice -n 19 ionice -c3"

# Prints a timestamped progress message.
say() { printf '%s ==> %s\n' "$(date -u +%FT%TZ)" "$*"; }

# Prints an error and exits.
die() { printf '%s error: %s\n' "$(date -u +%FT%TZ)" "$*" >&2; exit 1; }

case "$TARGET" in -*) die "usage: $0 [ssh-target] [DEST]" ;; esac
mkdir -p "$DEST"

# One run at a time: a lock directory holding the running pid, taken over when that pid is gone.
LOCK="$DEST/.pull_tape.lock"
if ! mkdir "$LOCK" 2>/dev/null; then
    pid=$(cat "$LOCK/pid" 2>/dev/null || true)
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        say "another run (pid $pid) is still moving files; skipping"
        exit 0
    fi
    say "taking over a stale lock (pid ${pid:-unknown})"
fi
echo $$ > "$LOCK/pid"
trap 'rm -rf "$LOCK"' EXIT
today=$(date -u +%F)

files=$(ssh "$TARGET" "sudo find '$SRC' -maxdepth 1 -type f -mmin +10 -name '*-20[0-9][0-9]-[0-9][0-9]-[0-9][0-9].csv' -printf '%f\n'" |
        awk -v t="$today" '{ d = substr($0, length($0) - 13, 10); if (d < t) print }' | sort)
if [ -z "$files" ]; then
    say "no finished tape files on $TARGET"
else
    for f in $files; do
        case "$f" in */* | -*) die "unexpected file name: $f" ;; esac
        say "copying $f"
        rsync -a --partial --compress --compress-level=1 \
              --rsync-path="sudo $LOW rsync" "$TARGET:$SRC/$f" "$DEST/$f.part"
        remote=$(ssh "$TARGET" "sudo $LOW sha256sum '$SRC/$f'" | cut -d' ' -f1)
        here=$(shasum -a 256 "$DEST/$f.part" | cut -d' ' -f1)
        [ -n "$remote" ] && [ "$remote" = "$here" ] || die "$f: checksum mismatch (server $remote, here $here); nothing deleted"
        mv "$DEST/$f.part" "$DEST/$f"
        ssh "$TARGET" "sudo rm -- '$SRC/$f'"
        say "moved $f ($(du -h "$DEST/$f" | cut -f1))"
    done
fi
say "server disk: $(ssh "$TARGET" "df -h / | tail -1" | awk '{print $5 " used, " $4 " free"}')"
