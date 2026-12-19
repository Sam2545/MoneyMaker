#!/bin/bash
# Manages the MoneyMaker LaunchAgents: the monitor, a nightly database snapshot, a
# once-a-minute heartbeat check, a 5-minute copy to the online database (a no-op until
# SUPABASE_DB_URL is set) and an hourly order-latency probe, the only job allowed to place
# real orders: 10 resting $0.01 buys per venue, each cancelled, and an 8am daily summary
# pushed to the phone.
# Commands: install, uninstall, status, render DIR.
# The AI discovery pipeline (moneymaker match) is not scheduled; run it manually.
# `research <command>` manages only the research box's nightly job (docs/RESEARCH.md), which
# pulls the server's data and never trades, and leaves every other agent alone.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PREFIX="com.moneymaker"
JOBS=(monitor backup healthcheck sync latency daily)
AGENTS="$HOME/Library/LaunchAgents"
DOMAIN="gui/$(id -u)"
MATCH="btc|bitcoin|eth|sol|xrp"
BACKUP_HOUR=3
BACKUP_MINUTE=17
DAILY_HOUR=8
RESEARCH_HOUR=7
MODE=trading

# Prints $1 with XML special characters escaped.
xml_escape() {
    printf '%s' "$1" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'
}

# Prints a <string> element per argument, XML-escaped.
strings() {
    local arg
    for arg in "$@"; do
        printf '        <string>%s</string>\n' "$(xml_escape "$arg")"
    done
}

# Prints the ProgramArguments array and schedule keys of job $1.
job_keys() {
    case "$1" in
        monitor)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/run_job.sh" monitor --scope crypto --match "$MATCH")
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>30</integer>
    <key>ExitTimeOut</key>
    <integer>30</integer>
EOF
            ;;
        backup)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/backup_db.sh" --db "$REPO/data/matches.db" \
    --dest "$REPO/data/backups")
    </array>
    <key>StartCalendarInterval</key>
    <dict>
        <key>Hour</key>
        <integer>${BACKUP_HOUR}</integer>
        <key>Minute</key>
        <integer>${BACKUP_MINUTE}</integer>
    </dict>
EOF
            ;;
        healthcheck)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/healthcheck.sh" --quiet)
    </array>
    <key>StartInterval</key>
    <integer>60</integer>
EOF
            ;;
        sync)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/run_job.sh" sync)
    </array>
    <key>StartInterval</key>
    <integer>300</integer>
EOF
            ;;
        latency)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/run_job.sh" latency-probe --orders 10)
    </array>
    <key>StartInterval</key>
    <integer>3600</integer>
EOF
            ;;
        daily)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/run_job.sh" daily-report --send)
    </array>
    <key>StartCalendarInterval</key>
    <dict>
        <key>Hour</key>
        <integer>${DAILY_HOUR}</integer>
        <key>Minute</key>
        <integer>0</integer>
    </dict>
EOF
            ;;
        research)
            cat <<EOF
    <key>ProgramArguments</key>
    <array>
$(strings /bin/bash "$REPO/scripts/run_job.sh" research-nightly)
    </array>
    <key>StartCalendarInterval</key>
    <dict>
        <key>Hour</key>
        <integer>${RESEARCH_HOUR}</integer>
        <key>Minute</key>
        <integer>0</integer>
    </dict>
EOF
            ;;
        *) echo "unknown job $1" >&2; exit 2 ;;
    esac
}

# Prints extra environment entries for job $1. Only the latency probe may place orders.
job_env() {
    if [ "$1" = latency ]; then
        printf '        <key>LIVE_TRADING</key>\n        <string>true</string>\n'
    fi
}

# Prints the LaunchAgent plist of job $1.
render_plist() {
    local job="$1" repo log
    repo="$(xml_escape "$REPO")"
    log="$repo/data/logs/launchd-$job.log"
    cat <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>${PREFIX}.${job}</string>
$(job_keys "$job")
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
$(job_env "$job")
    </dict>
    <key>WorkingDirectory</key>
    <string>${repo}</string>
    <key>ProcessType</key>
    <string>Standard</string>
    <key>Umask</key>
    <integer>63</integer>
    <key>StandardOutPath</key>
    <string>${log}</string>
    <key>StandardErrorPath</key>
    <string>${log}</string>
</dict>
</plist>
EOF
}

# Writes and lints every job's plist in DIR, printing each path.
render() {
    local dir="$1" job path
    mkdir -p "$dir"
    for job in "${JOBS[@]}"; do
        path="$dir/$PREFIX.$job.plist"
        render_plist "$job" > "$path"
        plutil -lint "$path" >/dev/null
        echo "$path"
    done
}

# Stops agent $1 and waits until launchd has removed it. bootout returns while the job is
# still exiting (the monitor may take up to its 30 s ExitTimeOut), and a bootstrap in that
# window fails with "Input/output error".
stop_agent() {
    local label="$1" i
    launchctl bootout "$DOMAIN/$label" 2>/dev/null || true
    for ((i = 0; i < 45; i++)); do
        launchctl print "$DOMAIN/$label" >/dev/null 2>&1 || return 0
        sleep 1
    done
    echo "$label did not stop within 45 s" >&2
    return 1
}

# Writes every plist to ~/Library/LaunchAgents and (re)starts each agent.
install() {
    local job path
    mkdir -p "$REPO/data/logs"
    chmod 700 "$REPO/data"
    chmod +x "$REPO"/scripts/{run_job,backup_db,healthcheck}.sh
    while IFS= read -r path; do
        job="$(basename "$path" .plist)"
        stop_agent "$job"
        launchctl bootstrap "$DOMAIN" "$path"
        echo "installed and started $job"
    done < <(render "$AGENTS")
}

# Stops and removes every agent, leaving the repo and data in place.
uninstall() {
    local job
    for job in "${JOBS[@]}"; do
        stop_agent "$PREFIX.$job"
        rm -f "$AGENTS/$PREFIX.$job.plist"
        echo "uninstalled $PREFIX.$job"
    done
}

# Shows each agent's state, the heartbeat check and the newest snapshots.
status() {
    local job
    for job in "${JOBS[@]}"; do
        echo "--- $PREFIX.$job"
        launchctl print "$DOMAIN/$PREFIX.$job" 2>/dev/null \
            | grep -E '^[[:space:]]*(state|pid|last exit code|runs) =' \
            || echo "not loaded"
    done
    if [ "$MODE" = research ]; then
        echo "--- last research log lines"
        tail -n 5 "$(ls -t "$REPO"/data/logs/research-nightly-*.log 2>/dev/null | head -n 1)" \
            2>/dev/null || echo "no runs yet"
        return
    fi
    echo "--- heartbeat"
    "$REPO/scripts/healthcheck.sh" || true
    echo "--- snapshots"
    ls -lh "$REPO/data/backups" 2>/dev/null | tail -n 5 || echo "none yet"
}

if [ "${1:-}" = research ]; then
    MODE=research
    JOBS=(research)
    shift
fi

case "${1:-}" in
    install) install ;;
    uninstall) uninstall ;;
    status) status ;;
    render)
        [ $# -ge 2 ] || { echo "usage: $0 render DIR" >&2; exit 2; }
        render "$2"
        ;;
    *)
        echo "usage: $0 [research] {install|uninstall|status|render DIR}" >&2
        exit 2
        ;;
esac
