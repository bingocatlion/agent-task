#!/bin/bash
set -euo pipefail
umask 077
root=/fixture
job=$1 label=$2 arm=$3
[[ $job == "$MANTIS_RF3_REPLICA" && $(cat "$root/fixture-owner") == "$job" && $label =~ ^[a-z][a-z0-9-]{0,19}$ ]]
case "$arm" in A) variant=control;; B) variant=project-snapshot;; *) exit 2;; esac
exec 8>"$root/writer-switch.lock"
flock -n 8
if [[ -s $root/current-writer ]]; then
    read -r old_pid old_start old_variant old_label < "$root/current-writer"
    [[ $old_pid =~ ^[1-9][0-9]*$ && $old_start =~ ^[0-9]+$ && ( $old_variant == control || $old_variant == project-snapshot ) ]]
    [[ $old_label != "$label" ]] || { echo 'Writer label already has a recorded attempt.' >&2; exit 4; }
    [[ $(readlink -f "/proc/$old_pid/exe") == "$root/$old_variant/bin/agentflow" && $(awk '{print $22}' "/proc/$old_pid/stat") == "$old_start" ]]
    kill -TERM "$old_pid"
    for attempt in $(seq 1 40); do
        if ! ss -H -lnt 'sport = :39962' | grep -q .; then break; fi
        sleep 1
    done
fi
if ss -H -lnt 'sport = :39962' | grep -q .; then echo 'Writer port is still occupied.' >&2; exit 5; fi
(cd "$root/$variant/bin" && sha256sum -c --status SHA256SUMS)
nohup "$root/scylla-exec.sh" "$variant" api -role=api -addr=127.0.0.1:39962 -workspaces="$root/work" \
    8>&- </dev/null >"$root/log/writer-$label.log" 2>&1 &
pid=$!
for attempt in $(seq 1 60); do
    if [[ $(readlink -f "/proc/$pid/exe") == "$root/$variant/bin/agentflow" ]] \
       && [[ $(curl -s --noproxy '*' --max-time 2 -o /dev/null -w '%{http_code}' http://127.0.0.1:39962/api/health || :) == 200 ]]; then
        start=$(awk '{print $22}' "/proc/$pid/stat")
        printf '%s %s %s %s\n' "$pid" "$start" "$variant" "$label" > "$root/current-writer"
        printf 'writer_label=%s variant=%s process_id=%s start_ticks=%s\n' "$label" "$variant" "$pid" "$start"
        exit 0
    fi
    kill -0 "$pid" 2>/dev/null || { echo 'Writer died during startup.' >&2; exit 6; }
    sleep 1
done
kill -TERM "$pid" 2>/dev/null || true
exit 7
