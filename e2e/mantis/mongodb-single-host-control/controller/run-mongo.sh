#!/bin/bash
set -euo pipefail
umask 077
root=/fixture
cd "$root"
/usr/bin/bwrap --unshare-user --ro-bind /usr /usr --ro-bind /lib /lib --ro-bind /lib64 /lib64 --proc /proc --dev /dev /usr/bin/true
./mongo-exec.sh project-snapshot migrate -db-action=init > schema.json 2> log/schema.log
./mongo-exec.sh project-snapshot api -role=api -addr=127.0.0.1:39961 -workspaces="$root/work" > log/api.log 2>&1 &
api=$!
./mongo-exec.sh project-snapshot worker -role=worker -worker-concurrency=24 -workspaces="$root/work" > log/worker.log 2>&1 &
worker=$!
runner=
cleanup() {
    if [[ -n $runner ]]; then kill -TERM "$runner" 2>/dev/null || true; wait "$runner" || true; fi
    if [[ -s $root/current-writer ]]; then
        read -r pid start variant label < "$root/current-writer"
        if [[ $(readlink -f "/proc/$pid/exe" 2>/dev/null || :) == "$root/$variant/bin/agentflow" ]] \
           && [[ $(awk '{print $22}' "/proc/$pid/stat" 2>/dev/null || :) == "$start" ]]; then
            kill -TERM "$pid" 2>/dev/null || true
        fi
    fi
    kill -TERM "$api" "$worker" 2>/dev/null || true
    wait "$api" "$worker" || true
}
trap cleanup EXIT
trap 'exit 143' TERM INT
./switch-writer.sh "$MANTIS_RF3_REPLICA" fixture-ready A
bash "$root/start-runner.sh" "$root" > log/runner.log 2>&1 &
runner=$!
for attempt in $(seq 1 90); do
    if [[ -s fixture/fixture.json && -s fixture/runner.json ]]; then break; fi
    kill -0 "$runner"
    sleep 2
done
[[ -s fixture/fixture.json && -s fixture/runner.json ]]
printf 'native_runner_fixture_ready=1\n'
python3 "$root/benchmark-abba.py" "$MANTIS_RF3_REPLICA" "$root" "$root/switch-writer.sh" "$root/abba" &
benchmark=$!
status=0
wait "$benchmark" || status=$?
printf '%s\n' "$status" > "$root/comparison-process-exit"
[[ -s $root/abba/terminal.json ]]
jq -e '.comparison_complete and .measured_original_runs_settled==400 and .warmup_original_runs_settled==24 and .same_runner_state_last_checked' "$root/abba/terminal.json" >/dev/null
kill -TERM "$runner"
wait "$runner"
runner=
jq -e '.credentialRevoked and .runnerExit=="exited (0)"' "$root/fixture/cleanup.json" >/dev/null
