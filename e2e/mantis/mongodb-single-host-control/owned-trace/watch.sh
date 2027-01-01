# Sourced by the disposable hosted Linux MongoDB fixture.
trace_pid=
trace_profile_clean=false

trace_stage() {
    trace_directory="$work/runner-trace"
    # The host owns the directory; the root Mongo shell and unprivileged
    # runtime share only this directory within the private fixture work area.
    mkdir -m 733 "$trace_directory"
    trace_mount=(--mount "type=bind,src=$trace_directory,dst=/runner-trace")
    for file in profile-runner.js profile-filter-shape.cjs trace-core.cjs verify-profile-disabled.js; do
        install -m 644 "$root/owned-trace/$file" "$work/seeds/$file"
    done
}

trace_owned_member() {
    local container=$1 member=$2
    [[ $(docker inspect --format '{{.Name}} {{.State.Running}} {{index .Config.Labels "mantis.acceptance.owner"}}' "$container") == "/$owner-$member true $owner" ]]
}

trace_start() {
    local index
    for index in 0 1 2; do
        trace_owned_member "${containers[index]}" "mongo$((index + 1))" || return 1
    done
    local uri="mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=$owner&tls=true&serverSelectionTimeoutMS=2500"
    timeout -k 10s 29m docker exec "${containers[0]}" bash -c 'umask 022; exec "$@"' mongosh-launch \
        mongosh "$uri" --norc --quiet --tlsCAFile /run/mantis-tls/ca.crt --file /fixture-seeds/profile-runner.js \
        > "$work/trace.stdout" 2> "$work/trace.stderr" &
    trace_pid=$!
    for ((index=0; index<90; index++)); do
        if [[ -f $trace_directory/filter-preflight-ready ]]; then return 0; fi
        if [[ -f $trace_directory/failed ]] || ! kill -0 "$trace_pid" 2>/dev/null; then return 1; fi
        sleep 1
    done
    return 1
}

trace_partial_capacity() {
    local runtime=$1
    if docker cp "$runtime:/fixture/abba/terminal.json" "$work/partial-capacity.json" >/dev/null 2>&1; then
        jq -e '
            select(.formal_release_evidence == false and .diagnostic_profile == "mongodb_runner_contention")
            | {formal_release_evidence, diagnostic_profile, comparison_complete, same_runner_state_last_checked,
               last_phase, reason, measured_original_runs_settled, warmup_original_runs_settled,
               rounds_completed: (.rounds | length)}
        ' "$work/partial-capacity.json" > "$work/partial-capacity-verified.json" 2>/dev/null &&
            install -m 600 "$work/partial-capacity-verified.json" "$evidence/capacity-progress.json"
    fi
    if docker cp "$runtime:/fixture/fixture/cleanup.json" "$work/partial-cleanup.json" >/dev/null 2>&1; then
        jq -e 'select(.runnerExit == "exited (0)" and .credentialRevoked == true) | {runnerExit, credentialRevoked}' \
            "$work/partial-cleanup.json" > "$work/partial-cleanup-verified.json" 2>/dev/null &&
            install -m 600 "$work/partial-cleanup-verified.json" "$evidence/runner-cleanup.json"
    fi
    return 0
}

trace_finish() {
    if [[ ! -f $trace_directory/restored && ! -f $trace_directory/failed ]]; then
        touch "$trace_directory/cancel"
    fi
    local watcher_exit=0 armed=false restored=false preflight=false captured=false index
    wait "$trace_pid" || watcher_exit=$?
    trace_pid=
    [[ ! -f $trace_directory/armed ]] || armed=true
    [[ ! -f $trace_directory/profile-restored ]] || restored=true
    [[ ! -f $trace_directory/filter-preflight-ready ]] || preflight=true
    [[ ! -f $trace_directory/restored ]] || captured=true
    local states=()
    local uri='mongodb://127.0.0.1:27017/?directConnection=true&tls=true&serverSelectionTimeoutMS=2500'
    for index in 0 1 2; do
        if trace_owned_member "${containers[index]}" "mongo$((index + 1))" &&
            timeout 20s docker exec "${containers[index]}" mongosh "$uri" --norc --quiet \
                --tlsCAFile /run/mantis-tls/ca.crt --file /fixture-seeds/verify-profile-disabled.js >/dev/null 2>&1; then
            states+=(true)
        else
            states+=(false)
        fi
    done
    if [[ ${states[*]} == "true true true" ]]; then trace_profile_clean=true; fi
    jq -n --argjson exit "$watcher_exit" --argjson preflight "$preflight" --argjson armed "$armed" \
        --argjson restored "$restored" --argjson captured "$captured" \
        --argjson mongo1 "${states[0]}" --argjson mongo2 "${states[1]}" --argjson mongo3 "${states[2]}" '
        {formal_release_evidence:false, watcher_exit:$exit, filter_preflight_passed:$preflight, profile_armed:$armed,
         original_profile_settings_restored:$restored, trace_collected:$captured,
         profile_disabled_with_no_filter:{mongo1:$mongo1,mongo2:$mongo2,mongo3:$mongo3}}
    ' > "$evidence/profiler-cleanup.json"
    if [[ -s $trace_directory/failure-stage.json ]]; then
        jq -e '
            select(.scope == "owned_runner_trace_failure" and .formal_release_evidence == false)
            | select(.stage as $stage | ["before_profile_preflight","profile_preflight_install",
                "profile_preflight_verify","profile_preflight_restore","waiting_for_round","waiting_to_arm",
                "install_profile","verify_profile","before_anchor","profiling_window","restore_profile",
                "collect_trace"] | index($stage))
            | {scope,formal_release_evidence,stage}
                + (if .reason == "missing_writer_profiling_coverage"
                   then {reason} else {} end)
        ' "$trace_directory/failure-stage.json" > "$work/sanitized-trace-failure.json" 2>/dev/null &&
            install -m 600 "$work/sanitized-trace-failure.json" "$evidence/trace-failure.json"
    fi
    if [[ $watcher_exit != 0 || $captured != true || $restored != true || $trace_profile_clean != true ]]; then return 1; fi
    jq -e -f "$root/owned-trace/sanitize-trace.jq" "$trace_directory/runner-contention.json" \
        > "$work/sanitized-trace.json" 2>/dev/null &&
        install -m 600 "$work/sanitized-trace.json" "$evidence/runner-contention.json"
}
