set -euo pipefail
umask 077
root=$1
ready=0
sleep 3
for attempt in 1 2 3; do
  if [[ $(curl --noproxy '*' -s --max-time 8 -o /dev/null -w '%{http_code}' http://127.0.0.1:39961/api/runs) == 401 &&
        $(curl --noproxy '*' -s --max-time 8 -o /dev/null -w '%{http_code}' http://127.0.0.1:39962/api/runs) == 401 ]]; then
    ready=1
    break
  fi
  sleep 120
done
[[ $ready == 1 ]]
probe=$(mktemp -d "$root/native-sandbox-check.XXXXXX")
trap 'rmdir -- "$probe"' EXIT
if ! timeout 2s bwrap --die-with-parent --new-session \
    --unshare-user --unshare-pid --unshare-ipc --unshare-uts \
    --ro-bind / / --tmpfs /tmp --bind "$probe" "$probe" --chdir "$probe" \
    --proc /proc --dev-bind /dev /dev -- /usr/bin/true \
    2>"$root/log/native-sandbox-check.log"; then
    echo 'Hosted Linux Runner bubblewrap preflight failed.' >&2
    exit 1
fi
rmdir -- "$probe"
trap - EXIT
echo 'Hosted Linux Runner bubblewrap preflight passed.'
# The fixture's source lives below scripts/e2e/mantis; its private state is a separate sibling.
cat > "$root/native-runner-entry" <<'WRAPPER'
#!/bin/sh
exec /fixture/project-snapshot/bin/agentflow-runner "$@" 2>/fixture/log/native-runner-child.log
WRAPPER
chmod 700 "$root/native-runner-entry"
exec "$root/node-v22.17.0-linux-x64/bin/node" "$root/scripts/e2e/mantis/execution-scylladb-capacity-fixture.mjs" \
  --api http://127.0.0.1:39961 --observer http://127.0.0.1:39962 \
  --runner "$root/native-runner-entry" --state-dir "$root/fixture" --profile scylladb-linux
