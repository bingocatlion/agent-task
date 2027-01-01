#!/bin/bash
set -euo pipefail
umask 077
root=/fixture
[[ ${MANTIS_RF3_REPLICA:-} =~ ^mantis-rf3-[a-z0-9-]+$ ]]
[[ ! -e $root/fixture-owner ]]
printf '%s\n' "$MANTIS_RF3_REPLICA" > "$root/fixture-owner"
mkdir -m 700 "$root/log" "$root/work" "$root/config" "$root/scripts" "$root/node-v22.17.0-linux-x64"
mkdir -p "$root/scripts/e2e/mantis" "$root/node-v22.17.0-linux-x64/bin"
for file in benchmark-abba.py driver.py execution-capacity.mjs verify-all.mjs start-runner.sh scylla-exec.sh switch-writer.sh run-scylla.sh run-scylla-v43.py; do
    install -m 700 "/controller/$file" "$root/$file"
done
install -m 700 /controller/execution-scylladb-capacity-fixture.mjs "$root/scripts/e2e/mantis/"
install -m 400 /fixture-seeds/users.json "$root/credentials.json"
install -m 444 /fixture-seeds/ca.crt "$root/ca.crt"
ln -s /usr/local/bin/node "$root/node-v22.17.0-linux-x64/bin/node"
for variant in control project-snapshot; do
    if [[ $variant == control ]]; then archive=control; expected=$MANTIS_RF3_CONTROL_SHA; source=$MANTIS_RF3_CONTROL_COMMIT
    else archive=candidate; expected=$MANTIS_RF3_CANDIDATE_SHA; source=$MANTIS_RF3_CANDIDATE_COMMIT; fi
    [[ $expected =~ ^[a-f0-9]{64}$ && $source =~ ^[a-f0-9]{40}$ ]]
    printf '%s  %s\n' "$expected" "/release-archives/$archive.tar.zst" | sha256sum -c --status
    mkdir -p "$root/$variant/bin"
    zstd -dc "/release-archives/$archive.tar.zst" | tar --no-same-owner -xC "$root/$variant/bin" -f - \
      agentflow agentflow-runner agentflow.buildinfo agentflow-runner.buildinfo provenance.txt SHA256SUMS
    (
        cd "$root/$variant/bin"
        sha256sum -c --status SHA256SUMS
        grep -Fxq "source_commit=$source" provenance.txt
        printf 'arm=%s\n' "$variant"
        cat provenance.txt
        sha256sum agentflow agentflow-runner
        printf '%s  mantis-linux-amd64-capacity.tar.zst\n' "$expected"
    ) >> "$root/verified-builds.txt"
done
chown -R node:node "$root"
exec runuser -u node -- "$root/run-scylla.sh"
