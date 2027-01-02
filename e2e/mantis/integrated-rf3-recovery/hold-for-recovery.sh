#!/usr/bin/env bash
set -euo pipefail
umask 077
cd /fixture
if [[ ${1-} == supervise-writer ]]; then
    bash ./switch-writer.sh "$MANTIS_RF3_REPLICA" recovery B &
else
    bash ./switch-writer.sh "$MANTIS_RF3_REPLICA" recovery B
    printf '%s\n' "$MANTIS_RF3_REPLICA" > recovery.ready
fi
for attempt in $(seq 1 12); do
    if [[ -s recovery.complete ]]; then
        test "$(cat recovery.complete)" = "$MANTIS_RF3_REPLICA"
        exit 0
    fi
    sleep 120
done
echo 'Host recovery did not complete within the fixture lifetime.' >&2
exit 1
