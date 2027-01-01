#!/bin/bash
set -euo pipefail
umask 077
source_dir=$(cd -- "$(dirname -- "$0")" && pwd -P)
output=$1
mkdir -p "$output"
owner="mantis-scylla-io-shape-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"
image='scylladb/scylla:2025.1.17@sha256:2d7aedec565b377035a0f254968c2020064cc6bde4cac59afe1c819dc7995682'
container=''
cleanup() {
    status=$?
    cleanup_ok=true
    if [[ -n "$container" ]]; then
        if [[ $(docker inspect --format '{{ index .Config.Labels "mantis.io.shape" }}' "$container") == "$owner" ]]; then
            docker rm -f -v "$container" >/dev/null || cleanup_ok=false
            if docker inspect "$container" >/dev/null 2>&1; then cleanup_ok=false; fi
        else
            cleanup_ok=false
        fi
    fi
    jq -n --arg scope scylla_linux_one_member_metric_shape --arg image "$image" --argjson fixture_exit "$status" \
       --argjson cleanup_ok "$cleanup_ok" '{scope:$scope,image:$image,fixture_exit:$fixture_exit,cleanup_verified:$cleanup_ok,formal_release_evidence:false}' > "$output/status.json"
    [[ $cleanup_ok == true ]] || exit 1
}
trap cleanup EXIT
docker pull --platform linux/amd64 "$image"
container=$(docker run -d --platform linux/amd64 --name "$owner" --label "mantis.io.shape=$owner" \
    -p 127.0.0.1::9180 "$image" --smp 1 --memory 1024M --overprovisioned 1 --developer-mode 1)
port=$(docker port "$container" 9180/tcp | cut -d: -f2)
curl --silent --show-error --fail --retry 30 --retry-connrefused --retry-delay 2 \
    --max-time 5 "http://127.0.0.1:$port/metrics" -o /dev/null
for ((attempt=1; attempt<=20; attempt++)); do
    if docker exec "$container" cqlsh --connect-timeout 4 --request-timeout 5 \
        -e 'SELECT release_version FROM system.local;' >/dev/null 2>&1; then break; fi
    if ((attempt == 20)); then printf '%s\n' 'Owned ScyllaDB CQL endpoint did not become ready.' >&2; exit 1; fi
    sleep 3
done
node "$source_dir/capture.mjs" "$port" "$output/before.json"
docker exec -i "$container" cqlsh --connect-timeout 15 --request-timeout 30 > /dev/null <<'CQL'
CREATE KEYSPACE IF NOT EXISTS metric_shape WITH replication = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE IF NOT EXISTS metric_shape.writes (id int PRIMARY KEY, note text);
INSERT INTO metric_shape.writes (id, note) VALUES (1, 'diagnostic fixture');
INSERT INTO metric_shape.writes (id, note) VALUES (2, 'diagnostic fixture');
SELECT note FROM metric_shape.writes WHERE id = 1;
CQL
docker exec "$container" nodetool flush metric_shape writes >/dev/null
node "$source_dir/capture.mjs" "$port" "$output/after.json"
python3 -B - "$source_dir" "$output" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

source, output = map(Path, sys.argv[1:])
sys.path.insert(0, str(source))
from scylla_io_queue import summarize_io_queue

before = json.loads((output / 'before.json').read_text())
after = json.loads((output / 'after.json').read_text())
window = summarize_io_queue(before['projection'], after['projection'])
counts = {name: sum(row['status'] == 'observed' for row in values['series'])
          for name, values in window['counters'].items()}
positive_writes = sum(row['delta'] > 0 for row in window['counters']['dispatched_write_operations']['series']
                      if row['status'] == 'observed')
report = {'scope': 'scylla_linux_one_member_real_metric_shape', 'formal_release_evidence': False,
          'real_members': 1, 'controller_sha256': hashlib.sha256((source / 'controller/execution-capacity.mjs').read_bytes()).hexdigest(),
          'observed_series_by_counter': counts, 'positive_write_series': positive_writes,
          'public_label_names': sorted(set(before['public_label_names']) | set(after['public_label_names'])),
          'omitted_label_count': [before['omitted_label_count'], after['omitted_label_count']],
          'excluded_rows': [window['before'].get('excluded_rows'), window['after'].get('excluded_rows')]}
(output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n')
print(json.dumps(report))
if not all(counts.values()) or not positive_writes:
    sys.exit('The live metric scrape lacks an expected usable counter family or positive write delta')
PY
