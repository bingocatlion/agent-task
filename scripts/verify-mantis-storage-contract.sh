#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
shopt -s nullglob

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
source_sha="${MANTIS_EXPECTED_SOURCE_SHA:-}"
run_id="${MANTIS_EXPECTED_RUN_ID:-}"
if [[ -n "$source_sha$run_id" ]] && [[ ! "$source_sha" =~ ^[a-f0-9]{40}$ || ! "$run_id" =~ ^[1-9][0-9]*$ ]]; then
  printf 'Provide both the expected CI source SHA and run ID\n' >&2
  exit 2
fi

schema_target() {
  local directory="$1" extension="$2" file filename number version=0
  local files=("$directory"/[0-9][0-9][0-9]_*."$extension")
  for file in "${files[@]}"; do
    filename="${file##*/}"
    number="${filename%%_*}"
    version=$((version+1))
    if ((10#$number != version)); then
      printf 'Noncontiguous storage migration catalog: %s\n' "$directory" >&2
      return 1
    fi
  done
  if ((version == 0)); then
    printf 'Empty storage migration catalog: %s\n' "$directory" >&2
    return 1
  fi
  printf '%s\n' "$version"
}

verify_report() {
  local engine="$1" report="$2" topology version_pattern directory extension target
  directory="$repo_root/mantis/hub/storage/$engine/migrations"
  extension=sql
  case "$engine" in
    sqlite)
      topology=sqlite-two-process-one-host
      version_pattern='^3\.[0-9]+\.[0-9]+$'
      directory="$repo_root/mantis/hub/migrations"
      ;;
    postgres)
      topology=postgres-tls-two-process-one-host
      version_pattern='^16\.[0-9]+( \([^()\r\n]+\))?$'
      ;;
    mongodb)
      topology=mongodb-three-member-loopback-tls-after-loss
      version_pattern='^8\.0\.32$'
      extension=json
      ;;
    scylladb)
      topology=scylladb-single-node-two-process-one-host
      version_pattern='^2025\.1\.17(-[A-Za-z0-9.-]+)?$'
      extension=cql
      ;;
    *)
      printf 'Unknown storage backend: %s\n' "$engine" >&2
      return 2
      ;;
  esac

  if [[ ! -f "$report" || ! -s "$report" ]]; then
    printf 'Missing storage contract report for %s: %s\n' "$engine" "$report" >&2
    return 1
  fi
  target="$(schema_target "$directory" "$extension")" || return 1

  if ! jq -es --arg engine "$engine" --arg topology "$topology" --arg version "$version_pattern" \
    --argjson target "$target" --arg source_sha "$source_sha" --arg run_id "$run_id" '
    length == 1 and (.[0] |
      (.schema == 1) and (.storage.engine == $engine) and (.topology == $topology) and
      (.fixture | type == "string" and test("^[a-f0-9]{12}$")) and
      (.storage.engine_version | type == "string" and test($version)) and
      (.storage.schema_version == $target and .storage.target_version == $target) and
      ($source_sha == "" or (.ci.source_sha == $source_sha and .ci.run_id == $run_id)) and
      (.binary_sha256 | type == "string" and test("^[a-f0-9]{64}$")) and
      (.cases | type == "array") and
      (.passed == 7 and .passed == (.cases | length)) and (.failed == 0 and .skipped == 0) and
      all(.cases[]; .status == "passed") and
      (([.cases[].name] | sort) == ([
        "same-task contention and lease-generation fencing",
        "authoritative dependency and stable queue order",
        "commit survives response disconnect, stable key rejects different input",
        "read-only and cross-project authorization",
        "versioned document receipt survives peers and fences stale leases",
        "memory receipt recovers the original version and respects deletion",
        "project-scoped cursor and rejected mutations publish no partial effects"
      ] | sort)))
  ' "$report" > /dev/null; then
    printf 'Invalid storage contract report for %s: %s\n' "$engine" "$report" >&2
    return 1
  fi

  jq -r '"\(.storage.engine) \(.storage.engine_version) | \(.topology) | schema \(.storage.schema_version) | \(.passed) passed, \(.failed) failed, \(.skipped) skipped"' "$report"
}

case "$#" in
  1)
    for engine in sqlite postgres mongodb scylladb; do
      artifact="mantis-$engine-storage-contract"
      verify_report "$engine" "$1/$artifact/$artifact.json"
    done
    ;;
  2)
    verify_report "$1" "$2"
    ;;
  *)
    printf 'Usage: %s REPORT_DIRECTORY | ENGINE REPORT_FILE\n' "$0" >&2
    exit 2
    ;;
esac
