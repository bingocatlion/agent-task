#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root/mantis"

suite=${1:-all}
if [[ $# -gt 1 ]]; then
  suite=invalid
fi
case "$suite" in
  all|hub-[0-5]|packages) ;;
  *) printf 'Usage: %s [all|hub-0|hub-1|hub-2|hub-3|hub-4|hub-5|packages]\n' "$0" >&2; exit 2 ;;
esac

run_packages() {
  local discovered package
  local packages=()
  discovered=$(go list -race ./...) || return
  while IFS= read -r package; do
    if [[ "$package" != mantis.local/mantis/hub ]]; then
      packages+=("$package")
    fi
  done <<< "$discovered"
  test "${#packages[@]}" -gt 0 || return
  go test -race -count=1 -timeout=9m "${packages[@]}"
}

if [[ "$suite" == packages ]]; then
  run_packages
  exit
fi

discovered=$(go test -race -list '^(Test|Example|Fuzz)' ./hub)
run_hub_shard() {
  local pattern
  pattern=$(LC_ALL=C sort <<< "$discovered" | awk -v shard="$1" '
    /^(Test|Example|Fuzz)[[:alnum:]_]*$/ && nextTest++ % 6 == shard { print }
  ' | paste -sd '|' -) || return
  test -n "$pattern" || return
  go test -race -count=1 -timeout=9m -v -run "^($pattern)$" ./hub
}

if [[ "$suite" != all ]]; then
  run_hub_shard "${suite#hub-}"
  exit
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/mantis-hub-race.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
export GOMAXPROCS=${GOMAXPROCS:-2}

suites=(hub-0 hub-1 hub-2 hub-3 hub-4 hub-5 packages)
pids=()
printf 'Running six Hub race shards and the remaining packages. Logs: %s\n' "$work"
for shard in 0 1 2 3 4 5; do
  run_hub_shard "$shard" > "$work/hub-$shard.log" 2>&1 &
  pids+=("$!")
done
run_packages > "$work/packages.log" 2>&1 &
pids+=("$!")

status=0
for i in "${!suites[@]}"; do
  if ! wait "${pids[$i]}"; then
    status=1
  fi
  printf '\n--- %s ---\n' "${suites[$i]}"
  cat -- "$work/${suites[$i]}.log"
done
exit "$status"
