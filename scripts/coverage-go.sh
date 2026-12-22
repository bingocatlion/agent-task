#!/usr/bin/env bash
# Go statement coverage with agentflow/cmd/ and agentflow/deploy/ excluded.
#
#   scripts/coverage-go.sh [--min PCT] [--profile FILE]... [--out FILE] [--file-report FILE] [-p N] [--timeout D] [--coverpkg PATTERN]
#
# Without --profile it runs `go test ./... -coverprofile` first, instrumenting
# every internal package in every test binary (-coverpkg), so a statement run by
# any package's tests counts. --coverpkg '' measures each package by its own
# tests only. The per-package table and the total are computed from the merged
# profile; a block covered by any test binary counts as covered once.
# Repeat --profile to combine isolated test runs with the same instrumentation.
# --file-report writes the merged per-file statement counts as TSV, including when
# the measured coverage is below the threshold.
# CI passes scripts/coverage-go.min with --min and the core, browser, and
# fixture-enabled storage profiles; this script does not read the threshold itself.
set -euo pipefail

min=""
profiles=()
out="${COVERAGE_OUT:-coverage/go.out}"
file_report=""
par="${GO_TEST_P:-4}"
timeout="${GO_TEST_TIMEOUT:-4m}"
coverpkg="${GO_COVERPKG-agentflow/internal/...}"
while [ $# -gt 0 ]; do
  case "$1" in
    --min) min="$2"; shift 2 ;;
    --profile) profiles+=("$2"); shift 2 ;;
    --out) out="$2"; shift 2 ;;
    --file-report)
      if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        echo '--file-report requires an output path' >&2
        exit 2
      fi
      file_report="$2"; shift 2 ;;
    -p) par="$2"; shift 2 ;;
    --timeout) timeout="$2"; shift 2 ;;
    --coverpkg) coverpkg="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

root="$(cd "$(dirname "$0")/.." && pwd)"

run_tests=0
if [ "${#profiles[@]}" -eq 0 ]; then
  run_tests=1
  cd "$root"
  mkdir -p "$(dirname "$out")"
  profiles=("$out")
fi

absolute_entry() {
  local parent
  parent="$(cd -P -- "$(dirname -- "$1")" && pwd)" || return
  printf '%s/%s\n' "${parent%/}" "$(basename -- "$1")"
}

matches_report() {
  local entry
  [ -n "$file_report" ] || return 1
  [ "$file_report" -ef "$1" ] || {
    entry="$(absolute_entry "$1" 2>/dev/null)" && [ "$file_report" = "$entry" ]
  }
}

check_report_inputs() {
  local profile
  for profile in "${profiles[@]}"; do
    if matches_report "$profile"; then
      echo "file report aliases a coverage profile: $profile" >&2
      exit 2
    fi
  done
}

if [ -n "$file_report" ]; then
  if [[ "$file_report" == */ || -d "$file_report" ]]; then
    echo "file report requires a file path: $file_report" >&2
    exit 2
  fi
  mkdir -p -- "$(dirname -- "$file_report")"
  file_report="$(absolute_entry "$file_report")"
  check_report_inputs
fi

if [ "$run_tests" -eq 1 ]; then
  args=(-p="$par" -count=1 -timeout="$timeout" -covermode=set -coverprofile="$out")
  [ -z "$coverpkg" ] || args+=(-coverpkg="$coverpkg")
  status=0
  go test "${args[@]}" ./... || status=$?
  if [ "$status" -ne 0 ]; then
    echo "go test failed (exit $status)" >&2
    exit "$status"
  fi
  check_report_inputs
fi

for profile in "${profiles[@]}"; do
  test -s "$profile" || { echo "empty coverage profile: $profile" >&2; exit 1; }
  IFS= read -r mode < "$profile"
  [[ "$mode" == 'mode: set' ]] || { echo "expected set mode in coverage profile: $profile" >&2; exit 1; }
  if ! grep -qv '^mode:' "$profile"; then
    echo "coverage profile has no blocks: $profile" >&2
    exit 1
  fi
done

filtered="${profiles[0]%.out}.filtered.out"
while :; do
  collides=0
  for profile in "${profiles[@]}"; do
    if [ "$filtered" = "$profile" ] || [ "$filtered" -ef "$profile" ]; then
      collides=1
      break
    fi
  done
  if [ "$collides" -eq 0 ] && ! matches_report "$filtered"; then
    break
  fi
  filtered="${filtered%.out}.filtered.out"
done

tmp_filtered="$(mktemp "${filtered}.XXXXXX")"
temporary_files=("$tmp_filtered")
tmp_rows=""
tmp_report=""
trap 'rm -f -- "${temporary_files[@]}"' EXIT
{
  echo "mode: set"
  for profile in "${profiles[@]}"; do
    grep -v '^mode:' "$profile" | grep -Ev '^agentflow/(cmd|deploy)/' || true
  done
} >"$tmp_filtered"
mv -f "$tmp_filtered" "$filtered"

if [ -n "$file_report" ]; then
  report_dir="$(dirname -- "$file_report")"
  tmp_rows="$(mktemp "$report_dir/.go-coverage-rows.XXXXXX")"
  temporary_files+=("$tmp_rows")
  tmp_report="$(mktemp "$report_dir/.go-coverage-report.XXXXXX")"
  temporary_files+=("$tmp_report")
fi

# Use a separate status for the threshold so only a complete report is published.
status=0
COVERAGE_FILE_REPORT_ROWS="$tmp_rows" awk -v min="$min" '
  BEGIN { report = ENVIRON["COVERAGE_FILE_REPORT_ROWS"] }
  NR == 1 { next }
  {
    split($1, loc, ":")
    file = loc[1]
    key = $1
    if (key in stmts && stmts[key] != $2) {
      printf "coverage profiles disagree on the statement count for %s\n", key > "/dev/stderr"
      invalid = 1
      exit 2
    }
    stmts[key] = $2
    if ($3 > 0) hit[key] = 1
    if (report != "") fileOf[key] = file
    n = split(file, parts, "/")
    pkg = parts[1]
    for (i = 2; i < n; i++) pkg = pkg "/" parts[i]
    pkgOf[key] = pkg
  }
  END {
    if (invalid) exit 2
    for (k in stmts) {
      p = pkgOf[k]
      total[p] += stmts[k]
      all += stmts[k]
      if (k in hit) { cov[p] += stmts[k]; allCov += stmts[k] }
      if (report != "") {
        f = fileOf[k]
        fileTotal[f] += stmts[k]
        if (k in hit) fileCovered[f] += stmts[k]
      }
    }
    m = 0
    for (p in total) names[++m] = p
    for (i = 1; i <= m; i++) for (j = i + 1; j <= m; j++) if (names[j] < names[i]) { t = names[i]; names[i] = names[j]; names[j] = t }
    printf "%-44s %8s %8s %8s %7s\n", "package", "stmts", "covered", "missed", "cover"
    for (i = 1; i <= m; i++) {
      p = names[i]
      printf "%-44s %8d %8d %8d %6.1f%%\n", p, total[p], cov[p], total[p] - cov[p], 100 * cov[p] / total[p]
    }
    pct = all ? 100 * allCov / all : 0
    printf "%-44s %8d %8d %8d %6.4f%%\n", "total", all, allCov, all - allCov, pct
    if (report != "") {
      for (f in fileTotal) {
        printf "%s\t%d\t%d\t%d\n", f, fileTotal[f], fileCovered[f], fileTotal[f] - fileCovered[f] > report
        reportWritten = 1
      }
      if (reportWritten && close(report) != 0) exit 2
    }
    if (min != "" && pct + 1e-9 < min + 0) {
      printf "FAIL: Go coverage %.4f%% (%d/%d statements) is below the %s%% threshold\n", pct, allCov, all, min > "/dev/stderr"
      exit 3
    }
    if (min != "") printf "OK: Go coverage %.4f%% >= %s%%\n", pct, min
  }
' "$filtered" || status=$?

if [ -n "$file_report" ] && { [ "$status" -eq 0 ] || [ "$status" -eq 3 ]; }; then
  {
    printf 'file\ttotal\tcovered\tmissed\n'
    LC_ALL=C sort "$tmp_rows"
  } > "$tmp_report"
  check_report_inputs
  mv -f -- "$tmp_report" "$file_report"
fi
if [ "$status" -eq 3 ]; then
  exit 1
fi
exit "$status"
