#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail
export LC_ALL=C

inventory() {
  docker ps -aq --no-trunc
  docker network ls -q --no-trunc
  (compgen -G '/tmp/mantis-pg-schema.*' || true)
  (compgen -G '/tmp/mantis-scylla-atomicity.*' || true)
  (compgen -G "${TMPDIR:-/tmp}/mantis-mongodb-tls-*" || true)
}

case "$1" in
  before)
    mkdir -m 700 "$RELAY_EVIDENCE"
    commit=$(git rev-parse HEAD)
    test "$commit" = "$GITHUB_SHA"
    printf 'commit=%s\nrun_id=%s\n' "$commit" "$GITHUB_RUN_ID" > "$RELAY_EVIDENCE/provenance.txt"
    go version >> "$RELAY_EVIDENCE/provenance.txt"
    inventory | sort > "$RELAY_EVIDENCE/fixtures-before.txt"
    sysctl -n kernel.apparmor_restrict_unprivileged_userns > "$RELAY_EVIDENCE/userns-before.txt"
    ;;
  after)
    inventory | sort > "$RELAY_EVIDENCE/fixtures-after.txt"
    userns=$(<"$RELAY_EVIDENCE/userns-before.txt")
    if [[ "$(sysctl -n kernel.apparmor_restrict_unprivileged_userns)" != "$userns" ]]; then
      sudo sysctl -w "kernel.apparmor_restrict_unprivileged_userns=$userns"
    fi
    sysctl -n kernel.apparmor_restrict_unprivileged_userns > "$RELAY_EVIDENCE/userns-after.txt"
    cmp "$RELAY_EVIDENCE/userns-before.txt" "$RELAY_EVIDENCE/userns-after.txt"
    cmp "$RELAY_EVIDENCE/fixtures-before.txt" "$RELAY_EVIDENCE/fixtures-after.txt"
    ;;
  *) exit 2 ;;
esac
