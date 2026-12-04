#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

directory=$(cd "$(dirname "$0")" && pwd)
compose=(docker compose -f "$directory/compose.yml" --profile election)
uri='mongodb://localhost:27117,localhost:27118,localhost:27119/?replicaSet=mantis-election&serverSelectionTimeoutMS=2000'

# Query only the dedicated election fixture in its container namespace.
shell() {
  "${compose[@]}" exec -T election mongosh --norc --quiet "$uri" --eval "$1"
}

primary_query='const h = db.hello(); if (!h.isWritablePrimary || h.setName !== "mantis-election") quit(1); print(h.primary);'
previous=$(shell "$primary_query")
if [[ ! "$previous" =~ ^localhost:2711[789]$ ]]; then
  printf 'Expected the primary of the isolated Mantis election fixture\n' >&2
  exit 1
fi

shell "const h = db.hello(); if (!h.isWritablePrimary || h.setName !== 'mantis-election' || h.primary !== '$previous') quit(1);
const result = rs.stepDown(30, 5); if (!result.ok) quit(1);" >/dev/null

deadline=$((SECONDS + 25))
while (( SECONDS < deadline )); do
  current=$(shell "$primary_query" 2>/dev/null) || current=''
  if [[ "$current" =~ ^localhost:2711[789]$ && "$current" != "$previous" ]]; then
    printf 'MongoDB fixture elected %s after stepping down %s\n' "$current" "$previous"
    exit 0
  fi
  sleep 1
done
printf 'MongoDB fixture did not replace its previous primary\n' >&2
exit 1
