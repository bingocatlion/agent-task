#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-only
set -euo pipefail

: "${MANTIS_CAPACITY_REPORT:?Set MANTIS_CAPACITY_REPORT to a new report path}"
[[ ! -e "$MANTIS_CAPACITY_REPORT" && ! -L "$MANTIS_CAPACITY_REPORT" ]]
[[ $(uname -s) == Linux ]] || { printf 'Docker bridge capacity requires a Linux host\n' >&2; exit 2; }
if [[ -n "${MANTIS_CAPACITY_SSH_PEER:-}" ]]; then
  printf 'Docker and SSH peer modes cannot be combined\n' >&2
  exit 2
fi

here=$(cd "$(dirname "$0")" && pwd)
network=$(docker network create --internal --label mantis.fixture=postgres-capacity "mantis-pg-capacity-$(openssl rand -hex 8)")
container=
tls_dir=
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
  docker network rm "$network" >/dev/null
  if [[ -n "$tls_dir" ]]; then rm -r -- "$tls_dir"; fi
}
trap cleanup EXIT
container=$(docker run --detach --pull=never --network "$network" --label mantis.fixture=postgres-capacity node:22-bookworm-slim sleep infinity)
gateway=$(docker network inspect "$network" | jq -er '.[0].IPAM.Config[] | .Gateway | select(test("^[0-9.]+$"))')
address=$(docker inspect "$container" | jq -er '.[0].NetworkSettings.Networks[] | .IPAddress | select(test("^[0-9.]+$"))')
tls_dir=$(mktemp -d /tmp/mantis-pg-capacity-tls.XXXXXX)
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=Mantis capacity peer' \
  -addext "subjectAltName=IP:$address" -keyout "$tls_dir/hub.key" -out "$tls_dir/hub.crt" \
  >"$tls_dir/openssl.log" 2>&1
spki=$(openssl x509 -in "$tls_dir/hub.crt" -pubkey -noout | openssl pkey -pubin -outform DER |
  openssl dgst -sha256 -binary | openssl base64 -A)
MANTIS_CAPACITY_DOCKER_TLS_DIR="$tls_dir" NODE_EXTRA_CA_CERTS="$tls_dir/hub.crt" MANTIS_CAPACITY_TLS_SPKI="$spki" \
  MANTIS_CAPACITY_DOCKER_PEER="$container" MANTIS_CAPACITY_POSTGRES_BIND="$gateway" \
  MANTIS_CAPACITY_POSTGRES_PEER_IP="$address" bash "$here/postgres-schema.sh"
