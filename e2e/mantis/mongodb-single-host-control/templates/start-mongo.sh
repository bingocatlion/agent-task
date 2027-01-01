#!/bin/bash
set -euo pipefail
umask 077
case "$1" in mongo1|mongo2|mongo3) node=$1;; *) exit 2;; esac
install -d -m 700 -o mongodb -g mongodb /run/mantis-tls
install -m 400 -o mongodb -g mongodb /fixture-seeds/replica.key /run/mantis-tls/replica.key
install -m 400 -o mongodb -g mongodb "/fixture-seeds/$node.pem" /run/mantis-tls/member.pem
install -m 444 /fixture-seeds/ca.crt /run/mantis-tls/ca.crt
chown -R mongodb:mongodb /data/db
exec gosu mongodb mongod --bind_ip_all --port 27017 --dbpath /data/db --replSet "$MANTIS_RF3_REPLICA" \
    --auth --keyFile /run/mantis-tls/replica.key --tlsMode requireTLS \
    --tlsCertificateKeyFile /run/mantis-tls/member.pem --tlsCAFile /run/mantis-tls/ca.crt \
    --tlsAllowConnectionsWithoutCertificates --wiredTigerCacheSizeGB 1
