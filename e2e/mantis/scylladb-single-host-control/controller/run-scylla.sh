#!/bin/bash
set -euo pipefail
umask 077
/usr/bin/bwrap --unshare-user --ro-bind /usr /usr --ro-bind /lib /lib --ro-bind /lib64 /lib64 --proc /proc --dev /dev /usr/bin/true
cd /fixture
/usr/local/bin/node --input-type=module -e '
  import {collectScyllaCoordinatorMetrics} from "./execution-capacity.mjs";
  const members = await collectScyllaCoordinatorMetrics();
  if (members?.length !== 3) throw new Error("Private ScyllaDB metrics preflight failed");
  console.log("private_scylla_metrics_members=3");
'
exec python3 -B /fixture/run-scylla-v43.py "$MANTIS_RF3_REPLICA"
