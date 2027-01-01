"""Create and verify the roles of an isolated ScyllaDB capacity fixture."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

owner, *hosts = sys.argv[1:]
if not re.fullmatch(r"mantis-rf3-[0-9a-f]{8}-[0-9]+-scylla", owner) or len(set(hosts)) != 3:
    raise SystemExit("Invalid ScyllaDB fixture identity")

seeds = Path("/mantis-seeds")
users = json.loads((seeds / "users.json").read_text())
if not all(re.fullmatch(r"[a-zA-Z0-9_-]{32}", users.get(role, "")) for role in ("admin", "migration", "app")):
    raise SystemExit("Invalid fixture credential material")
keyspace = "mantis_test_execution_rf3"
dc = "mantis_dc"

def cql(host, user, password, statement):
    # Restrict credentials to this process's tmpfs and suppress client output.
    with tempfile.TemporaryDirectory(prefix="mantis-cql-", dir="/dev/shm") as directory:
        config = Path(directory) / "cqlshrc"
        config.write_text(f"[authentication]\nusername = {user}\npassword = {password}\n"
                          f"[ssl]\ncertfile = {seeds / 'ca.crt'}\nvalidate = true\n")
        run = subprocess.run(
            ["cqlsh", "--ssl", "--cqlshrc", str(config), "--no-color", "--connect-timeout", "4",
             "--request-timeout", "12", host, "9042"],
            input=statement, capture_output=True, text=True, timeout=45,
            env={**os.environ, "CQL_HISTORY": "/dev/null"},
        )
    failure = re.search(r"(?im)^(?:<stdin>:\d+:|connection error|invalidrequest|unauthorized|syntaxexception|authenticationfailed)",
                        run.stdout + "\n" + run.stderr)
    if run.returncode or failure:
        return None
    return [json.loads(line) for line in run.stdout.splitlines() if line.lstrip().startswith("{")]

placement = "SELECT JSON host_id, cluster_name, data_center, rack FROM system.local;\n"
first = cql(hosts[0], "cassandra", users["admin"], placement)
bootstrap_password = users["admin"] if first else "cassandra"
members = []
for i, host in enumerate(hosts, 1):
    topology = cql(host, "cassandra", bootstrap_password, placement)
    if not topology or len(topology) != 1:
        raise SystemExit(f"ScyllaDB TLS authentication or placement failed for member {i}")
    member, = topology
    if member["cluster_name"] != owner or member["data_center"] != dc or member["rack"] != f"rack-{i}":
        raise SystemExit(f"ScyllaDB member {i} is outside the owned RF3 fixture")
    members.append({"member_id": member["host_id"], "address": host, "rack": member["rack"]})
if len({member["member_id"] for member in members}) != 3:
    raise SystemExit("ScyllaDB host identities are not independent")

sql = f"""ALTER KEYSPACE system_auth WITH replication = {{'class':'NetworkTopologyStrategy','{dc}':3}};
CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = {{'class':'NetworkTopologyStrategy','{dc}':3}} AND durable_writes = true;
CREATE ROLE IF NOT EXISTS fixture_migrate WITH LOGIN = true AND SUPERUSER = true AND PASSWORD = '{users["migration"]}';
CREATE ROLE IF NOT EXISTS fixture_runtime WITH LOGIN = true AND SUPERUSER = false AND PASSWORD = '{users["app"]}';
GRANT SELECT ON KEYSPACE {keyspace} TO fixture_runtime;
GRANT MODIFY ON KEYSPACE {keyspace} TO fixture_runtime;
"""
if cql(hosts[0], "cassandra", bootstrap_password, sql) is None:
    raise SystemExit("ScyllaDB RF3 initialization failed")
metadata = f"SELECT JSON keyspace_name, replication, durable_writes FROM system_schema.keyspaces WHERE keyspace_name = '{keyspace}';\n"
snapshot = cql(hosts[0], "fixture_runtime", users["app"], metadata)
if not snapshot or len(snapshot) != 1:
    raise SystemExit("ScyllaDB runtime role could not read replication metadata")
replication, = snapshot
if not replication["durable_writes"] or replication["replication"].get(dc) != "3":
    raise SystemExit("ScyllaDB execution keyspace is outside RF3 durability requirements")
if bootstrap_password == "cassandra":
    sql = f"ALTER ROLE cassandra WITH PASSWORD = '{users['admin']}';\n"
    if cql(hosts[0], "cassandra", bootstrap_password, sql) is None:
        raise SystemExit("ScyllaDB bootstrap credential rotation failed")
if not cql(hosts[0], "cassandra", users["admin"], placement):
    raise SystemExit("Rotated ScyllaDB administrator is unavailable")
print(json.dumps({"owner": owner, "authenticated_tls": True, "members": members,
                  "keyspace": replication["keyspace_name"], "replication": replication["replication"],
                  "durable_writes": replication["durable_writes"]}))
