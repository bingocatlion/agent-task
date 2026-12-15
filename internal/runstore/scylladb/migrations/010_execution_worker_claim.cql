ALTER TABLE @keyspace@.mantis_execution_run_commands ADD worker_claim blob;
ALTER TABLE @keyspace@.mantis_execution_run_commands ADD worker_claim_until_ms bigint;
ALTER TABLE @keyspace@.mantis_execution_projects ADD worker_claim_guard blob;
ALTER TABLE @keyspace@.mantis_execution_runners ADD worker_claim_guard blob;
