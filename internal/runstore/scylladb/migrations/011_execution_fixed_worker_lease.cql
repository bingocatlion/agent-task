ALTER TABLE @keyspace@.mantis_execution_run_commands ADD worker_takeover_id uuid;
ALTER TABLE @keyspace@.mantis_execution_run_commands ADD worker_surrender_id uuid;
ALTER TABLE @keyspace@.mantis_execution_run_commands ADD native_script blob;
