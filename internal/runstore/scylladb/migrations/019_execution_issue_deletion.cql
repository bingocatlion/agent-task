ALTER TABLE @keyspace@.mantis_execution_issues ADD deletion_state text;
ALTER TABLE @keyspace@.mantis_execution_run_commands ADD issue_deletion_id uuid;
