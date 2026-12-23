ALTER TABLE @keyspace@.mantis_execution_accounts ADD insight_management_guard blob;
ALTER TABLE @keyspace@.mantis_execution_projects ADD insight_management_guard blob;
ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD management_state text;
