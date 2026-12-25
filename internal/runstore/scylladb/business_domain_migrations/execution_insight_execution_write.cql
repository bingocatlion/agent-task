ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD intake_expires_ms bigint;
ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD execution_received_ms bigint;
ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD execution_user_id bigint;
