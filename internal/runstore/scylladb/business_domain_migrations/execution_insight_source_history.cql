ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD history_count bigint;
ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD history_complete boolean;
ALTER TABLE @keyspace@.mantis_execution_insight_sources ADD history_sequence bigint;
