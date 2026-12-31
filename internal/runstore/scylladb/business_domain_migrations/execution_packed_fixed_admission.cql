ALTER TABLE @keyspace@.mantis_execution_fixed_admission ADD ticket_version bigint;
ALTER TABLE @keyspace@.mantis_execution_fixed_admission ADD current_ticket blob;
ALTER TABLE @keyspace@.mantis_execution_fixed_admission ADD page_first_seq bigint;
