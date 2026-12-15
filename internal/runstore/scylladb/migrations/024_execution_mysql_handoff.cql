CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_handoff (
    scope text PRIMARY KEY,
    receipt blob
) WITH comment = 'mantis-execution:mysql-handoff:v24';
