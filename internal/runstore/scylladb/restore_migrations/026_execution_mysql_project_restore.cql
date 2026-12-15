CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_project_restore (
    scope text PRIMARY KEY,
    receipt blob
) WITH comment = 'mantis-execution:mysql-project-restore:v26';
