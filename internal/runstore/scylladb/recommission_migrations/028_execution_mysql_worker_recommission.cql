CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_worker_recommission (
    scope text PRIMARY KEY,
    receipt blob
) WITH comment = 'mantis-execution:mysql-worker-recommission:v28';
