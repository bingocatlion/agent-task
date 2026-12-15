CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_mysql_runtime_cutover (
    scope text PRIMARY KEY,
    receipt blob
) WITH default_time_to_live = 0 AND comment = 'mantis-execution:mysql-runtime-cutover:v29';
