ALTER TABLE @keyspace@.mantis_execution_projects ADD business_domain_command blob;
ALTER TABLE @keyspace@.mantis_execution_business_domains ADD assignment_reservation blob;
CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_business_domain_history (
    project_id text,
    entry_kind int,
    entry_key text,
    payload blob,
    PRIMARY KEY (project_id, entry_kind, entry_key)
) WITH CLUSTERING ORDER BY (entry_kind ASC, entry_key DESC)
  AND comment = 'mantis-execution:business-domain-history:v1';
CREATE TABLE IF NOT EXISTS @keyspace@.mantis_execution_projects_by_business_domain (
    domain_id text,
    project_id text,
    PRIMARY KEY (domain_id, project_id)
) WITH comment = 'mantis-execution:projects-by-business-domain:v1';
