-- Execution release history. MySQL commits DDL independently of its ledger.
CREATE TABLE IF NOT EXISTS mantis_execution_schema_history (
  version INT UNSIGNED NOT NULL,
  filename VARCHAR(255) NOT NULL,
  sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  batch_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  state ENUM('running', 'applied', 'failed', 'interrupted') NOT NULL,
  started_at VARCHAR(35) NOT NULL,
  applied_at VARCHAR(35) NOT NULL DEFAULT '',
  failure VARCHAR(128) NOT NULL DEFAULT '',
  PRIMARY KEY (version, batch_id)
) ENGINE=InnoDB;
