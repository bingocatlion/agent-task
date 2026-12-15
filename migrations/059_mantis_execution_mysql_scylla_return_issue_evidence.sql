-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE IF NOT EXISTS execution_scylladb_return_issue_schema (
  version INT UNSIGNED PRIMARY KEY,
  filename VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  release_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  started_at DATETIME(6) NOT NULL,
  applied_at DATETIME(6) NULL
) ENGINE=InnoDB;
ALTER TABLE tasks MODIFY id VARCHAR(75) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE issue_dispatch_attempts MODIFY task_id VARCHAR(75) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE run_artifacts MODIFY run_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  DROP PRIMARY KEY, ADD PRIMARY KEY (run_id, id);
