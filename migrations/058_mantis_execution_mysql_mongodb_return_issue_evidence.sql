-- SPDX-License-Identifier: GPL-3.0-only
-- Optional release for an isolated MongoDB return candidate.
CREATE TABLE IF NOT EXISTS execution_mongodb_reverse_migration_batches (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_mongodb_return_issue_schema (
  version INT UNSIGNED PRIMARY KEY,
  release_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  applied_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_mongodb_return_issue_evidence (
  kind VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  record_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  payload LONGBLOB NOT NULL,
  PRIMARY KEY (kind, record_id)
) ENGINE=InnoDB;
ALTER TABLE tasks MODIFY id VARCHAR(75) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE issue_dispatch_attempts MODIFY task_id VARCHAR(75) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
