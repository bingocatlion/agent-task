-- SPDX-License-Identifier: GPL-3.0-only
-- Offline return candidate only. Runtime admission remains closed.
CREATE TABLE execution_scylladb_family_return_rows (
  slot TINYINT NOT NULL PRIMARY KEY CHECK (slot IN (1, 2)),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE execution_scylladb_family_return_lineage (
  child_run_id VARCHAR(191) NOT NULL PRIMARY KEY,
  root_run_id VARCHAR(191) NOT NULL,
  parent_run_id VARCHAR(191) NOT NULL,
  node_id VARCHAR(191) NOT NULL,
  project_id VARCHAR(191) NOT NULL,
  workflow_id VARCHAR(191) NOT NULL,
  attempt BIGINT NOT NULL,
  operation_id VARCHAR(36) NOT NULL,
  workflow_generation BIGINT NOT NULL,
  workflow_fingerprint VARCHAR(64) NOT NULL,
  sealed BOOLEAN NOT NULL,
  current_attachment BOOLEAN NOT NULL,
  UNIQUE KEY exact_parent_attempt (parent_run_id, node_id, attempt),
  KEY family_root (root_run_id, child_run_id)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
