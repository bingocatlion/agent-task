-- SPDX-License-Identifier: GPL-3.0-only
-- Offline reconciliation only. Neither access leases nor workspace paths are imported.
CREATE TABLE IF NOT EXISTS execution_scylladb_checkpoint_schema (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_scylladb_checkpoint_history (
  run_id VARCHAR(64) NOT NULL,
  node_attempt BIGINT NOT NULL,
  project_id VARCHAR(191) NOT NULL,
  responsible_user_id BIGINT NOT NULL,
  runner_id VARCHAR(191) NOT NULL,
  runner_owner_id BIGINT NOT NULL,
  task_id VARCHAR(191) NOT NULL,
  runner_attempt BIGINT NOT NULL,
  task_version BIGINT NOT NULL,
  task_operation VARCHAR(36) NOT NULL,
  worker_generation BIGINT NOT NULL,
  workspace_identity VARCHAR(64) NOT NULL,
  checkpoint_id VARCHAR(36) NOT NULL,
  generation BIGINT NOT NULL,
  saved_ms BIGINT NOT NULL,
  decision_user_id BIGINT NOT NULL,
  decided_ms BIGINT NOT NULL,
  disposition VARCHAR(16) NOT NULL,
  archive_bytes BIGINT NOT NULL,
  archive_chunks BIGINT NOT NULL,
  sha256 VARCHAR(64) NOT NULL,
  PRIMARY KEY (run_id, node_attempt),
  UNIQUE KEY checkpoint_identity (checkpoint_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS execution_scylladb_checkpoint_chunks (
  checkpoint_id VARCHAR(36) NOT NULL,
  chunk_index BIGINT NOT NULL,
  bucket BIGINT NOT NULL,
  sha256 VARCHAR(64) NOT NULL,
  chunk_data MEDIUMBLOB NOT NULL,
  PRIMARY KEY (checkpoint_id, chunk_index)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE TABLE IF NOT EXISTS execution_scylladb_checkpoint_current (
  run_id VARCHAR(64) PRIMARY KEY,
  node_attempt BIGINT NOT NULL,
  checkpoint_id VARCHAR(36) NOT NULL,
  generation BIGINT NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
