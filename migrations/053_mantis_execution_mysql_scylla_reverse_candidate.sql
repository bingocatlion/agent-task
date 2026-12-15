-- SPDX-License-Identifier: GPL-3.0-only
-- Optional isolated ScyllaDB reverse candidate release. Run through the
-- dedicated offline candidate installer, never the general MySQL upgrade.
CREATE TABLE IF NOT EXISTS execution_scylladb_reverse_schema (
  version INT UNSIGNED PRIMARY KEY,
  release_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  applied_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_scylladb_reverse_migration_batches (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_scylladb_reverse_native_rows (
  `position` INT UNSIGNED PRIMARY KEY,
  payload LONGBLOB NOT NULL
) ENGINE=InnoDB;
ALTER TABLE users MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE projects MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE project_members MODIFY created_at DATETIME(6) NULL;
ALTER TABLE issues MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE tasks MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE workflows MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE generic_templates MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE definition_revisions MODIFY created_at DATETIME(6) NULL;
ALTER TABLE runs MODIFY queue_entered_at DATETIME(6) NULL, MODIFY lease_until DATETIME(6) NULL,
  MODIFY workspace_edit_until DATETIME(6) NULL, MODIFY workspace_cleaned_at DATETIME(6) NULL,
  MODIFY workspace_cleanup_not_before DATETIME(6) NULL,
  MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE run_dispatch_keys MODIFY created_at DATETIME(6) NOT NULL;
ALTER TABLE run_nodes MODIFY node_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE run_events MODIFY event_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL,
  MODIFY node_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL, MODIFY ts DATETIME(6) NULL;
ALTER TABLE run_artifacts MODIFY id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  MODIFY node_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL,
  MODIFY blob_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL, MODIFY created_at DATETIME(6) NULL;
ALTER TABLE run_artifact_blobs MODIFY id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
ALTER TABLE run_artifact_blob_chunks MODIFY blob_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL;
