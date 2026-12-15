-- SPDX-License-Identifier: GPL-3.0-only
-- Optional isolated ScyllaDB Runner history schema. Install only after the
-- independently verified reverse candidate stage and before history writes.
CREATE TABLE IF NOT EXISTS execution_scylladb_runner_history_schema (
  version INT UNSIGNED PRIMARY KEY,
  release_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  stage_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  applied_at DATETIME(6) NOT NULL
) ENGINE=InnoDB;
ALTER TABLE runners MODIFY id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  MODIFY session_expires_at DATETIME(6) NULL, MODIFY last_seen_at DATETIME(6) NULL,
  MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE runner_tasks MODIFY id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  MODIFY runner_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL,
  MODIFY lease_owner VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL,
  MODIFY lease_until DATETIME(6) NULL, MODIFY created_at DATETIME(6) NULL, MODIFY updated_at DATETIME(6) NULL;
ALTER TABLE runner_task_events MODIFY task_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
  MODIFY type VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL,
  MODIFY data MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL, MODIFY ts DATETIME(6) NULL;
ALTER TABLE user_runner_prefs MODIFY default_runner_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL;
ALTER TABLE user_project_runner_prefs MODIFY default_runner_id VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL DEFAULT '';
ALTER TABLE runner_task_events ADD COLUMN ts_exact_utc VARCHAR(30) CHARACTER SET ascii COLLATE ascii_bin NULL;
