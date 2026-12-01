-- SPDX-License-Identifier: GPL-3.0-only
-- Retain the dispatch key even after the finished run is deleted.
CREATE TABLE IF NOT EXISTS run_dispatch_keys (
  project_id   VARCHAR(64)  NOT NULL,
  dispatch_key VARCHAR(128) NOT NULL,
  fingerprint  VARCHAR(64)  NOT NULL,
  run_id       VARCHAR(64)  NOT NULL,
  created_at   DATETIME(3)  NOT NULL,
  PRIMARY KEY (project_id, dispatch_key),
  INDEX idx_run_dispatch_run (run_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
