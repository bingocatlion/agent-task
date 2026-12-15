-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE issue_dispatch_attempts (
  task_id VARCHAR(64) NOT NULL,
  generation BIGINT NOT NULL,
  issue_id VARCHAR(64) NOT NULL,
  issue_sequence BIGINT NOT NULL,
  project_id VARCHAR(64) NOT NULL,
  workflow_id VARCHAR(64) NOT NULL,
  state VARCHAR(16) NOT NULL,
  run_id VARCHAR(64) NOT NULL,
  actor_id BIGINT NOT NULL,
  reason TEXT NOT NULL,
  finished_at VARCHAR(40) NOT NULL,
  reservation JSON NOT NULL,
  PRIMARY KEY (task_id, generation),
  INDEX idx_issue_dispatch_attempts_issue_sequence (issue_id, issue_sequence)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
