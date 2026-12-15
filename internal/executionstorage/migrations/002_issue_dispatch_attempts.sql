-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE issue_dispatch_attempts (
  task_id TEXT NOT NULL,
  generation INTEGER NOT NULL,
  issue_id TEXT NOT NULL,
  issue_sequence INTEGER NOT NULL,
  project_id TEXT NOT NULL,
  workflow_id TEXT NOT NULL,
  state TEXT NOT NULL,
  run_id TEXT NOT NULL,
  actor_id INTEGER NOT NULL,
  reason TEXT NOT NULL,
  finished_at TEXT NOT NULL,
  reservation JSON NOT NULL,
  PRIMARY KEY (task_id, generation)
);
CREATE INDEX idx_issue_dispatch_attempts_issue_sequence ON issue_dispatch_attempts (issue_id, issue_sequence);
