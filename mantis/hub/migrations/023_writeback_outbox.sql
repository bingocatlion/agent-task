CREATE TABLE writeback_outbox (
  task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
  submission_revision INTEGER NOT NULL CHECK (submission_revision >= 0)
);

INSERT INTO writeback_outbox(task_id, submission_revision)
SELECT id, attempt FROM tasks WHERE status='done' AND source='openspec' AND spec_synced=0;
