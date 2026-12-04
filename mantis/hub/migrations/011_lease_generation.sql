ALTER TABLE tasks ADD COLUMN lease_generation INTEGER NOT NULL DEFAULT 0 CHECK (lease_generation >= 0);
UPDATE tasks SET lease_generation=attempt WHERE attempt>0;

CREATE INDEX task_notes_progress ON task_notes(task_id,author,created) WHERE kind='progress';

CREATE TABLE task_lease_recoveries (
  task_id TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
  generation INTEGER NOT NULL CHECK (generation > 0),
  recovery_hash TEXT NOT NULL,
  expires INTEGER NOT NULL,
  consumed BOOLEAN NOT NULL DEFAULT FALSE CHECK (consumed IN (0,1))
);

CREATE TABLE task_release_receipts (
  project TEXT NOT NULL REFERENCES projects(id),
  actor TEXT NOT NULL,
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  response TEXT NOT NULL,
  PRIMARY KEY (project,actor,request_id)
);
