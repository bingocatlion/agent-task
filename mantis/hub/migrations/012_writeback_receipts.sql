CREATE TABLE writeback_receipts (
  project TEXT NOT NULL REFERENCES projects(id),
  change_key TEXT NOT NULL,
  confirmation_id TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('confirmed','conflict')),
  fingerprint TEXT NOT NULL,
  file_sha256 TEXT NOT NULL,
  request_json TEXT NOT NULL,
  task_count INTEGER NOT NULL CHECK (task_count > 0),
  recorded INTEGER NOT NULL,
  PRIMARY KEY (project,change_key,confirmation_id)
);
