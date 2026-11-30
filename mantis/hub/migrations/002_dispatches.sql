CREATE TABLE dispatches (
  project TEXT NOT NULL REFERENCES projects(id),
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(id),
  attempt INTEGER NOT NULL,
  agent_id TEXT NOT NULL REFERENCES agents(id),
  status TEXT NOT NULL CHECK (status IN ('submitting','running','succeeded','failed','cancelled','unresolved')),
  run_id TEXT NOT NULL DEFAULT '',
  PRIMARY KEY(project, request_id),
  UNIQUE(task_id, attempt)
);
PRAGMA user_version=2;
