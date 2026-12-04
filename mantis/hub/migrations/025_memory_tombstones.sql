CREATE TABLE memory_tombstones (
  project TEXT NOT NULL,
  task_id TEXT NOT NULL,
  scope TEXT NOT NULL,
  owner TEXT NOT NULL,
  key TEXT NOT NULL,
  through_version INTEGER NOT NULL CHECK (through_version > 0),
  deleted_by TEXT NOT NULL,
  deleted_at INTEGER NOT NULL,
  PRIMARY KEY (project, task_id, scope, owner, key),
  FOREIGN KEY (project, task_id, scope, owner, key, through_version)
    REFERENCES memories(project, task_id, scope, owner, key, version)
);
