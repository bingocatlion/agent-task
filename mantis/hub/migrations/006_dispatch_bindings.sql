CREATE TABLE dispatch_bindings (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  base_url TEXT NOT NULL,
  platform_project TEXT NOT NULL,
  workflow_id TEXT NOT NULL,
  runner_id TEXT NOT NULL,
  enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
  version INTEGER NOT NULL CHECK (version > 0),
  UNIQUE(project, base_url, platform_project, workflow_id)
);

ALTER TABLE dispatches ADD COLUMN dispatch_key TEXT NOT NULL DEFAULT '';
ALTER TABLE dispatches ADD COLUMN target_snapshot TEXT NOT NULL DEFAULT '';
ALTER TABLE dispatches ADD COLUMN execution_input TEXT NOT NULL DEFAULT '';
ALTER TABLE dispatches ADD COLUMN input_digest TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX dispatches_key ON dispatches(dispatch_key) WHERE dispatch_key != '';
