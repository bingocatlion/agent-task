CREATE TABLE auto_dispatch_policies (
  project TEXT PRIMARY KEY REFERENCES projects(id),
  binding_id TEXT NOT NULL REFERENCES dispatch_bindings(id),
  binding_version INTEGER NOT NULL,
  agent_id TEXT NOT NULL REFERENCES agents(id),
  enabled INTEGER NOT NULL CHECK(enabled IN (0,1))
);

ALTER TABLE dispatches ADD COLUMN automatic INTEGER NOT NULL DEFAULT 0 CHECK(automatic IN (0,1));
CREATE UNIQUE INDEX dispatches_one_active_auto_per_project ON dispatches(project)
  WHERE automatic=1 AND (status IN ('submitting','unresolved','running') OR release_pending=1);
