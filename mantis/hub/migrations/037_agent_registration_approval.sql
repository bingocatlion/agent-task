ALTER TABLE enrollments ADD COLUMN approval_required INTEGER NOT NULL DEFAULT 0
  CHECK (approval_required IN (0,1));

CREATE TABLE agent_registrations (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  name TEXT NOT NULL,
  scope TEXT NOT NULL CHECK (scope IN ('read','write','admin')),
  proof_hash TEXT NOT NULL CHECK (length(proof_hash) = 64),
  state TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','expired','claimed')),
  created INTEGER NOT NULL,
  expires INTEGER NOT NULL CHECK (expires > created),
  updated INTEGER NOT NULL CHECK (updated >= created)
);

CREATE INDEX registrations_project_created ON agent_registrations(project, created DESC, id);
CREATE INDEX registrations_expiring ON agent_registrations(expires, id)
  WHERE state IN ('pending','approved');
