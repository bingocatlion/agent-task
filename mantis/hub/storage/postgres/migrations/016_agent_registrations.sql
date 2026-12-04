CREATE TABLE mantis.agent_enrollments (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  code_hash TEXT NOT NULL CHECK (length(code_hash) = 64),
  scope TEXT NOT NULL CHECK (scope IN ('read','write','admin')),
  approval_required BOOLEAN NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  used_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id,code_hash),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.agent_registrations (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  registration_id TEXT NOT NULL,
  name TEXT NOT NULL,
  scope TEXT NOT NULL CHECK (scope IN ('read','write','admin')),
  proof_hash TEXT NOT NULL CHECK (length(proof_hash) = 64),
  state TEXT NOT NULL CHECK (state IN ('pending','approved','rejected','expired','claimed')),
  created_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > created_at),
  updated_at TIMESTAMPTZ NOT NULL CHECK (updated_at >= created_at),
  PRIMARY KEY (tenant_id,registration_id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE INDEX registrations_project_created ON mantis.agent_registrations
  (tenant_id,project_id,(state<>'pending'),created_at DESC,registration_id);
CREATE INDEX registrations_expiring ON mantis.agent_registrations
  (tenant_id,expires_at,registration_id) INCLUDE (project_id)
  WHERE state IN ('pending','approved');
