CREATE TABLE mantis.repository_branch_inventories (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  version BIGINT NOT NULL CHECK (version > 0),
  default_branch TEXT NOT NULL,
  branches JSONB NOT NULL CHECK (jsonb_typeof(branches) = 'array'),
  observed_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,project_id,repository_id),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_bindings(tenant_id,project_id,id) ON DELETE CASCADE
);

CREATE TABLE mantis.repository_ref_policies (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  version BIGINT NOT NULL CHECK (version > 0),
  mode TEXT NOT NULL CHECK (mode IN ('project','restricted')),
  PRIMARY KEY (tenant_id,project_id,repository_id),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_bindings(tenant_id,project_id,id) ON DELETE CASCADE
);

CREATE TABLE mantis.repository_ref_grants (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  branch TEXT NOT NULL CHECK (branch <> ''),
  PRIMARY KEY (tenant_id,project_id,repository_id,agent_id,branch),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_ref_policies(tenant_id,project_id,repository_id) ON DELETE CASCADE,
  FOREIGN KEY (tenant_id,project_id,agent_id) REFERENCES mantis.project_grants(tenant_id,project_id,agent_id) ON DELETE CASCADE
);
