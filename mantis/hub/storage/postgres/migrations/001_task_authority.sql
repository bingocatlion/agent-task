CREATE TABLE mantis.tenants (
  id TEXT PRIMARY KEY,
  authorization_version BIGINT NOT NULL DEFAULT 1 CHECK (authorization_version > 0)
);

CREATE TABLE mantis.projects (
  tenant_id TEXT NOT NULL REFERENCES mantis.tenants(id),
  id TEXT NOT NULL,
  deps_unblock_on TEXT NOT NULL CHECK (deps_unblock_on IN ('review','done')),
  event_cursor BIGINT NOT NULL DEFAULT 0 CHECK (event_cursor >= 0),
  dependency_version BIGINT NOT NULL DEFAULT 1 CHECK (dependency_version > 0),
  PRIMARY KEY (tenant_id,id)
);

CREATE TABLE mantis.agents (
  tenant_id TEXT NOT NULL REFERENCES mantis.tenants(id),
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  disabled_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id,id)
);

CREATE TABLE mantis.agent_tokens (
  tenant_id TEXT NOT NULL,
  token_id TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  token_hash TEXT NOT NULL UNIQUE,
  generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
  expires_at TIMESTAMPTZ NOT NULL,
  revoked_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id,token_id),
  FOREIGN KEY (tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.project_grants (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  scope TEXT NOT NULL CHECK (scope IN ('read','write','admin')),
  reviewer BOOLEAN NOT NULL DEFAULT false,
  version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
  PRIMARY KEY (tenant_id,project_id,agent_id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
  FOREIGN KEY (tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.tasks (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  spec_key TEXT NOT NULL,
  title TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  source TEXT NOT NULL CHECK (source IN ('openspec','manual')),
  position BIGINT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,
  human_only BOOLEAN NOT NULL DEFAULT false,
  status TEXT NOT NULL CHECK (status IN ('todo','doing','review','done','blocked')),
  version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
  attempt BIGINT NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  lease_generation BIGINT NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
  holder_id TEXT,
  claim_digest TEXT,
  lease_until TIMESTAMPTZ,
  submitted_by TEXT,
  PRIMARY KEY (tenant_id,project_id,id),
  UNIQUE (tenant_id,project_id,change_key,spec_key),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
  FOREIGN KEY (tenant_id,holder_id) REFERENCES mantis.agents(tenant_id,id),
  FOREIGN KEY (tenant_id,submitted_by) REFERENCES mantis.agents(tenant_id,id),
  CHECK ((status='doing' AND holder_id IS NOT NULL AND claim_digest IS NOT NULL AND lease_until IS NOT NULL)
      OR (status<>'doing' AND holder_id IS NULL AND claim_digest IS NULL AND lease_until IS NULL))
);

CREATE TABLE mantis.task_dependencies (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  prerequisite_id TEXT NOT NULL,
  enabled BOOLEAN NOT NULL DEFAULT true,
  PRIMARY KEY (tenant_id,project_id,task_id,prerequisite_id),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
  FOREIGN KEY (tenant_id,project_id,prerequisite_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
  CHECK (task_id<>prerequisite_id)
);

CREATE TABLE mantis.command_receipts (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  principal_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  credential_fingerprint TEXT NOT NULL DEFAULT '',
  body BYTEA NOT NULL,
  PRIMARY KEY (tenant_id,project_id,principal_id,kind,request_id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.project_events (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  cursor BIGINT NOT NULL CHECK (cursor > 0),
  task_id TEXT,
  actor TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,project_id,cursor),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);
