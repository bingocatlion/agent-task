CREATE TABLE mantis.runner_bindings (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  id TEXT NOT NULL,
  base_url TEXT NOT NULL,
  platform_project TEXT NOT NULL,
  workflow_id TEXT NOT NULL,
  runner_id TEXT NOT NULL,
  enabled BOOLEAN NOT NULL,
  version BIGINT NOT NULL DEFAULT 1 CHECK(version>0),
  PRIMARY KEY (tenant_id,project_id,id),
  UNIQUE (tenant_id,project_id,base_url,platform_project,workflow_id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.runner_dispatches (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  request_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  attempt BIGINT NOT NULL CHECK(attempt>0),
  lease_generation BIGINT NOT NULL CHECK(lease_generation>0),
  agent_id TEXT NOT NULL,
  credential_digest TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  dispatch_key TEXT NOT NULL UNIQUE,
  target JSONB NOT NULL,
  execution_input TEXT NOT NULL,
  input_digest TEXT NOT NULL,
  run_id TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'submitting' CHECK(status IN ('submitting','unresolved','running','succeeded','failed','cancelled')),
  release_pending BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (tenant_id,project_id,request_id),
  UNIQUE (tenant_id,project_id,task_id,attempt),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
  FOREIGN KEY (tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.runner_dispatch_outbox (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  request_id TEXT NOT NULL,
  platform_url TEXT NOT NULL,
  claim_id TEXT,
  claim_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
  PRIMARY KEY (tenant_id,project_id,request_id),
  FOREIGN KEY (tenant_id,project_id,request_id) REFERENCES mantis.runner_dispatches(tenant_id,project_id,request_id)
);

CREATE INDEX runner_dispatch_due ON mantis.runner_dispatch_outbox(tenant_id,platform_url,claim_until,project_id,request_id);
