ALTER TABLE mantis.runner_dispatches
  ADD COLUMN automatic BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN auto_policy_version BIGINT NOT NULL DEFAULT 0,
  ADD CONSTRAINT runner_dispatch_auto_authority CHECK (
    (automatic AND auto_policy_version > 0) OR (NOT automatic AND auto_policy_version = 0)
  );

CREATE UNIQUE INDEX runner_one_active_automatic ON mantis.runner_dispatches(tenant_id,project_id)
  WHERE automatic AND (status IN ('submitting','unresolved','running') OR release_pending);

CREATE TABLE mantis.runner_auto_policies (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  binding_id TEXT NOT NULL,
  binding_version BIGINT NOT NULL CHECK (binding_version > 0),
  agent_id TEXT NOT NULL,
  enabled BOOLEAN NOT NULL,
  version BIGINT NOT NULL CHECK (version > 0),
  PRIMARY KEY (tenant_id,project_id),
  FOREIGN KEY (tenant_id,project_id,binding_id) REFERENCES mantis.runner_bindings(tenant_id,project_id,id),
  FOREIGN KEY (tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id)
);
