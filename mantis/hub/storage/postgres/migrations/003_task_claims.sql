ALTER TABLE mantis.tasks
  ADD COLUMN labels TEXT[] NOT NULL DEFAULT '{}',
  ADD COLUMN preferred_agent_id TEXT,
  ADD COLUMN preferred_until TIMESTAMPTZ,
  ADD CONSTRAINT tasks_preferred_agent FOREIGN KEY (tenant_id,preferred_agent_id)
    REFERENCES mantis.agents(tenant_id,id),
  ADD CONSTRAINT tasks_preference_pair CHECK ((preferred_agent_id IS NULL) = (preferred_until IS NULL));

CREATE TABLE mantis.agent_presence (
  tenant_id TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  last_heartbeat_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,agent_id),
  FOREIGN KEY (tenant_id,agent_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.task_notes (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  event_cursor BIGINT NOT NULL,
  task_id TEXT NOT NULL,
  author TEXT NOT NULL,
  kind TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,project_id,event_cursor),
  FOREIGN KEY (tenant_id,project_id,event_cursor) REFERENCES mantis.project_events(tenant_id,project_id,cursor),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

-- An active Runner dispatch owns the task at its recorded attempt until
-- reconciliation or release completes.
CREATE TABLE mantis.task_dispatch_occupancy (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  attempt BIGINT NOT NULL CHECK (attempt >= 0),
  PRIMARY KEY (tenant_id,project_id,task_id,attempt),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

CREATE INDEX tasks_expiring_leases ON mantis.tasks(tenant_id,project_id,lease_until,id)
  WHERE status='doing';
