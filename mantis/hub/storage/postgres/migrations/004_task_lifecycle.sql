ALTER TABLE mantis.tasks
  ADD COLUMN submission_revision BIGINT NOT NULL DEFAULT 0 CHECK (submission_revision >= 0);

UPDATE mantis.tasks SET submission_revision=1
  WHERE status IN ('review','done') AND submitted_by IS NOT NULL;

ALTER TABLE mantis.agent_presence
  ADD COLUMN machine TEXT NOT NULL DEFAULT '',
  ADD COLUMN model TEXT NOT NULL DEFAULT '';

CREATE TABLE mantis.task_checkpoints (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  author_id TEXT NOT NULL,
  payload JSONB NOT NULL CHECK (jsonb_typeof(payload)='object'),
  saved_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,project_id,task_id),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
  FOREIGN KEY (tenant_id,author_id) REFERENCES mantis.agents(tenant_id,id)
);

CREATE TABLE mantis.task_lease_recoveries (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  lease_generation BIGINT NOT NULL CHECK (lease_generation > 0),
  recovery_digest TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  consumed BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (tenant_id,project_id,task_id),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

CREATE INDEX task_progress_history ON mantis.task_notes(tenant_id,project_id,task_id,author,created_at)
  WHERE kind='progress';
