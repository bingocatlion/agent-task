ALTER TABLE mantis.project_grants
  ADD COLUMN is_owner BOOLEAN NOT NULL DEFAULT false,
  ADD CONSTRAINT project_owner_grant CHECK (NOT is_owner OR (scope='admin' AND NOT reviewer));

ALTER TABLE mantis.tasks
  ADD COLUMN spec_synced BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN spec_sync_conflict BOOLEAN NOT NULL DEFAULT false,
  ADD CONSTRAINT task_writeback_status CHECK (NOT (spec_synced AND spec_sync_conflict));

CREATE TABLE mantis.repository_bindings (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  id TEXT NOT NULL,
  remote TEXT NOT NULL,
  openspec_root TEXT NOT NULL,
  PRIMARY KEY (tenant_id,project_id,id),
  UNIQUE (tenant_id,project_id,remote,openspec_root),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.plan_sources (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (tenant_id,project_id,change_key),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_bindings(tenant_id,project_id,id)
);

CREATE TABLE mantis.writeback_outbox (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  submission_revision BIGINT NOT NULL CHECK (submission_revision > 0),
  PRIMARY KEY (tenant_id,project_id,task_id),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id)
);

INSERT INTO mantis.writeback_outbox(tenant_id,project_id,task_id,submission_revision)
  SELECT tenant_id,project_id,id,submission_revision FROM mantis.tasks
  WHERE status='done' AND source='openspec' AND submitted_by IS NOT NULL AND submission_revision > 0;

CREATE INDEX active_task_dependents ON mantis.task_dependencies(tenant_id,project_id,prerequisite_id,task_id) WHERE enabled;
