CREATE TABLE mantis.plans (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL CHECK (change_key <> ''),
  goal TEXT NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (tenant_id,project_id,change_key),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

INSERT INTO mantis.plans(tenant_id,project_id,change_key)
  SELECT tenant_id,project_id,change_key FROM mantis.plan_sources
  UNION
  SELECT tenant_id,project_id,change_key FROM mantis.tasks WHERE source='openspec' AND change_key<>'';

ALTER TABLE mantis.task_dependencies ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'
  CHECK (source IN ('openspec','manual'));

UPDATE mantis.task_dependencies d SET source='openspec'
  FROM mantis.tasks dependent, mantis.tasks prerequisite
  WHERE (dependent.tenant_id,dependent.project_id,dependent.id)=(d.tenant_id,d.project_id,d.task_id)
    AND (prerequisite.tenant_id,prerequisite.project_id,prerequisite.id)=(d.tenant_id,d.project_id,d.prerequisite_id)
    AND dependent.source='openspec' AND prerequisite.source='openspec' AND dependent.change_key=prerequisite.change_key;
