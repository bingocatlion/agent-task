ALTER TABLE mantis.plans ADD COLUMN import_version BIGINT NOT NULL DEFAULT 1 CHECK (import_version>0);

CREATE TABLE mantis.plan_content_keys (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  key_id TEXT NOT NULL,
  verification_tag BYTEA NOT NULL,
  PRIMARY KEY (tenant_id,project_id,key_id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.plan_previews (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  id TEXT NOT NULL,
  expected_version BIGINT NOT NULL CHECK (expected_version>=0),
  fingerprint TEXT NOT NULL,
  payload BYTEA NOT NULL,
  view BYTEA NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,project_id,change_key,id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);

CREATE TABLE mantis.plan_stages (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  id TEXT NOT NULL,
  expected_version BIGINT NOT NULL CHECK (expected_version>=0),
  manifest BYTEA NOT NULL,
  preview_id TEXT,
  PRIMARY KEY (tenant_id,project_id,change_key,id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
  FOREIGN KEY (tenant_id,project_id,change_key,preview_id) REFERENCES mantis.plan_previews(tenant_id,project_id,change_key,id)
);

CREATE TABLE mantis.plan_stage_files (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  stage_id TEXT NOT NULL,
  path TEXT NOT NULL,
  content BYTEA NOT NULL,
  PRIMARY KEY (tenant_id,project_id,change_key,stage_id,path),
  FOREIGN KEY (tenant_id,project_id,change_key,stage_id) REFERENCES mantis.plan_stages(tenant_id,project_id,change_key,id) ON DELETE CASCADE
);
