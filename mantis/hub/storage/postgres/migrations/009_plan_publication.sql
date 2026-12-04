ALTER TABLE mantis.plan_previews
  ADD COLUMN published_version BIGINT,
  ADD COLUMN result BYTEA,
  ADD COLUMN repository_id TEXT,
  ADD COLUMN source_commit TEXT,
  ADD CONSTRAINT plan_preview_publication CHECK (
    (published_version IS NULL AND result IS NULL) OR
    (published_version IS NOT NULL AND result IS NOT NULL AND published_version=expected_version+1)
  );

CREATE INDEX plan_previews_published ON mantis.plan_previews(tenant_id,project_id,change_key,fingerprint,published_version)
  WHERE published_version IS NOT NULL;

CREATE TABLE mantis.plan_documents (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  name TEXT NOT NULL,
  version BIGINT NOT NULL CHECK(version>0),
  media_type TEXT NOT NULL,
  author TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  content_size INTEGER NOT NULL CHECK(content_size>=0),
  content BYTEA NOT NULL,
  PRIMARY KEY (tenant_id,project_id,change_key,name,version),
  FOREIGN KEY (tenant_id,project_id,change_key) REFERENCES mantis.plans(tenant_id,project_id,change_key)
);

CREATE TABLE mantis.plan_import_conflicts (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  change_key TEXT NOT NULL,
  id TEXT NOT NULL,
  phase TEXT NOT NULL,
  source_id TEXT NOT NULL,
  code TEXT NOT NULL,
  message TEXT NOT NULL,
  last_seen TIMESTAMPTZ NOT NULL,
  reviewed_at TIMESTAMPTZ,
  reviewed_by TEXT,
  PRIMARY KEY (tenant_id,project_id,change_key,id),
  FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id)
);
