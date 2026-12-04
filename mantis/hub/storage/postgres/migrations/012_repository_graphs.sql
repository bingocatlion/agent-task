CREATE TABLE mantis.repository_graph_snapshots (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  id TEXT NOT NULL,
  commit_oid TEXT NOT NULL,
  indexer_version TEXT NOT NULL,
  config_sha256 TEXT NOT NULL,
  content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
  content_bytes BIGINT NOT NULL CHECK (content_bytes BETWEEN 1 AND 134217728),
  coverage JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  object_sha256 TEXT NOT NULL CHECK (object_sha256 ~ '^[0-9a-f]{64}$' AND object_sha256 <> content_sha256),
  object_bytes BIGINT NOT NULL CHECK (object_bytes > content_bytes AND object_bytes <= content_bytes + 128),
  PRIMARY KEY (tenant_id,project_id,repository_id,id),
  UNIQUE (tenant_id,project_id,repository_id,commit_oid,indexer_version,config_sha256),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_bindings(tenant_id,project_id,id) ON DELETE CASCADE
);

CREATE TABLE mantis.repository_graph_builds (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  id TEXT NOT NULL,
  branch TEXT NOT NULL,
  commit_oid TEXT NOT NULL,
  indexer_version TEXT NOT NULL,
  config_sha256 TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('building','ready','failed')),
  snapshot_id TEXT,
  failure_code TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL,
  CHECK ((state='ready')=(snapshot_id IS NOT NULL)),
  PRIMARY KEY (tenant_id,project_id,repository_id,id),
  FOREIGN KEY (tenant_id,project_id,repository_id) REFERENCES mantis.repository_bindings(tenant_id,project_id,id) ON DELETE CASCADE,
  FOREIGN KEY (tenant_id,project_id,repository_id,snapshot_id) REFERENCES mantis.repository_graph_snapshots(tenant_id,project_id,repository_id,id)
);

CREATE INDEX repository_graph_sources ON mantis.repository_graph_builds(tenant_id,project_id,repository_id,snapshot_id,branch)
  WHERE snapshot_id IS NOT NULL;

CREATE TABLE mantis.repository_graph_targets (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  repository_id TEXT NOT NULL,
  branch TEXT NOT NULL,
  desired_build_id TEXT NOT NULL,
  current_snapshot_id TEXT,
  PRIMARY KEY (tenant_id,project_id,repository_id,branch),
  FOREIGN KEY (tenant_id,project_id,repository_id,desired_build_id) REFERENCES mantis.repository_graph_builds(tenant_id,project_id,repository_id,id) ON DELETE CASCADE,
  FOREIGN KEY (tenant_id,project_id,repository_id,current_snapshot_id) REFERENCES mantis.repository_graph_snapshots(tenant_id,project_id,repository_id,id)
);
