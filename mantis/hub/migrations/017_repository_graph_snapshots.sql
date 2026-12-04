CREATE TABLE repository_graph_snapshots (
  id TEXT PRIMARY KEY,
  repository_id TEXT NOT NULL REFERENCES repository_bindings(id),
  commit_oid TEXT NOT NULL,
  indexer_version TEXT NOT NULL,
  config_sha256 TEXT NOT NULL,
  content_sha256 TEXT NOT NULL,
  content_bytes INTEGER NOT NULL CHECK(content_bytes > 0),
  coverage_json TEXT NOT NULL,
  created INTEGER NOT NULL,
  UNIQUE(repository_id,commit_oid,indexer_version,config_sha256)
);

CREATE TABLE repository_graph_builds (
  id TEXT PRIMARY KEY,
  repository_id TEXT NOT NULL REFERENCES repository_bindings(id),
  branch TEXT NOT NULL,
  commit_oid TEXT NOT NULL,
  indexer_version TEXT NOT NULL,
  config_sha256 TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('building','ready','failed')),
  snapshot_id TEXT REFERENCES repository_graph_snapshots(id),
  failure_code TEXT NOT NULL DEFAULT '',
  created INTEGER NOT NULL
);

CREATE TABLE repository_graph_targets (
  repository_id TEXT NOT NULL REFERENCES repository_bindings(id),
  branch TEXT NOT NULL,
  desired_build_id TEXT NOT NULL REFERENCES repository_graph_builds(id),
  current_snapshot_id TEXT REFERENCES repository_graph_snapshots(id),
  PRIMARY KEY(repository_id,branch)
);
