CREATE TABLE bundle_stages (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  change_key TEXT NOT NULL,
  expected_version INTEGER NOT NULL CHECK(expected_version >= 0),
  manifest TEXT NOT NULL,
  preview_id TEXT REFERENCES bundle_imports(id)
);

CREATE TABLE bundle_stage_files (
  stage_id TEXT NOT NULL REFERENCES bundle_stages(id),
  path TEXT NOT NULL,
  content BLOB NOT NULL,
  PRIMARY KEY(stage_id,path)
);

CREATE TABLE bundle_import_conflicts (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  change_key TEXT NOT NULL,
  phase TEXT NOT NULL,
  source_id TEXT NOT NULL DEFAULT '',
  code TEXT NOT NULL,
  message TEXT NOT NULL,
  last_seen INTEGER NOT NULL,
  reviewed_at INTEGER,
  reviewed_by TEXT
);

CREATE INDEX bundle_import_conflicts_pending
  ON bundle_import_conflicts(project,change_key,last_seen) WHERE reviewed_at IS NULL;
