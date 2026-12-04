ALTER TABLE plans ADD COLUMN import_version INTEGER NOT NULL DEFAULT 1 CHECK (import_version > 0);

CREATE TABLE bundle_imports (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  change_key TEXT NOT NULL,
  expected_version INTEGER NOT NULL CHECK (expected_version >= 0),
  fingerprint TEXT NOT NULL,
  payload TEXT NOT NULL,
  preview TEXT NOT NULL,
  created INTEGER NOT NULL,
  result TEXT,
  published_version INTEGER,
  UNIQUE(project,change_key,expected_version,fingerprint)
);
CREATE INDEX bundle_imports_history ON bundle_imports(project,change_key,published_version);
