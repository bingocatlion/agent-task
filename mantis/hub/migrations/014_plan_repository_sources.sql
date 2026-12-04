CREATE TABLE repository_bindings (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  remote TEXT NOT NULL,
  openspec_root TEXT NOT NULL,
  UNIQUE(project,remote,openspec_root)
);

ALTER TABLE plans ADD COLUMN repository_id TEXT REFERENCES repository_bindings(id);
ALTER TABLE plans ADD COLUMN source_sha256 TEXT NOT NULL DEFAULT '';
