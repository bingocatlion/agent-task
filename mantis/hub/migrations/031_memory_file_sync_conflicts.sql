CREATE TABLE memory_file_sync_conflicts (
  project TEXT NOT NULL REFERENCES projects(id),
  id TEXT NOT NULL,
  machine TEXT NOT NULL,
  logical_path TEXT NOT NULL,
  base_version INTEGER NOT NULL CHECK (base_version >= 0),
  observed_version INTEGER NOT NULL CHECK (observed_version > 0),
  incoming_body TEXT NOT NULL,
  incoming_digest TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  resolution TEXT NOT NULL DEFAULT '' CHECK (resolution IN ('','current','incoming','merged')),
  resolved_version INTEGER,
  resolved_at INTEGER,
  resolved_by TEXT,
  PRIMARY KEY (project,id),
  CHECK (base_version <= observed_version),
  CHECK ((resolution = '' AND resolved_version IS NULL AND resolved_at IS NULL AND resolved_by IS NULL)
    OR (resolution != '' AND resolved_version >= observed_version AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL))
);

CREATE INDEX memory_file_open_conflicts ON memory_file_sync_conflicts(project,id) WHERE resolution = '';
