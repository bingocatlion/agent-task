CREATE TABLE repository_branch_inventories (
  repository_id TEXT PRIMARY KEY REFERENCES repository_bindings(id),
  version INTEGER NOT NULL CHECK (version > 0),
  default_branch TEXT NOT NULL,
  refs_json TEXT NOT NULL,
  observed_at INTEGER NOT NULL
);
