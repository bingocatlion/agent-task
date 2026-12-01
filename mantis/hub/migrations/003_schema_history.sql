CREATE TABLE schema_migrations (
  version INTEGER PRIMARY KEY CHECK (version > 0),
  filename TEXT NOT NULL UNIQUE,
  sha256 TEXT NOT NULL,
  origin TEXT NOT NULL CHECK (origin IN ('applied', 'legacy')),
  recorded_at TEXT NOT NULL
);
