CREATE TABLE memory_file_retention_pins (
  project TEXT NOT NULL REFERENCES projects(id),
  key TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version>0),
  PRIMARY KEY(project,key,version)
);
