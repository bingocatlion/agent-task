CREATE TABLE repository_graph_objects (
  repository_id TEXT NOT NULL REFERENCES repository_bindings(id),
  content_sha256 TEXT NOT NULL CHECK(length(content_sha256)=64),
  object_sha256 TEXT NOT NULL CHECK(length(object_sha256)=64 AND object_sha256!=content_sha256),
  object_bytes INTEGER NOT NULL CHECK(object_bytes>0),
  legacy_cleanup_required INTEGER NOT NULL DEFAULT 0 CHECK(legacy_cleanup_required IN (0,1)),
  PRIMARY KEY(repository_id,content_sha256),
  UNIQUE(repository_id,object_sha256)
);
CREATE INDEX repository_graph_content_lookup ON repository_graph_snapshots(repository_id,content_sha256,content_bytes);
CREATE INDEX repository_graph_legacy_cleanup ON repository_graph_objects(legacy_cleanup_required) WHERE legacy_cleanup_required=1;
