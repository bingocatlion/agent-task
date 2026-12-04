CREATE TABLE repository_ref_policies (
  repository_id TEXT PRIMARY KEY REFERENCES repository_bindings(id),
  version INTEGER NOT NULL CHECK(version > 0),
  mode TEXT NOT NULL CHECK(mode IN ('project','restricted'))
);

CREATE TABLE repository_ref_grants (
  repository_id TEXT NOT NULL REFERENCES repository_ref_policies(repository_id),
  agent_id TEXT NOT NULL REFERENCES agents(id),
  branch TEXT NOT NULL,
  PRIMARY KEY(repository_id,agent_id,branch)
);

CREATE INDEX repository_graph_build_snapshot_refs ON repository_graph_builds(repository_id,snapshot_id,branch);
