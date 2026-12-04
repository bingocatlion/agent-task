CREATE TABLE rule_sync_states (
  project TEXT NOT NULL REFERENCES projects(id),
  repository_id TEXT NOT NULL,
  principal TEXT NOT NULL,
  machine TEXT NOT NULL,
  workspace_id TEXT NOT NULL CHECK (length(workspace_id)=64),
  target TEXT NOT NULL CHECK (target IN ('codex','claude','cursor')),
  claude_mode TEXT NOT NULL CHECK (
    (target='claude' AND claude_mode IN ('inline','import')) OR (target<>'claude' AND claude_mode='')
  ),
  manifest_digest TEXT NOT NULL CHECK (length(manifest_digest)=64),
  revision INTEGER NOT NULL CHECK (revision>0),
  request_id TEXT NOT NULL,
  synced_at INTEGER NOT NULL,
  PRIMARY KEY (project, repository_id, principal, machine, workspace_id, target)
);

CREATE INDEX rule_sync_states_project_latest ON rule_sync_states(project,synced_at DESC);
