CREATE TABLE session_instances (
 agent_id TEXT PRIMARY KEY REFERENCES agents(id),
 project TEXT NOT NULL REFERENCES projects(id),
 owner_user_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 parent_agent_id TEXT REFERENCES agents(id),
 source TEXT NOT NULL,
 definition_id TEXT NOT NULL,
 started_at INTEGER NOT NULL,
 exited_at INTEGER
);
CREATE UNIQUE INDEX session_instances_root ON session_instances(project,owner_user_id,session_id) WHERE parent_agent_id IS NULL;
CREATE INDEX session_instances_owner ON session_instances(project,owner_user_id,session_id,started_at);
