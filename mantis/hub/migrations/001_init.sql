CREATE TABLE projects (
  id TEXT PRIMARY KEY,
  unblock_on TEXT NOT NULL DEFAULT 'review' CHECK (unblock_on IN ('review','done'))
);
CREATE TABLE agents (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  name TEXT NOT NULL,
  token_hash TEXT UNIQUE NOT NULL,
  expires INTEGER NOT NULL,
  revoked INTEGER,
  scope TEXT NOT NULL DEFAULT 'write' CHECK(scope IN ('read','write','admin')),
  last_used INTEGER,
  machine TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '',
  last_heartbeat INTEGER
);
CREATE TABLE tasks (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL REFERENCES projects(id),
  change_key TEXT NOT NULL,
  spec_key TEXT NOT NULL,
  title TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  position INTEGER NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK (status IN ('todo','doing','review','done','blocked')),
  attempt INTEGER NOT NULL DEFAULT 0,
  claimed_by TEXT REFERENCES agents(id),
  claim_token TEXT,
  lease_until INTEGER,
  submitted_by TEXT REFERENCES agents(id),
  preferred_agent TEXT REFERENCES agents(id),
  preferred_until INTEGER,
  spec_synced INTEGER NOT NULL DEFAULT 0,
  CHECK ((status = 'doing') = (claimed_by IS NOT NULL AND claim_token IS NOT NULL AND lease_until IS NOT NULL)),
  UNIQUE(project, change_key, spec_key)
);
CREATE INDEX tasks_queue ON tasks(project,status,position,id);
CREATE INDEX tasks_leases ON tasks(status,lease_until);
CREATE TABLE task_deps (
  task_id TEXT NOT NULL REFERENCES tasks(id),
  prerequisite TEXT NOT NULL REFERENCES tasks(id),
  PRIMARY KEY(task_id, prerequisite),
  CHECK(task_id != prerequisite)
);
CREATE TABLE task_notes (
  seq INTEGER PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(id),
  author TEXT NOT NULL,
  kind TEXT NOT NULL,
  body TEXT NOT NULL,
  created INTEGER NOT NULL
);
CREATE INDEX task_notes_task ON task_notes(task_id,seq);
CREATE TABLE snapshots (
  task_id TEXT PRIMARY KEY REFERENCES tasks(id),
  author TEXT NOT NULL,
  payload TEXT NOT NULL,
  updated INTEGER NOT NULL
);
CREATE TABLE handoff_requests (
  agent TEXT NOT NULL REFERENCES agents(id),
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  response TEXT NOT NULL,
  wants_next INTEGER NOT NULL,
  next_resolved INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(agent,request_id)
);
CREATE TABLE enrollments (
  code_hash TEXT PRIMARY KEY, project TEXT NOT NULL REFERENCES projects(id),
  scope TEXT NOT NULL, expires INTEGER NOT NULL, used INTEGER
);
CREATE TABLE plans (
  project TEXT NOT NULL REFERENCES projects(id), change_key TEXT NOT NULL, goal TEXT NOT NULL,
  updated INTEGER NOT NULL, PRIMARY KEY(project, change_key)
);
CREATE TABLE events (
  cursor INTEGER PRIMARY KEY, project TEXT NOT NULL REFERENCES projects(id),
  task_id TEXT REFERENCES tasks(id), actor TEXT NOT NULL, kind TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT '', created INTEGER NOT NULL
);
CREATE INDEX events_project_cursor ON events(project,cursor);
CREATE TABLE documents (
  project TEXT NOT NULL REFERENCES projects(id), change_key TEXT NOT NULL, task_id TEXT NOT NULL,
  name TEXT NOT NULL, version INTEGER NOT NULL, media_type TEXT NOT NULL, content BLOB NOT NULL,
  author TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(project,change_key,task_id,name,version)
);
CREATE TABLE rules (
  slug TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL,
  author TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(slug,version)
);
CREATE TABLE rule_bindings (
  project TEXT NOT NULL REFERENCES projects(id), slug TEXT NOT NULL, version INTEGER,
  position INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(project,slug)
);
CREATE TABLE memories (
  project TEXT NOT NULL REFERENCES projects(id), task_id TEXT NOT NULL, scope TEXT NOT NULL,
  owner TEXT NOT NULL, key TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL,
  author TEXT NOT NULL, created INTEGER NOT NULL,
  PRIMARY KEY(project,task_id,scope,owner,key,version)
);
PRAGMA user_version = 1;
