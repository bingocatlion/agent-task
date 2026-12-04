ALTER TABLE tasks ADD COLUMN version INTEGER NOT NULL DEFAULT 1 CHECK (version > 0);
ALTER TABLE tasks ADD COLUMN source TEXT NOT NULL DEFAULT 'openspec' CHECK (source IN ('openspec','manual'));
ALTER TABLE tasks ADD COLUMN description TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN labels TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(labels) AND json_type(labels) = 'array');
ALTER TABLE tasks ADD COLUMN human_only BOOLEAN NOT NULL DEFAULT FALSE CHECK (human_only IN (0,1));

ALTER TABLE task_deps ADD COLUMN source TEXT NOT NULL DEFAULT 'openspec' CHECK (source IN ('openspec','manual'));
ALTER TABLE task_deps ADD COLUMN enabled BOOLEAN NOT NULL DEFAULT TRUE CHECK (enabled IN (0,1));
CREATE INDEX task_deps_active_prerequisite ON task_deps(prerequisite) WHERE enabled=1;

CREATE TABLE task_create_receipts (
  project TEXT NOT NULL REFERENCES projects(id),
  actor TEXT NOT NULL,
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  response TEXT NOT NULL,
  PRIMARY KEY (project,actor,request_id)
);

-- Legacy lifecycle writers share the edit version. Lease heartbeats do not
-- affect this version because they do not change editable task state.
CREATE TRIGGER tasks_version_on_lifecycle
AFTER UPDATE OF status, attempt, spec_synced, spec_sync_conflict ON tasks
FOR EACH ROW WHEN NEW.version=OLD.version AND (
  NEW.status<>OLD.status OR NEW.attempt<>OLD.attempt OR
  NEW.spec_synced<>OLD.spec_synced OR NEW.spec_sync_conflict<>OLD.spec_sync_conflict
)
BEGIN
  UPDATE tasks SET version=OLD.version+1 WHERE id=OLD.id;
END;
