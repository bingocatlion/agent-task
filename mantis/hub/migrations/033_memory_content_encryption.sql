ALTER TABLE hub_content_identity ADD COLUMN memory_cleanup_required INTEGER NOT NULL DEFAULT 0
  CHECK (memory_cleanup_required IN (0,1));
UPDATE hub_content_identity SET memory_cleanup_required=EXISTS(SELECT 1 FROM memories)
  OR EXISTS(SELECT 1 FROM memory_file_sync_conflicts) WHERE singleton=1;

ALTER TABLE memories ADD COLUMN body_size INTEGER NOT NULL DEFAULT -1 CHECK (body_size >= -1);
CREATE INDEX memories_awaiting_protection ON memories(body_size) WHERE body_size=-1;
CREATE TRIGGER memories_require_protection BEFORE INSERT ON memories
WHEN NEW.body_size < 0 OR typeof(NEW.body) != 'blob' OR substr(NEW.body,1,4) != x'4d484301'
BEGIN
  SELECT RAISE(ABORT,'memory body requires a Hub content envelope');
END;

ALTER TABLE memory_file_sync_conflicts ADD COLUMN incoming_protected INTEGER NOT NULL DEFAULT 0
  CHECK (incoming_protected IN (0,1));
CREATE INDEX memory_conflicts_awaiting_protection ON memory_file_sync_conflicts(incoming_protected) WHERE incoming_protected=0;
CREATE TRIGGER memory_conflicts_require_protection BEFORE INSERT ON memory_file_sync_conflicts
WHEN NEW.incoming_protected != 1 OR typeof(NEW.incoming_body) != 'blob' OR substr(NEW.incoming_body,1,4) != x'4d484301'
BEGIN
  SELECT RAISE(ABORT,'memory candidate requires a Hub content envelope');
END;
