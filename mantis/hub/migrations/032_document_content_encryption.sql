CREATE TABLE hub_content_identity (
  singleton INTEGER PRIMARY KEY CHECK (singleton=1),
  namespace TEXT NOT NULL CHECK (length(namespace)=32),
  document_cleanup_required INTEGER NOT NULL CHECK (document_cleanup_required IN (0,1))
);
INSERT INTO hub_content_identity(singleton,namespace,document_cleanup_required)
VALUES(1,lower(hex(randomblob(16))),EXISTS(SELECT 1 FROM documents)
  OR EXISTS(SELECT 1 FROM bundle_imports) OR EXISTS(SELECT 1 FROM bundle_stage_files));

CREATE TABLE hub_content_keys (
  id TEXT PRIMARY KEY,
  verification_tag BLOB NOT NULL CHECK (length(verification_tag)=32)
);

ALTER TABLE documents ADD COLUMN content_size INTEGER NOT NULL DEFAULT -1 CHECK (content_size >= -1);
CREATE INDEX documents_awaiting_protection ON documents(content_size) WHERE content_size=-1;

CREATE TRIGGER documents_require_protection BEFORE INSERT ON documents
WHEN NEW.content_size < 0 OR typeof(NEW.content) != 'blob' OR substr(NEW.content,1,4) != x'4d484301'
BEGIN
  SELECT RAISE(ABORT,'document body requires a Hub content envelope');
END;

ALTER TABLE bundle_imports ADD COLUMN payload_protected INTEGER NOT NULL DEFAULT 0 CHECK (payload_protected IN (0,1));
ALTER TABLE bundle_imports ADD COLUMN repository_id TEXT NOT NULL DEFAULT '';
ALTER TABLE bundle_imports ADD COLUMN source_commit TEXT NOT NULL DEFAULT '';
CREATE INDEX bundle_imports_awaiting_protection ON bundle_imports(payload_protected) WHERE payload_protected=0;
CREATE TRIGGER bundle_imports_require_protection BEFORE INSERT ON bundle_imports
WHEN NEW.payload_protected != 1 OR typeof(NEW.payload) != 'blob' OR substr(NEW.payload,1,4) != x'4d484301'
BEGIN
  SELECT RAISE(ABORT,'import preview requires a Hub content envelope');
END;

ALTER TABLE bundle_stage_files ADD COLUMN content_protected INTEGER NOT NULL DEFAULT 0 CHECK (content_protected IN (0,1));
CREATE INDEX bundle_stage_files_awaiting_protection ON bundle_stage_files(content_protected) WHERE content_protected=0;
CREATE TRIGGER bundle_stage_files_require_protection BEFORE INSERT ON bundle_stage_files
WHEN NEW.content_protected != 1 OR typeof(NEW.content) != 'blob' OR substr(NEW.content,1,4) != x'4d484301'
BEGIN
  SELECT RAISE(ABORT,'staged file requires a Hub content envelope');
END;
