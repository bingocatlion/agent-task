ALTER TABLE storage_cutover ADD COLUMN source_witness TEXT NOT NULL DEFAULT ''
  CHECK (source_witness='' OR (length(source_witness)=64 AND source_witness NOT GLOB '*[^0-9a-f]*'));

CREATE TABLE storage_cutover_seal (
  id INTEGER PRIMARY KEY CHECK (id=1) REFERENCES storage_cutover(id),
  epoch INTEGER NOT NULL CHECK (epoch>1),
  cutover_id TEXT NOT NULL CHECK (cutover_id<>''),
  tenant TEXT NOT NULL CHECK (tenant<>''),
  target_id TEXT NOT NULL CHECK (length(target_id)=36),
  source_sha256 TEXT NOT NULL CHECK (length(source_sha256)=64 AND source_sha256 NOT GLOB '*[^0-9a-f]*'),
  sealed_at INTEGER NOT NULL CHECK (sealed_at>0)
);

CREATE TRIGGER storage_cutover_seal_requires_frozen_source BEFORE INSERT ON storage_cutover_seal
WHEN EXISTS (SELECT 1 FROM storage_cutover_seal) OR NOT EXISTS (
  SELECT 1 FROM storage_cutover WHERE id=NEW.id AND phase='frozen' AND epoch=NEW.epoch
    AND cutover_id=NEW.cutover_id AND source_witness<>''
)
BEGIN
  SELECT RAISE(ABORT,'invalid SQLite cutover seal');
END;

CREATE TRIGGER storage_cutover_seal_no_update BEFORE UPDATE ON storage_cutover_seal
BEGIN SELECT RAISE(ABORT,'SQLite source epoch is sealed'); END;
CREATE TRIGGER storage_cutover_seal_no_delete BEFORE DELETE ON storage_cutover_seal
BEGIN SELECT RAISE(ABORT,'SQLite source epoch is sealed'); END;

CREATE TRIGGER storage_cutover_no_sealed_update BEFORE UPDATE ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_cutover_seal)
BEGIN SELECT RAISE(ABORT,'SQLite source epoch is sealed'); END;
CREATE TRIGGER storage_cutover_no_sealed_delete BEFORE DELETE ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_cutover_seal)
BEGIN SELECT RAISE(ABORT,'SQLite source epoch is sealed'); END;
CREATE TRIGGER storage_cutover_no_sealed_replace BEFORE INSERT ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_cutover_seal)
BEGIN SELECT RAISE(ABORT,'SQLite source epoch is sealed'); END;
