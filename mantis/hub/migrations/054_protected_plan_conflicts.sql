ALTER TABLE bundle_import_conflicts ADD COLUMN message_ciphertext BLOB
  CHECK (message_ciphertext IS NULL OR message = '');
