ALTER TABLE mantis.plan_import_conflicts
  ADD COLUMN message_ciphertext BYTEA,
  ADD CONSTRAINT plan_conflict_ciphertext_excludes_plaintext
    CHECK (message_ciphertext IS NULL OR message = '');
