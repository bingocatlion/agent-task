ALTER TABLE mantis.runner_dispatches
  ADD COLUMN result_evidence_sha256 BYTEA,
  ADD CONSTRAINT runner_terminal_evidence_digest CHECK (octet_length(result_evidence_sha256) = 32);
