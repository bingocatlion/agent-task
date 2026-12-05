ALTER TABLE mantis.runner_dispatch_outbox
  ADD COLUMN progress_observation_id BYTEA,
  ADD CONSTRAINT runner_progress_observation_size CHECK (octet_length(progress_observation_id) = 32);
