ALTER TABLE runner_dispatch_outbox ADD COLUMN progress_observation_id TEXT
  CHECK (length(progress_observation_id) = 64);
