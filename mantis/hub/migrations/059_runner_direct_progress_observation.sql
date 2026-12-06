ALTER TABLE dispatches ADD COLUMN direct_progress_observation_id TEXT
  CHECK (length(direct_progress_observation_id) = 64);
