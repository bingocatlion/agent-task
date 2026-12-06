ALTER TABLE runner_dispatch_outbox ADD COLUMN auto_policy_version INTEGER NOT NULL DEFAULT 0
  CHECK (auto_policy_version >= 0);
