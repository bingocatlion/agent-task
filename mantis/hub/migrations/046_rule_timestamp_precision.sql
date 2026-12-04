-- Preserve the fractional part of a migrated rule timestamp when it is part
-- of a draft digest, immutable publication receipt or workspace revision.
ALTER TABLE rule_file_versions ADD COLUMN created_submillis INTEGER NOT NULL DEFAULT 0
    CHECK (created_submillis BETWEEN 0 AND 999999);
ALTER TABLE rule_set_releases ADD COLUMN created_submillis INTEGER NOT NULL DEFAULT 0
    CHECK (created_submillis BETWEEN 0 AND 999999);
ALTER TABLE rule_sync_states ADD COLUMN synced_submillis INTEGER NOT NULL DEFAULT 0
    CHECK (synced_submillis BETWEEN 0 AND 999999);
