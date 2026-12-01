ALTER TABLE tasks ADD COLUMN spec_sync_conflict INTEGER NOT NULL DEFAULT 0 CHECK (spec_sync_conflict IN (0, 1));
