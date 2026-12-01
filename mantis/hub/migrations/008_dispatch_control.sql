ALTER TABLE dispatches ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1));
ALTER TABLE dispatches ADD COLUMN release_pending INTEGER NOT NULL DEFAULT 0 CHECK (release_pending IN (0, 1));
