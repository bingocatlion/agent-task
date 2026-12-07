ALTER TABLE events ADD COLUMN expiry_batch TEXT;

CREATE UNIQUE INDEX events_expiry_batch ON events(expiry_batch) WHERE expiry_batch IS NOT NULL;
