-- SPDX-License-Identifier: GPL-3.0-only
-- Optional terminal decision for the guarded return of an isolated candidate.
CREATE TABLE IF NOT EXISTS execution_scylladb_reverse_handoff (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
