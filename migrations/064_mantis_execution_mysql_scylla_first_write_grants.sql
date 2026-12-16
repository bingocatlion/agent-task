-- SPDX-License-Identifier: GPL-3.0-only
-- Offline grant release for the first-write profile. This is not a runtime grant.
CREATE TABLE IF NOT EXISTS execution_scylladb_first_write_grants (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
