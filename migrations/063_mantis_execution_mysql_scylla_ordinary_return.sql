-- SPDX-License-Identifier: GPL-3.0-only
-- Prepared authority only. An independent first-write release is separate.
CREATE TABLE IF NOT EXISTS execution_scylladb_ordinary_return_decision (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
