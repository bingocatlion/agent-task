-- SPDX-License-Identifier: GPL-3.0-only
-- Optional isolated ScyllaDB reverse candidate reconciliation journal.
CREATE TABLE IF NOT EXISTS execution_scylladb_reverse_reconciliation (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
