-- SPDX-License-Identifier: GPL-3.0-only
-- One recovery per frozen candidate. No update, delete or expiry takeover.
CREATE TABLE IF NOT EXISTS execution_scylladb_recovery_grant (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_scylladb_recovery_receipt (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
