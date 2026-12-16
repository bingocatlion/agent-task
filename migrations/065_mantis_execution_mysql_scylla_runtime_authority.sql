-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE IF NOT EXISTS execution_scylladb_runtime_authority (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_scylladb_runtime_first_dispatch (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
