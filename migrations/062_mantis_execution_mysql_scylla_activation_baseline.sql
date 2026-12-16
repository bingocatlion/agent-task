-- SPDX-License-Identifier: GPL-3.0-only
-- Immutable pre-activation evidence. This journal cannot authorize a runtime.
CREATE TABLE IF NOT EXISTS execution_scylladb_activation_baseline (
  slot TINYINT UNSIGNED PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
