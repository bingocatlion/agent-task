-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE mantis_execution.execution_migration_batches (
    batch_id text PRIMARY KEY CHECK (batch_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    project_id text NOT NULL UNIQUE CHECK (project_id <> ''),
    source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    target_sha256 text NOT NULL CHECK (target_sha256 ~ '^[0-9a-f]{64}$'),
    dispatch_sha256 text NOT NULL CHECK (dispatch_sha256 ~ '^[0-9a-f]{64}$'),
    counts jsonb NOT NULL CHECK (jsonb_typeof(counts) = 'object'),
    run_ids jsonb NOT NULL CHECK (jsonb_typeof(run_ids) = 'array'),
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON mantis_execution.execution_migration_batches FROM PUBLIC;
