-- SPDX-License-Identifier: GPL-3.0-only
ALTER TABLE mantis_execution.execution_migration_batches
    ADD COLUMN source_identity_sha256 text CHECK (source_identity_sha256 ~ '^[0-9a-f]{64}$'),
    ADD COLUMN anchor_sha256 text CHECK (anchor_sha256 ~ '^[0-9a-f]{64}$'),
    ADD CONSTRAINT migration_batch_provenance_pair CHECK ((source_identity_sha256 IS NULL) = (anchor_sha256 IS NULL));

CREATE TABLE mantis_execution.execution_migration_cutover (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    batch_id text NOT NULL REFERENCES mantis_execution.execution_migration_batches (batch_id),
    runtime_role name NOT NULL,
    runtime_role_oid oid NOT NULL,
    target_database name NOT NULL,
    target_database_oid oid NOT NULL,
    state text NOT NULL CHECK (state IN ('prepared', 'activated', 'aborted')),
    prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    decided_at timestamptz,
    CHECK ((state = 'prepared') = (decided_at IS NULL))
);

REVOKE ALL ON mantis_execution.execution_migration_cutover FROM PUBLIC;

CREATE FUNCTION mantis_execution.execution_migration_runtime_allowed() RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
    SELECT CASE
        WHEN NOT EXISTS (SELECT 1 FROM mantis_execution.execution_migration_batches) THEN
            NOT EXISTS (SELECT 1 FROM mantis_execution.execution_migration_cutover)
        ELSE
            (SELECT count(*) = 1 FROM mantis_execution.execution_migration_batches)
            AND EXISTS (
                SELECT 1 FROM mantis_execution.execution_migration_cutover c
                JOIN mantis_execution.execution_migration_batches b USING (batch_id)
                JOIN pg_catalog.pg_roles r ON r.oid = c.runtime_role_oid AND r.rolname = c.runtime_role
                JOIN pg_catalog.pg_database d ON d.oid = c.target_database_oid AND d.datname = c.target_database
                WHERE d.datname = current_database() AND c.singleton AND c.state = 'activated' AND r.rolname = SESSION_USER
                  AND b.source_identity_sha256 IS NOT NULL AND b.anchor_sha256 IS NOT NULL
            )
    END;
$$;
REVOKE ALL ON FUNCTION mantis_execution.execution_migration_runtime_allowed() FROM PUBLIC;
