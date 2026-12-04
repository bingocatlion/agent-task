ALTER TABLE mantis.runner_dispatches
    ADD COLUMN sqlite_cutover BOOLEAN NOT NULL DEFAULT false,
    ALTER COLUMN dispatch_key DROP NOT NULL,
    DROP CONSTRAINT runner_dispatches_lease_generation_check,
    DROP CONSTRAINT runner_dispatch_auto_authority,
    ADD CONSTRAINT runner_dispatch_authority CHECK (
        (sqlite_cutover AND status IN ('succeeded','failed','cancelled') AND NOT release_pending
            AND lease_generation=0 AND auto_policy_version=0)
        OR (NOT sqlite_cutover AND dispatch_key IS NOT NULL AND lease_generation>0
            AND ((automatic AND auto_policy_version>0) OR (NOT automatic AND auto_policy_version=0)))
    );
