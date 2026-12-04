ALTER TABLE dispatches ADD COLUMN return_postgres_tenant TEXT NOT NULL DEFAULT '';
ALTER TABLE dispatches ADD COLUMN return_lease_generation INTEGER NOT NULL DEFAULT 0 CHECK (return_lease_generation >= 0);
ALTER TABLE dispatches ADD COLUMN return_auto_policy_version INTEGER NOT NULL DEFAULT 0 CHECK (return_auto_policy_version >= 0);
ALTER TABLE auto_dispatch_policies ADD COLUMN version INTEGER NOT NULL DEFAULT 1 CHECK (version > 0);
