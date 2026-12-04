ALTER TABLE mantis.agent_tokens ADD COLUMN permission_policy TEXT NOT NULL DEFAULT '',
    ADD CONSTRAINT agent_tokens_permission_policy_check CHECK (permission_policy='' OR (independent
        AND jsonb_typeof(permission_policy::jsonb)='array' AND jsonb_array_length(permission_policy::jsonb) BETWEEN 1 AND 64));
