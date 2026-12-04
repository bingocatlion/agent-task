ALTER TABLE mantis.agent_tokens
    ADD COLUMN independent BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN label TEXT NOT NULL DEFAULT '' CHECK (octet_length(label) <= 96);

CREATE UNIQUE INDEX agent_tokens_agent_generation
    ON mantis.agent_tokens(tenant_id,agent_id,generation);

CREATE TABLE mantis.agent_token_activity (
    tenant_id TEXT NOT NULL,
    token_id TEXT NOT NULL,
    last_used_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id,token_id),
    FOREIGN KEY (tenant_id,token_id) REFERENCES mantis.agent_tokens(tenant_id,token_id) ON DELETE CASCADE
);
