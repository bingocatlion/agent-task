ALTER TABLE mantis.agent_tokens
    ADD COLUMN channel TEXT NOT NULL DEFAULT 'both'
    CONSTRAINT agent_tokens_channel_check CHECK (channel IN ('both','rest','mcp'));
