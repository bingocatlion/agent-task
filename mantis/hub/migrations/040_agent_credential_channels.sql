ALTER TABLE agent_credentials ADD COLUMN channel TEXT NOT NULL DEFAULT 'both'
  CHECK (channel IN ('both','rest','mcp'));
