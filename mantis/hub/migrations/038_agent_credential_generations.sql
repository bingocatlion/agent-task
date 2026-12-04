CREATE TABLE agent_credentials (
  token_id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
  token_hash TEXT NOT NULL UNIQUE,
  generation INTEGER NOT NULL CHECK (generation > 0),
  expires INTEGER NOT NULL,
  revoked INTEGER,
  UNIQUE(agent_id, generation)
);

INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires,revoked)
  SELECT id,id,token_hash,1,expires,revoked FROM agents;

CREATE TRIGGER agent_credentials_issue AFTER INSERT ON agents
BEGIN
  INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires,revoked)
    VALUES(NEW.id,NEW.id,NEW.token_hash,1,NEW.expires,NEW.revoked);
END;

-- Keep the current digest projection used by rule grants and Runner selection.
-- A writer that only changes that projection performs immediate rotation.
CREATE TRIGGER agent_credentials_rotate_projection
AFTER UPDATE OF token_hash ON agents
WHEN OLD.token_hash <> NEW.token_hash AND NOT EXISTS (
  SELECT 1 FROM agent_credentials WHERE agent_id=NEW.id AND token_hash=NEW.token_hash
)
BEGIN
  UPDATE agent_credentials SET revoked=COALESCE(NEW.revoked,CAST(unixepoch('subsec') * 1000 AS INTEGER))
    WHERE agent_id=NEW.id AND revoked IS NULL;
  INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires,revoked)
    SELECT 'token_' || lower(hex(randomblob(32))),NEW.id,NEW.token_hash,MAX(generation)+1,NEW.expires,NEW.revoked
    FROM agent_credentials WHERE agent_id=NEW.id;
END;

CREATE TRIGGER agent_credentials_renew_projection AFTER UPDATE OF expires ON agents
BEGIN
  UPDATE agent_credentials SET expires=NEW.expires
    WHERE agent_id=NEW.id AND token_hash=NEW.token_hash;
END;

CREATE TRIGGER agent_credentials_revoke_projection AFTER UPDATE OF revoked ON agents
WHEN NEW.revoked IS NOT NULL
BEGIN
  UPDATE agent_credentials SET revoked=NEW.revoked WHERE agent_id=NEW.id AND revoked IS NULL;
END;
