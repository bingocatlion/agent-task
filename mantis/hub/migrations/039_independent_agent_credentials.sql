ALTER TABLE agent_credentials ADD COLUMN independent INTEGER NOT NULL DEFAULT 0 CHECK (independent IN (0,1));
ALTER TABLE agent_credentials ADD COLUMN label TEXT NOT NULL DEFAULT '' CHECK (length(CAST(label AS BLOB)) <= 96);
ALTER TABLE agent_credentials ADD COLUMN last_used INTEGER;

DROP TRIGGER agent_credentials_rotate_projection;
CREATE TRIGGER agent_credentials_rotate_projection
AFTER UPDATE OF token_hash ON agents
WHEN OLD.token_hash <> NEW.token_hash AND NOT EXISTS (
  SELECT 1 FROM agent_credentials WHERE agent_id=NEW.id AND token_hash=NEW.token_hash
)
BEGIN
  UPDATE agent_credentials SET revoked=COALESCE(NEW.revoked,CAST(unixepoch('subsec') * 1000 AS INTEGER))
    WHERE agent_id=NEW.id AND revoked IS NULL AND independent=0;
  INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires,revoked)
    SELECT 'token_' || lower(hex(randomblob(32))),NEW.id,NEW.token_hash,MAX(generation)+1,NEW.expires,NEW.revoked
    FROM agent_credentials WHERE agent_id=NEW.id;
END;
