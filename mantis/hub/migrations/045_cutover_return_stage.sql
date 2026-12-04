ALTER TABLE agents ADD COLUMN home_grant_enabled INTEGER NOT NULL DEFAULT 1 CHECK (home_grant_enabled IN (0,1));

DROP VIEW agent_credential_access;
DROP VIEW agent_project_access;
CREATE VIEW agent_project_access AS
    SELECT id AS agent_id,project,scope,reviewer,home_grant_enabled AS enabled,1 AS primary_grant,home_grant_version AS version FROM agents
    UNION ALL
    SELECT agent_id,project,scope,reviewer,enabled,0,version FROM agent_project_grants;
CREATE VIEW agent_credential_access AS
    SELECT c.token_id,c.agent_id,c.token_hash,c.generation,c.expires,c.channel,c.permission_policy,a.name,g.project,g.scope,g.reviewer
    FROM agent_credentials c JOIN agents a ON a.id=c.agent_id
    JOIN agent_project_access g ON g.agent_id=a.id AND g.project=COALESCE(c.project,a.project)
    WHERE a.revoked IS NULL AND c.revoked IS NULL AND g.enabled=1;

ALTER TABLE tasks ADD COLUMN return_submission_revision INTEGER CHECK (return_submission_revision>=0);

CREATE TABLE storage_return_stage (
    id INTEGER PRIMARY KEY CHECK (id=1) REFERENCES storage_cutover(id),
    receipt TEXT NOT NULL CHECK (json_valid(receipt) AND json_type(receipt)='object')
);

CREATE TRIGGER storage_return_stage_requires_frozen_state BEFORE INSERT ON storage_return_stage
WHEN EXISTS (SELECT 1 FROM storage_return_stage) OR NOT EXISTS (
    SELECT 1 FROM storage_cutover WHERE id=NEW.id AND phase='frozen' AND source_witness=''
      AND epoch=json_extract(NEW.receipt,'$.postgres_return.epoch')
      AND cutover_id=json_extract(NEW.receipt,'$.postgres_return.cutover_id')
)
BEGIN SELECT RAISE(ABORT,'invalid SQLite return staging receipt'); END;

CREATE TRIGGER storage_cutover_no_return_update BEFORE UPDATE ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_return_stage)
BEGIN SELECT RAISE(ABORT,'SQLite reverse target is staged'); END;
CREATE TRIGGER storage_cutover_no_return_delete BEFORE DELETE ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_return_stage)
BEGIN SELECT RAISE(ABORT,'SQLite reverse target is staged'); END;
CREATE TRIGGER storage_cutover_no_return_replace BEFORE INSERT ON storage_cutover
WHEN EXISTS (SELECT 1 FROM storage_return_stage)
BEGIN SELECT RAISE(ABORT,'SQLite reverse target is staged'); END;

CREATE TABLE return_event_origins (
    project TEXT NOT NULL REFERENCES projects(id),
    source_cursor INTEGER NOT NULL CHECK (source_cursor>0),
    cursor INTEGER NOT NULL UNIQUE REFERENCES events(cursor),
    PRIMARY KEY (project,source_cursor)
);
