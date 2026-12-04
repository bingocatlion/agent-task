CREATE TABLE mantis.task_checkpoint_versions (
  tenant_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  version BIGINT NOT NULL CHECK (version > 0),
  author_id TEXT NOT NULL,
  payload JSONB NOT NULL CHECK (jsonb_typeof(payload)='object'),
  saved_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id,project_id,task_id,version),
  FOREIGN KEY (tenant_id,project_id,task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
  FOREIGN KEY (tenant_id,author_id) REFERENCES mantis.agents(tenant_id,id)
);

INSERT INTO mantis.task_checkpoint_versions(tenant_id,project_id,task_id,version,author_id,payload,saved_at)
SELECT tenant_id,project_id,task_id,1,author_id,payload,saved_at FROM mantis.task_checkpoints;

CREATE FUNCTION mantis.record_task_checkpoint_version() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
  -- The write to task_checkpoints already locks this task's current row.
  INSERT INTO mantis.task_checkpoint_versions(tenant_id,project_id,task_id,version,author_id,payload,saved_at)
  SELECT NEW.tenant_id,NEW.project_id,NEW.task_id,COALESCE(MAX(version),0)+1,NEW.author_id,NEW.payload,NEW.saved_at
  FROM mantis.task_checkpoint_versions
  WHERE tenant_id=NEW.tenant_id AND project_id=NEW.project_id AND task_id=NEW.task_id;
  RETURN NEW;
END;
$$;

CREATE TRIGGER task_checkpoint_history AFTER INSERT OR UPDATE ON mantis.task_checkpoints
FOR EACH ROW EXECUTE FUNCTION mantis.record_task_checkpoint_version();
