CREATE TABLE memory_search_clock (
  project TEXT PRIMARY KEY REFERENCES projects(id),
  generation INTEGER NOT NULL CHECK(generation>0)
);

CREATE TABLE memory_search_outbox (
  project TEXT NOT NULL REFERENCES projects(id),
  coordinate TEXT NOT NULL,
  generation INTEGER NOT NULL CHECK(generation>0),
  PRIMARY KEY(project,coordinate)
);
CREATE INDEX memory_search_outbox_progress ON memory_search_outbox(project,generation);

CREATE TRIGGER memory_search_on_save AFTER INSERT ON memories WHEN NEW.scope IN ('project','task')
BEGIN
  INSERT INTO memory_search_clock VALUES(NEW.project,1)
    ON CONFLICT(project) DO UPDATE SET generation=generation+1;
  INSERT INTO memory_search_outbox VALUES(NEW.project,json_array(NEW.task_id,NEW.scope,NEW.owner,NEW.key),
    (SELECT generation FROM memory_search_clock WHERE project=NEW.project))
    ON CONFLICT(project,coordinate) DO UPDATE SET generation=excluded.generation;
END;

CREATE TRIGGER memory_search_on_retire AFTER INSERT ON memory_tombstones WHEN NEW.scope IN ('project','task')
BEGIN
  INSERT INTO memory_search_clock VALUES(NEW.project,1)
    ON CONFLICT(project) DO UPDATE SET generation=generation+1;
  INSERT INTO memory_search_outbox VALUES(NEW.project,json_array(NEW.task_id,NEW.scope,NEW.owner,NEW.key),
    (SELECT generation FROM memory_search_clock WHERE project=NEW.project))
    ON CONFLICT(project,coordinate) DO UPDATE SET generation=excluded.generation;
END;

CREATE TRIGGER memory_search_on_retire_again AFTER UPDATE OF through_version ON memory_tombstones
WHEN NEW.scope IN ('project','task') AND NEW.through_version!=OLD.through_version
BEGIN
  INSERT INTO memory_search_clock VALUES(NEW.project,1)
    ON CONFLICT(project) DO UPDATE SET generation=generation+1;
  INSERT INTO memory_search_outbox VALUES(NEW.project,json_array(NEW.task_id,NEW.scope,NEW.owner,NEW.key),
    (SELECT generation FROM memory_search_clock WHERE project=NEW.project))
    ON CONFLICT(project,coordinate) DO UPDATE SET generation=excluded.generation;
END;
