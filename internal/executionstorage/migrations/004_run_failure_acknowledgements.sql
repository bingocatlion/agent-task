-- The current episode changes on entry into failed, even on a same-generation
-- retry that fails at the same node. Ordinary Run details and history remain
-- in their original tables.
CREATE TABLE execution_run_failure_episodes (
    run_id TEXT PRIMARY KEY NOT NULL,
    failure_id TEXT UNIQUE NOT NULL,
    execution_generation INTEGER NOT NULL
);

CREATE TABLE execution_run_failure_acknowledgements (
    project_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    failure_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    node_attempt INTEGER NOT NULL,
    rework_count INTEGER NOT NULL,
    actor_id INTEGER NOT NULL,
    execution_generation INTEGER NOT NULL,
    run_revision INTEGER NOT NULL,
    acknowledged_at TEXT NOT NULL,
    PRIMARY KEY (project_id, run_id, failure_id, node_id, node_attempt, rework_count)
);

INSERT INTO execution_run_failure_episodes (run_id, failure_id, execution_generation)
SELECT id, lower(hex(randomblob(16))), COALESCE(execution_generation, 0)
FROM runs WHERE status = 'failed' AND id IS NOT NULL AND id <> '';

CREATE TRIGGER execution_run_failure_episode_insert
AFTER INSERT ON runs
WHEN NEW.status = 'failed' AND NEW.id IS NOT NULL AND NEW.id <> ''
BEGIN
    INSERT INTO execution_run_failure_episodes (run_id, failure_id, execution_generation)
    VALUES (NEW.id, lower(hex(randomblob(16))), COALESCE(NEW.execution_generation, 0))
    ON CONFLICT (run_id) DO UPDATE SET failure_id = excluded.failure_id,
        execution_generation = excluded.execution_generation;
END;

CREATE TRIGGER execution_run_failure_episode_enter
AFTER UPDATE OF status, execution_generation ON runs
WHEN NEW.status = 'failed' AND NEW.id IS NOT NULL AND NEW.id <> '' AND
    (OLD.status IS NOT 'failed' OR COALESCE(OLD.execution_generation, 0) <> COALESCE(NEW.execution_generation, 0))
BEGIN
    INSERT INTO execution_run_failure_episodes (run_id, failure_id, execution_generation)
    VALUES (NEW.id, lower(hex(randomblob(16))), COALESCE(NEW.execution_generation, 0))
    ON CONFLICT (run_id) DO UPDATE SET failure_id = excluded.failure_id,
        execution_generation = excluded.execution_generation;
END;

CREATE TRIGGER execution_run_failure_episode_leave
AFTER UPDATE OF status ON runs
WHEN OLD.status = 'failed' AND NEW.status IS NOT 'failed'
BEGIN
    DELETE FROM execution_run_failure_episodes WHERE run_id = OLD.id;
END;

CREATE TRIGGER execution_run_failure_episode_delete
AFTER DELETE ON runs
WHEN OLD.status = 'failed'
BEGIN
    DELETE FROM execution_run_failure_episodes WHERE run_id = OLD.id;
END;

-- A failed Run can gain or rework a failed node without a lease generation
-- change. Rotate its episode even when the displayed node key sorts earlier.
CREATE TRIGGER execution_run_failure_episode_node_insert
AFTER INSERT ON run_nodes
WHEN NEW.status = 'failed'
BEGIN
    UPDATE execution_run_failure_episodes SET failure_id = lower(hex(randomblob(16)))
    WHERE run_id = NEW.run_id;
END;

CREATE TRIGGER execution_run_failure_episode_node_update
AFTER UPDATE OF status, attempt, payload ON run_nodes
WHEN (OLD.status = 'failed' OR NEW.status = 'failed') AND
    EXISTS (SELECT 1 FROM execution_run_failure_episodes WHERE run_id = NEW.run_id) AND
    (OLD.status IS NOT NEW.status OR COALESCE(OLD.attempt, 0) <> COALESCE(NEW.attempt, 0)
     OR COALESCE(json_extract(CASE WHEN json_valid(OLD.payload) THEN OLD.payload END, '$.reworkCount'), 0) <>
        COALESCE(json_extract(CASE WHEN json_valid(NEW.payload) THEN NEW.payload END, '$.reworkCount'), 0))
BEGIN
    UPDATE execution_run_failure_episodes SET failure_id = lower(hex(randomblob(16)))
    WHERE run_id = NEW.run_id;
END;

CREATE TRIGGER execution_run_failure_episode_node_delete
AFTER DELETE ON run_nodes
WHEN OLD.status = 'failed'
BEGIN
    UPDATE execution_run_failure_episodes SET failure_id = lower(hex(randomblob(16)))
    WHERE run_id = OLD.run_id;
END;
