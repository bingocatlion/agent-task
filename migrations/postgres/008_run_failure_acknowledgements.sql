-- SPDX-License-Identifier: GPL-3.0-only
CREATE TABLE mantis_execution.execution_run_failure_episodes (
    run_id text PRIMARY KEY,
    failure_id text UNIQUE CHECK (failure_id ~ '^[0-9a-f]{32}$'),
    execution_generation bigint NOT NULL
);

-- Keep the audit evidence when the original Run or actor is removed.
CREATE TABLE mantis_execution.execution_run_failure_acknowledgements (
    project_id text NOT NULL CHECK (project_id <> ''),
    run_id text NOT NULL CHECK (run_id <> ''),
    failure_id text NOT NULL CHECK (failure_id ~ '^[0-9a-f]{32}$'),
    node_id text NOT NULL,
    node_attempt bigint NOT NULL CHECK (node_attempt >= 0),
    rework_count bigint NOT NULL CHECK (rework_count >= 0),
    actor_id bigint NOT NULL CHECK (actor_id > 0),
    execution_generation bigint NOT NULL CHECK (execution_generation >= 0),
    run_revision bigint NOT NULL CHECK (run_revision >= 0),
    acknowledged_at timestamptz NOT NULL,
    PRIMARY KEY (project_id, run_id, failure_id, node_id, node_attempt, rework_count),
    CHECK (node_id <> '' OR (node_attempt = 0 AND rework_count = 0))
);

REVOKE ALL ON mantis_execution.execution_run_failure_episodes,
    mantis_execution.execution_run_failure_acknowledgements FROM PUBLIC;

CREATE FUNCTION mantis_execution.execution_record_run_failure_episode() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM mantis_execution.execution_run_failure_episodes WHERE run_id = OLD.id;
    ELSE
        INSERT INTO mantis_execution.execution_run_failure_episodes (run_id, failure_id, execution_generation)
        VALUES (NEW.id, CASE WHEN NEW.status = 'failed' THEN replace(gen_random_uuid()::text, '-', '') END,
            COALESCE(NEW.execution_generation, 0))
        ON CONFLICT (run_id) DO UPDATE SET failure_id = EXCLUDED.failure_id,
            execution_generation = EXCLUDED.execution_generation;
    END IF;
    RETURN NULL;
END
$body$;

CREATE FUNCTION mantis_execution.execution_record_failed_node_change() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $body$
DECLARE
    changed_runs text[];
BEGIN
    IF TG_OP = 'INSERT' THEN
        changed_runs := ARRAY[NEW.run_id];
    ELSIF TG_OP = 'DELETE' THEN
        changed_runs := ARRAY[OLD.run_id];
    ELSE
        changed_runs := ARRAY[CASE WHEN OLD.status = 'failed' THEN OLD.run_id END,
                              CASE WHEN NEW.status = 'failed' THEN NEW.run_id END];
    END IF;
    -- A NULL marker coordinates with a Run entering failure concurrently,
    -- including the first failed node when no marker has committed yet.
    INSERT INTO mantis_execution.execution_run_failure_episodes AS current_episode (run_id, failure_id, execution_generation)
    SELECT DISTINCT id, NULL, 0 FROM unnest(changed_runs) AS ids(id) WHERE id IS NOT NULL ORDER BY id
    ON CONFLICT (run_id) DO UPDATE
    SET failure_id = CASE WHEN current_episode.failure_id IS NOT NULL THEN replace(gen_random_uuid()::text, '-', '') END;
    RETURN NULL;
END
$body$;

-- Lock just the episode without giving the runtime UPDATE on its table.
CREATE FUNCTION mantis_execution.execution_lock_run_failure_episode(p_run_id text)
RETURNS TABLE (id text, generation bigint)
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT failure_id, execution_generation
    FROM mantis_execution.execution_run_failure_episodes
    WHERE run_id = p_run_id
    FOR SHARE
$body$;

REVOKE ALL ON FUNCTION mantis_execution.execution_record_run_failure_episode(),
    mantis_execution.execution_record_failed_node_change(),
    mantis_execution.execution_lock_run_failure_episode(text) FROM PUBLIC;

CREATE TRIGGER execution_failure_run_insert AFTER INSERT ON mantis_execution.runs FOR EACH ROW
WHEN (NEW.status = 'failed') EXECUTE FUNCTION mantis_execution.execution_record_run_failure_episode();
CREATE TRIGGER execution_failure_run_update AFTER UPDATE OF status, execution_generation ON mantis_execution.runs FOR EACH ROW
WHEN ((OLD.status = 'failed' OR NEW.status = 'failed') AND (OLD.status IS DISTINCT FROM NEW.status
    OR COALESCE(OLD.execution_generation, 0) IS DISTINCT FROM COALESCE(NEW.execution_generation, 0)))
EXECUTE FUNCTION mantis_execution.execution_record_run_failure_episode();
CREATE TRIGGER execution_failure_run_delete AFTER DELETE ON mantis_execution.runs FOR EACH ROW
EXECUTE FUNCTION mantis_execution.execution_record_run_failure_episode();

CREATE TRIGGER execution_failure_node_insert AFTER INSERT ON mantis_execution.run_nodes FOR EACH ROW
WHEN (NEW.status = 'failed') EXECUTE FUNCTION mantis_execution.execution_record_failed_node_change();
CREATE TRIGGER execution_failure_node_update AFTER UPDATE OF run_id, node_id, status, attempt, payload ON mantis_execution.run_nodes FOR EACH ROW
WHEN ((OLD.status = 'failed' OR NEW.status = 'failed') AND
    (OLD.run_id IS DISTINCT FROM NEW.run_id OR OLD.node_id IS DISTINCT FROM NEW.node_id
     OR OLD.status IS DISTINCT FROM NEW.status OR COALESCE(OLD.attempt, 0) IS DISTINCT FROM COALESCE(NEW.attempt, 0)
     OR COALESCE(NULLIF(OLD.payload -> 'reworkCount', 'null'::jsonb), '0'::jsonb)
        IS DISTINCT FROM COALESCE(NULLIF(NEW.payload -> 'reworkCount', 'null'::jsonb), '0'::jsonb)))
EXECUTE FUNCTION mantis_execution.execution_record_failed_node_change();
CREATE TRIGGER execution_failure_node_delete AFTER DELETE ON mantis_execution.run_nodes FOR EACH ROW
WHEN (OLD.status = 'failed') EXECUTE FUNCTION mantis_execution.execution_record_failed_node_change();

INSERT INTO mantis_execution.execution_run_failure_episodes (run_id, failure_id, execution_generation)
SELECT id, replace(gen_random_uuid()::text, '-', ''), COALESCE(execution_generation, 0)
FROM mantis_execution.runs WHERE status = 'failed';
