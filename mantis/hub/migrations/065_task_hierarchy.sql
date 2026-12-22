CREATE TABLE task_hierarchy (
    project TEXT NOT NULL,
    child_task_id TEXT NOT NULL,
    parent_task_id TEXT NOT NULL CHECK (child_task_id <> parent_task_id),
    PRIMARY KEY (project,child_task_id),
    FOREIGN KEY (project,child_task_id) REFERENCES tasks(project,id) ON DELETE CASCADE,
    FOREIGN KEY (project,parent_task_id) REFERENCES tasks(project,id) ON DELETE CASCADE
);
CREATE INDEX task_hierarchy_parent ON task_hierarchy(project,parent_task_id,child_task_id);

CREATE TRIGGER task_hierarchy_reject_cycle BEFORE INSERT ON task_hierarchy
WHEN EXISTS (
    WITH RECURSIVE ancestors(id) AS (
        SELECT NEW.parent_task_id
        UNION
        SELECT h.parent_task_id FROM task_hierarchy h
        JOIN ancestors a ON h.child_task_id=a.id
        WHERE h.project=NEW.project
    )
    SELECT 1 FROM ancestors WHERE id=NEW.child_task_id
)
BEGIN
    SELECT RAISE(ABORT,'task hierarchy cycle');
END;

CREATE TRIGGER task_hierarchy_immutable BEFORE UPDATE ON task_hierarchy
BEGIN
    SELECT RAISE(ABORT,'task hierarchy cannot be changed in place');
END;
