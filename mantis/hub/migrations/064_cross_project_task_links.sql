CREATE UNIQUE INDEX tasks_project_id_key ON tasks(project,id);

CREATE TABLE task_links (
    id TEXT PRIMARY KEY,
    source_project TEXT NOT NULL,
    source_task_id TEXT NOT NULL,
    target_project TEXT NOT NULL,
    target_task_id TEXT NOT NULL,
    relation TEXT NOT NULL CHECK (relation = 'related'),
    created_by TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision IN (1,2)),
    deleted_at INTEGER,
    deleted_by TEXT,
    CONSTRAINT task_links_source_fk FOREIGN KEY (source_project,source_task_id) REFERENCES tasks(project,id) ON DELETE CASCADE,
    CONSTRAINT task_links_target_fk FOREIGN KEY (target_project,target_task_id) REFERENCES tasks(project,id) ON DELETE CASCADE,
    CHECK (source_project <> target_project),
    CHECK ((revision = 1 AND deleted_at IS NULL AND deleted_by IS NULL)
        OR (revision = 2 AND deleted_at IS NOT NULL AND deleted_by IS NOT NULL))
);
CREATE UNIQUE INDEX task_links_active_pair ON task_links(min(source_task_id,target_task_id),max(source_task_id,target_task_id),relation)
    WHERE deleted_at IS NULL;
CREATE INDEX task_links_source_activity ON task_links(source_project,created_at DESC,id DESC) WHERE deleted_at IS NULL;
CREATE INDEX task_links_target_activity ON task_links(target_project,created_at DESC,id DESC) WHERE deleted_at IS NULL;
