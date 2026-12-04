CREATE TABLE task_snapshot_versions (
    task_id TEXT NOT NULL REFERENCES tasks(id),
    version INTEGER NOT NULL CHECK (version > 0),
    author TEXT NOT NULL,
    payload TEXT NOT NULL,
    updated INTEGER NOT NULL,
    PRIMARY KEY (task_id, version)
);

INSERT INTO task_snapshot_versions (task_id, version, author, payload, updated)
    SELECT task_id, 1, author, payload, updated FROM snapshots;
