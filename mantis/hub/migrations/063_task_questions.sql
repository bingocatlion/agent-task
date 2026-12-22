CREATE TABLE task_questions (
    id TEXT PRIMARY KEY,
    project TEXT NOT NULL REFERENCES projects(id),
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    lease_generation INTEGER NOT NULL CHECK (lease_generation > 0),
    author_id TEXT NOT NULL REFERENCES session_instances(agent_id),
    session_id TEXT NOT NULL,
    recipient_id TEXT NOT NULL CHECK (recipient_id <> author_id),
    body TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    answer TEXT,
    answered_at INTEGER,
    CHECK ((answer IS NULL) = (answered_at IS NULL))
);
CREATE INDEX task_questions_task ON task_questions(project,task_id,id);
CREATE INDEX task_questions_inbox ON task_questions(project,recipient_id,id) WHERE answered_at IS NULL;
