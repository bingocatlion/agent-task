CREATE TABLE mvp_stages (
 project TEXT NOT NULL REFERENCES projects(id), id TEXT NOT NULL, name TEXT NOT NULL,
 PRIMARY KEY(project,id)
);
CREATE TABLE plan_mvp_stages (
 project TEXT NOT NULL, change_key TEXT NOT NULL, stage_id TEXT NOT NULL,
 PRIMARY KEY(project,change_key),
 FOREIGN KEY(project,change_key) REFERENCES plans(project,change_key),
 FOREIGN KEY(project,stage_id) REFERENCES mvp_stages(project,id)
);
CREATE TABLE task_mvp_stages (
 task_id TEXT PRIMARY KEY REFERENCES tasks(id), project TEXT NOT NULL,
 stage_id TEXT NOT NULL, FOREIGN KEY(project,stage_id) REFERENCES mvp_stages(project,id)
);
CREATE VIEW task_mvp_stage AS
 SELECT t.id task_id,s.id,s.name FROM tasks t
 LEFT JOIN task_mvp_stages x ON x.task_id=t.id AND x.project=t.project
 LEFT JOIN plan_mvp_stages p ON p.project=t.project AND p.change_key=t.change_key
 JOIN mvp_stages s ON s.project=t.project AND s.id=COALESCE(x.stage_id,p.stage_id);
CREATE INDEX mvp_writeback_events ON events(project,task_id) WHERE kind='spec_synced';
CREATE INDEX mvp_review_notes ON task_notes(task_id) WHERE kind='review_approve';
