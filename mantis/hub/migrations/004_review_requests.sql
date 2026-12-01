CREATE TABLE review_requests (
  project TEXT NOT NULL REFERENCES projects(id),
  actor TEXT NOT NULL,
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  response TEXT NOT NULL,
  PRIMARY KEY (project, actor, request_id)
);
