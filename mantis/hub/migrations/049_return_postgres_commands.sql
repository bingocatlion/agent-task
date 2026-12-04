CREATE TABLE return_postgres_command_receipts (
    project TEXT NOT NULL REFERENCES projects(id),
    principal TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('review-task','create-task')),
    request_id TEXT NOT NULL,
    source_tenant TEXT NOT NULL CHECK (source_tenant<>''),
    fingerprint TEXT NOT NULL CHECK (length(fingerprint)=64 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
    body BLOB NOT NULL CHECK (length(body)>0),
    PRIMARY KEY (project,principal,kind,request_id)
);

INSERT INTO return_postgres_command_receipts(project,principal,kind,request_id,source_tenant,fingerprint,body)
SELECT project,principal,'review-task',request_id,source_tenant,fingerprint,body FROM return_postgres_review_receipts;
DROP TABLE return_postgres_review_receipts;
