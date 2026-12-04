CREATE TABLE return_postgres_review_receipts (
    project TEXT NOT NULL REFERENCES projects(id),
    principal TEXT NOT NULL,
    request_id TEXT NOT NULL,
    source_tenant TEXT NOT NULL CHECK (source_tenant<>''),
    fingerprint TEXT NOT NULL CHECK (length(fingerprint)=64 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
    body BLOB NOT NULL CHECK (length(body)>0),
    PRIMARY KEY (project,principal,request_id)
);
