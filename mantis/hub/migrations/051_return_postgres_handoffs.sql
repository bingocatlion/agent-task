ALTER TABLE return_postgres_claim_receipts RENAME TO return_postgres_claim_receipts_v50;

CREATE TABLE return_postgres_claim_receipts (
    project TEXT NOT NULL REFERENCES projects(id),
    principal TEXT NOT NULL REFERENCES agents(id),
    kind TEXT NOT NULL CHECK (kind IN ('claim-task','claim-next','handoff-next')),
    request_id TEXT NOT NULL,
    source_tenant TEXT NOT NULL CHECK (source_tenant<>''),
    fingerprint TEXT NOT NULL CHECK (length(fingerprint)=64 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
    credential_fingerprint TEXT NOT NULL CHECK (length(credential_fingerprint)=64 AND credential_fingerprint NOT GLOB '*[^0-9a-f]*'),
    body BLOB NOT NULL CHECK (length(body)>=32),
    PRIMARY KEY (project,principal,kind,request_id)
);

INSERT INTO return_postgres_claim_receipts SELECT * FROM return_postgres_claim_receipts_v50;
DROP TABLE return_postgres_claim_receipts_v50;

CREATE TABLE return_postgres_handoff_receipts (
    project TEXT NOT NULL REFERENCES projects(id),
    principal TEXT NOT NULL REFERENCES agents(id),
    request_id TEXT NOT NULL,
    source_tenant TEXT NOT NULL CHECK (source_tenant<>''),
    fingerprint TEXT NOT NULL CHECK (length(fingerprint)=64 AND fingerprint NOT GLOB '*[^0-9a-f]*'),
    body BLOB NOT NULL CHECK (length(body)>0),
    PRIMARY KEY (project,principal,request_id)
);
