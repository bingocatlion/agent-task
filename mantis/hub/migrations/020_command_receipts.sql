CREATE TABLE command_receipts (
  project TEXT NOT NULL REFERENCES projects(id),
  principal TEXT NOT NULL,
  kind TEXT NOT NULL,
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  credential_fingerprint TEXT NOT NULL,
  body BLOB NOT NULL,
  PRIMARY KEY(project,principal,kind,request_id)
);
