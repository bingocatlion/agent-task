CREATE TABLE rule_catalog_receipts (
    slug TEXT NOT NULL REFERENCES rule_sets(slug),
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('rule-set-create', 'rule-draft-write')),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    body BLOB NOT NULL,
    PRIMARY KEY (slug, principal_id, kind, request_id)
);
