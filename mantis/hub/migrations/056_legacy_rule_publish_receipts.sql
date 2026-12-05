CREATE TABLE legacy_rule_publish_receipts (
    slug TEXT NOT NULL,
    principal_id TEXT NOT NULL CHECK (principal_id = '@owner'),
    kind TEXT NOT NULL CHECK (kind = 'legacy-rule-publish'),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    body BLOB NOT NULL,
    PRIMARY KEY (slug, principal_id, kind, request_id)
);
