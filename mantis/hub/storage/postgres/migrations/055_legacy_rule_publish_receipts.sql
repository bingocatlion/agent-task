CREATE TABLE mantis.legacy_rule_publish_receipts (
    tenant_id TEXT NOT NULL REFERENCES mantis.tenants(id),
    slug TEXT NOT NULL,
    principal_id TEXT NOT NULL CONSTRAINT legacy_rule_receipts_owner CHECK (principal_id = '@owner'),
    kind TEXT NOT NULL CONSTRAINT legacy_rule_receipts_kind CHECK (kind = 'legacy-rule-publish'),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    body BYTEA NOT NULL,
    PRIMARY KEY (tenant_id, slug, principal_id, kind, request_id)
);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'mantis.rules'::regclass AND tgname = 'mantis_staged_write_fence' AND NOT tgisinternal
    ) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.legacy_rule_publish_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$$;
