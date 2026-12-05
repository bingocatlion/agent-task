CREATE TABLE mantis.rule_catalog_receipts (
    tenant_id TEXT NOT NULL,
    slug TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CONSTRAINT rule_catalog_receipts_kind CHECK (kind IN ('rule-set-create', 'rule-draft-write')),
    request_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    body BYTEA NOT NULL,
    PRIMARY KEY (tenant_id, slug, principal_id, kind, request_id),
    CONSTRAINT rule_catalog_receipts_set_fk FOREIGN KEY (tenant_id, slug) REFERENCES mantis.rule_sets(tenant_id, slug)
);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'mantis.rule_sets'::regclass AND tgname = 'mantis_staged_write_fence' AND NOT tgisinternal
    ) THEN
        CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
            ON mantis.rule_catalog_receipts FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write();
    END IF;
END
$$;
