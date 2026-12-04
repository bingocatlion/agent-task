CREATE TABLE mantis.cutover_target_stage (
    id INTEGER PRIMARY KEY CHECK (id=1),
    tenant_id TEXT NOT NULL REFERENCES mantis.tenants(id),
    source_cutover_id TEXT NOT NULL CHECK (source_cutover_id<>''),
    source_epoch BIGINT NOT NULL CHECK (source_epoch>1),
    source_sha256 TEXT NOT NULL CHECK (source_sha256~'^[0-9a-f]{64}$'),
    copied JSONB NOT NULL CHECK (jsonb_typeof(copied)='object'),
    deferred JSONB NOT NULL CHECK (jsonb_typeof(deferred)='object'),
    staged_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION mantis.block_staged_cutover_write() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='PostgreSQL target is staged for cutover';
END;
$$;
