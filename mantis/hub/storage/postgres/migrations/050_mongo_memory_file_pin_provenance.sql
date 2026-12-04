ALTER TABLE mantis.memory_file_pins
    ADD COLUMN pinned_by TEXT,
    ADD COLUMN pinned_at TIMESTAMPTZ,
    ADD CONSTRAINT memory_file_pins_source_provenance CHECK (
        (pinned_by IS NULL AND pinned_at IS NULL)
        OR (pinned_by IS NOT NULL AND pinned_at IS NOT NULL AND isfinite(pinned_at))
    ),
    ADD CONSTRAINT memory_file_pins_source_actor_fk FOREIGN KEY (tenant_id,pinned_by) REFERENCES mantis.agents(tenant_id,id);
