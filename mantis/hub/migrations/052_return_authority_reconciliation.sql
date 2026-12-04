ALTER TABLE storage_return_stage ADD COLUMN owner_proof TEXT NOT NULL DEFAULT ''
    CHECK (owner_proof='' OR (length(owner_proof)=64 AND owner_proof NOT GLOB '*[^0-9a-f]*'));
ALTER TABLE storage_return_stage ADD COLUMN source_key_ledger_sha256 TEXT NOT NULL DEFAULT ''
    CHECK (source_key_ledger_sha256='' OR (length(source_key_ledger_sha256)=64 AND source_key_ledger_sha256 NOT GLOB '*[^0-9a-f]*'));
