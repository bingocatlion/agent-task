CREATE TABLE storage_return_activation (
    id INTEGER PRIMARY KEY CHECK (id=1) REFERENCES storage_cutover(id),
    receipt TEXT NOT NULL CHECK (json_valid(receipt) AND json_type(receipt)='object'),
    owner_proof TEXT NOT NULL CHECK (length(owner_proof)=64 AND owner_proof NOT GLOB '*[^0-9a-f]*')
);

CREATE TRIGGER storage_return_activation_requires_stage BEFORE INSERT ON storage_return_activation
WHEN EXISTS (SELECT 1 FROM storage_return_activation) OR NOT EXISTS (
    SELECT 1 FROM storage_return_stage WHERE id=NEW.id AND owner_proof=NEW.owner_proof
      AND json_extract(receipt,'$.target_id')=json_extract(NEW.receipt,'$.stage.target_id')
      AND json_extract(receipt,'$.target_sha256')=json_extract(NEW.receipt,'$.seal.target_sha256')
)
BEGIN SELECT RAISE(ABORT,'invalid SQLite return activation receipt'); END;

CREATE TRIGGER storage_return_activation_no_update BEFORE UPDATE ON storage_return_activation
BEGIN SELECT RAISE(ABORT,'SQLite return activation receipt is immutable'); END;
CREATE TRIGGER storage_return_activation_no_delete BEFORE DELETE ON storage_return_activation
BEGIN SELECT RAISE(ABORT,'SQLite return activation receipt is immutable'); END;
