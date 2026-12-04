ALTER TABLE mantis.cutover_target_stage ADD COLUMN target_id UUID NOT NULL DEFAULT gen_random_uuid();
