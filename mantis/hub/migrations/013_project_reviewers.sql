ALTER TABLE agents ADD COLUMN reviewer BOOLEAN NOT NULL DEFAULT FALSE
  CHECK (reviewer IN (0,1) AND (reviewer=0 OR scope='read'));
