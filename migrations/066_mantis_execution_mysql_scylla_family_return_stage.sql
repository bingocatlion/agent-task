-- Dedicated offline MySQL candidate only. Ordinary execution remains closed
-- while this relation exists. Position 0 is the stage receipt, -1 is the
-- abort receipt, and positive positions hold exact native archive chunks.
CREATE TABLE execution_scylladb_family_return_stage (
    `position` BIGINT NOT NULL PRIMARY KEY,
    payload LONGBLOB NOT NULL
) ENGINE=InnoDB;
