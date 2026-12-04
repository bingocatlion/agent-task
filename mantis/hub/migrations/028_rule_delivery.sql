ALTER TABLE rule_file_versions ADD COLUMN delivery TEXT NOT NULL DEFAULT '{}' CHECK (json_type(delivery)='object');
ALTER TABLE project_rule_overrides ADD COLUMN delivery TEXT NOT NULL DEFAULT '{}' CHECK (json_type(delivery)='object');
