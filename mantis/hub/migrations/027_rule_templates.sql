ALTER TABLE rule_sets ADD COLUMN default_vars TEXT NOT NULL DEFAULT '{}' CHECK (json_type(default_vars)='object');
ALTER TABLE rule_set_releases ADD COLUMN default_vars TEXT NOT NULL DEFAULT '{}' CHECK (json_type(default_vars)='object');
ALTER TABLE projects ADD COLUMN rule_name TEXT NOT NULL DEFAULT '';
ALTER TABLE projects ADD COLUMN rule_vars TEXT NOT NULL DEFAULT '{}' CHECK (json_type(rule_vars)='object');
ALTER TABLE projects ADD COLUMN rule_vars_revision INTEGER NOT NULL DEFAULT 0 CHECK (rule_vars_revision >= 0);
ALTER TABLE project_rule_overrides ADD COLUMN template_enabled INTEGER NOT NULL DEFAULT 0 CHECK (template_enabled IN (0,1));

CREATE TABLE rule_file_versions_next (
  slug TEXT NOT NULL REFERENCES rule_sets(slug),
  logical_path TEXT NOT NULL,
  target TEXT NOT NULL CHECK (target IN ('all','codex','claude','cursor')),
  applies_to_labels TEXT NOT NULL DEFAULT '[]' CHECK (json_type(applies_to_labels)='array'),
  version INTEGER NOT NULL CHECK (version > 0),
  merge_mode TEXT NOT NULL CHECK (merge_mode IN ('append','replace')),
  body TEXT NOT NULL,
  author TEXT NOT NULL,
  created INTEGER NOT NULL,
  template_enabled INTEGER NOT NULL DEFAULT 0 CHECK (template_enabled IN (0,1)),
  PRIMARY KEY (slug, logical_path, target, applies_to_labels, version)
);

CREATE TABLE rule_set_release_files_next (
  slug TEXT NOT NULL,
  release INTEGER NOT NULL,
  logical_path TEXT NOT NULL,
  target TEXT NOT NULL,
  applies_to_labels TEXT NOT NULL DEFAULT '[]' CHECK (json_type(applies_to_labels)='array'),
  version INTEGER NOT NULL,
  PRIMARY KEY (slug, release, logical_path, target, applies_to_labels),
  FOREIGN KEY (slug, release) REFERENCES rule_set_releases(slug, release),
  FOREIGN KEY (slug, logical_path, target, applies_to_labels, version)
    REFERENCES rule_file_versions_next(slug, logical_path, target, applies_to_labels, version)
);

INSERT INTO rule_file_versions_next(slug,logical_path,target,version,merge_mode,body,author,created)
  SELECT slug,logical_path,target,version,merge_mode,body,author,created FROM rule_file_versions;
INSERT INTO rule_set_release_files_next(slug,release,logical_path,target,version)
  SELECT slug,release,logical_path,target,version FROM rule_set_release_files;

DROP TABLE rule_set_release_files;
DROP TABLE rule_file_versions;
ALTER TABLE rule_file_versions_next RENAME TO rule_file_versions;
ALTER TABLE rule_set_release_files_next RENAME TO rule_set_release_files;
