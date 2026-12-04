CREATE TABLE rule_sets (
  slug TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  is_global INTEGER NOT NULL CHECK (is_global IN (0, 1)),
  author TEXT NOT NULL,
  created INTEGER NOT NULL
);

CREATE TABLE rule_file_versions (
  slug TEXT NOT NULL REFERENCES rule_sets(slug),
  logical_path TEXT NOT NULL,
  target TEXT NOT NULL CHECK (target IN ('all','codex','claude','cursor')),
  version INTEGER NOT NULL CHECK (version > 0),
  merge_mode TEXT NOT NULL CHECK (merge_mode IN ('append','replace')),
  body TEXT NOT NULL,
  author TEXT NOT NULL,
  created INTEGER NOT NULL,
  PRIMARY KEY (slug, logical_path, target, version)
);

CREATE TABLE rule_set_releases (
  slug TEXT NOT NULL REFERENCES rule_sets(slug),
  release INTEGER NOT NULL CHECK (release > 0),
  request_id TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  notes TEXT NOT NULL,
  author TEXT NOT NULL,
  created INTEGER NOT NULL,
  PRIMARY KEY (slug, release),
  UNIQUE (slug, request_id)
);

CREATE TABLE rule_set_release_files (
  slug TEXT NOT NULL,
  release INTEGER NOT NULL,
  logical_path TEXT NOT NULL,
  target TEXT NOT NULL,
  version INTEGER NOT NULL,
  PRIMARY KEY (slug, release, logical_path, target),
  FOREIGN KEY (slug, release) REFERENCES rule_set_releases(slug, release),
  FOREIGN KEY (slug, logical_path, target, version) REFERENCES rule_file_versions(slug, logical_path, target, version)
);

CREATE TABLE project_rule_sets (
  project TEXT NOT NULL REFERENCES projects(id),
  repository_id TEXT NOT NULL DEFAULT '',
  slug TEXT NOT NULL REFERENCES rule_sets(slug),
  pinned_release INTEGER,
  priority INTEGER NOT NULL,
  PRIMARY KEY (project, repository_id, slug),
  FOREIGN KEY (slug, pinned_release) REFERENCES rule_set_releases(slug, release)
);
CREATE INDEX project_rule_sets_following ON project_rule_sets(slug, project) WHERE pinned_release IS NULL;

CREATE TABLE project_rule_overrides (
  project TEXT NOT NULL REFERENCES projects(id),
  repository_id TEXT NOT NULL DEFAULT '',
  logical_path TEXT NOT NULL,
  target TEXT NOT NULL CHECK (target IN ('all','codex','claude','cursor')),
  version INTEGER NOT NULL CHECK (version > 0),
  merge_mode TEXT NOT NULL CHECK (merge_mode IN ('append','replace','remove')),
  body TEXT NOT NULL,
  author TEXT NOT NULL,
  updated INTEGER NOT NULL,
  PRIMARY KEY (project, repository_id, logical_path, target)
);
