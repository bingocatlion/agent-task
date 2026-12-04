CREATE TABLE runner_dispatch_outbox (
  project TEXT NOT NULL,
  request_id TEXT NOT NULL,
  platform_url TEXT NOT NULL,
  claim_id TEXT NOT NULL DEFAULT '',
  claim_until INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(project, request_id),
  FOREIGN KEY(project, request_id) REFERENCES dispatches(project, request_id)
);

CREATE INDEX runner_dispatch_outbox_available ON runner_dispatch_outbox(platform_url, claim_until);

INSERT INTO runner_dispatch_outbox(project, request_id, platform_url)
SELECT project, request_id, json_extract(target_snapshot, '$.base_url')
FROM dispatches
WHERE dispatch_key GLOB 'd1_*' AND status IN ('submitting','unresolved','running');
