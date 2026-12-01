-- Update display values owned by the starter catalog. Custom project names,
-- project workflow copies and historical run snapshots are left intact.
SET NAMES utf8mb4;
START TRANSACTION;

UPDATE projects
SET name = 'Mantis 体验项目',
    payload = JSON_SET(payload, '$.name', 'Mantis 体验项目')
WHERE id = 'welcome'
  AND BINARY name = 'LoopForge 体验项目'
  AND BINARY JSON_UNQUOTE(JSON_EXTRACT(payload, '$.name')) = 'LoopForge 体验项目';

UPDATE generic_templates
SET payload = JSON_SET(payload, '$.Workflow.owner', 'Mantis')
WHERE id IN ('generic-backend-delivery', 'generic-frontend-delivery', 'issue-fix-production', 'generic-product-delivery')
  AND BINARY JSON_UNQUOTE(JSON_EXTRACT(payload, '$.Workflow.owner')) = 'LoopForge';

UPDATE workflows
SET payload = JSON_SET(payload, '$.nodes[0].script',
    REPLACE(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.nodes[0].script')), '# LoopForge 本地验收', '# Mantis 本地验收'))
WHERE id = 'welcome-workflow'
  AND BINARY JSON_UNQUOTE(JSON_EXTRACT(payload, '$.nodes[0].id')) = 'prepare'
  AND BINARY JSON_UNQUOTE(JSON_EXTRACT(payload, '$.nodes[0].script')) LIKE '%printf ''# LoopForge 本地验收%';

COMMIT;
