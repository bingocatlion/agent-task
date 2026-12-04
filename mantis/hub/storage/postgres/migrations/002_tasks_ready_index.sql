CREATE INDEX CONCURRENTLY tasks_ready_order
ON mantis.tasks (tenant_id, project_id, priority DESC, position, id)
WHERE status='todo' AND NOT human_only;
