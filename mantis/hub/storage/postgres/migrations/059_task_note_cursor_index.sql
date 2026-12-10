-- SPDX-License-Identifier: GPL-3.0-only
CREATE INDEX CONCURRENTLY task_notes_task_cursor
ON mantis.task_notes (tenant_id, project_id, task_id, event_cursor);
