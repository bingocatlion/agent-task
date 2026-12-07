-- SPDX-License-Identifier: GPL-3.0-only
ALTER TABLE mantis.project_events ADD COLUMN expiry_batch TEXT;

CREATE UNIQUE INDEX project_events_expiry_batch ON mantis.project_events(tenant_id,project_id,expiry_batch)
    WHERE expiry_batch IS NOT NULL;
