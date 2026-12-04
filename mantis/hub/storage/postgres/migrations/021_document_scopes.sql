ALTER TABLE mantis.plan_documents
    DROP CONSTRAINT plan_documents_pkey,
    DROP CONSTRAINT plan_documents_tenant_id_project_id_change_key_fkey,
    ADD COLUMN task_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN content_domain TEXT NOT NULL DEFAULT 'plan-document',
    ADD COLUMN plan_change_key TEXT GENERATED ALWAYS AS (CASE WHEN task_id='' THEN NULLIF(change_key,'') END) STORED,
    ADD COLUMN bound_task_id TEXT GENERATED ALWAYS AS (NULLIF(task_id,'')) STORED,
    ADD CONSTRAINT plan_documents_pkey PRIMARY KEY (tenant_id,project_id,change_key,task_id,name,version),
    ADD CONSTRAINT documents_project_fk FOREIGN KEY (tenant_id,project_id) REFERENCES mantis.projects(tenant_id,id),
    ADD CONSTRAINT documents_change_fk FOREIGN KEY (tenant_id,project_id,plan_change_key) REFERENCES mantis.plans(tenant_id,project_id,change_key),
    ADD CONSTRAINT documents_task_fk FOREIGN KEY (tenant_id,project_id,bound_task_id) REFERENCES mantis.tasks(tenant_id,project_id,id),
    ADD CONSTRAINT documents_content_domain_check CHECK (content_domain='document' OR (content_domain='plan-document' AND task_id='' AND change_key<>''));
