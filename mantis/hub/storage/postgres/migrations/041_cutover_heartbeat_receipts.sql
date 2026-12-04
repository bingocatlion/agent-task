ALTER TABLE mantis.cutover_task_receipts
    DROP CONSTRAINT cutover_task_receipts_kind_check,
    ADD CONSTRAINT cutover_task_receipts_kind_check CHECK (kind IN (
        'create-tasks','edit-task','reorder-task','dependency_added','dependency_removed','release-task',
        'add-task-note','save-checkpoint','heartbeat-task'
    ));
