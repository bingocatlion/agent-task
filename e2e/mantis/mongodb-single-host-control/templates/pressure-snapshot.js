let snapshotStage = 'script_initialization';
try {
    const fs = require('fs');
    const admin = db.getSiblingDB('admin');
    snapshotStage = 'database_authentication';
    const auth = admin.auth('fixture-admin', JSON.parse(fs.readFileSync('/fixture-seeds/users.json', 'utf8')).admin);
    if (!auth || auth.ok === 0) quit(21);
    snapshotStage = 'database_server_status';
    const hello = admin.runCommand({hello: 1});
    const status = admin.runCommand({serverStatus: 1});
    if (hello.ok !== 1 || status.ok !== 1 || status.version !== '8.0.32') quit(22);

    snapshotStage = 'counter_encoding';
    const fields = {
        transactions_committed: ['transactions', 'totalCommitted'],
        transactions_aborted: ['transactions', 'totalAborted'],
        commit_commands: ['metrics', 'commands', 'commitTransaction', 'total'],
        commit_failures: ['metrics', 'commands', 'commitTransaction', 'failed'],
        write_conflicts: ['metrics', 'operation', 'writeConflicts'],
        flow_control_acquire_us: ['flowControl', 'timeAcquiringMicros'],
        read_ops: ['opLatencies', 'reads', 'ops'],
        read_latency_us: ['opLatencies', 'reads', 'latency'],
        transaction_ops: ['opLatencies', 'transactions', 'ops'],
        transaction_latency_us: ['opLatencies', 'transactions', 'latency'],
        repl_apply_batches: ['metrics', 'repl', 'apply', 'batches', 'num'],
        repl_apply_batch_ms: ['metrics', 'repl', 'apply', 'batches', 'totalMillis'],
        wt_log_sync_ops: ['wiredTiger', 'log', 'log sync operations'],
        wt_log_sync_us: ['wiredTiger', 'log', 'log sync time duration (usecs)'],
        wt_cache_application_read_us: ['wiredTiger', 'cache', 'application threads page read from disk to cache time (usecs)'],
        wt_cache_application_write_us: ['wiredTiger', 'cache', 'application threads page write from cache to disk time (usecs)'],
        wt_checkpoint_ms: ['wiredTiger', 'transaction', 'transaction checkpoint total time (msecs)'],
    };
    const counters = {};
    for (const name of Object.keys(fields)) {
        let current = status;
        for (const key of fields[name]) {
            if (current === null || current === undefined) break;
            current = current[key];
        }
        let decimal;
        if (typeof current === 'number' && Number.isSafeInteger(current) && current >= 0) {
            decimal = String(current);
        } else if (typeof current === 'bigint' && current >= 0n) {
            decimal = current.toString();
        } else if (current && current._bsontype === 'Long') {
            decimal = current.toString();
        }
        if (decimal !== undefined && /^[0-9]+$/.test(decimal)) counters[name] = decimal;
    }
    snapshotStage = 'replication_date_encoding';
    const dates = {};
    const lastWrite = hello.lastWrite;
    if (lastWrite) {
        for (const field of ['lastWriteDate', 'majorityWriteDate']) {
            const date = lastWrite[field];
            if (date && typeof date.getTime === 'function') {
                const millis = date.getTime();
                if (Number.isSafeInteger(millis)) dates[field] = millis;
            }
        }
    }
    snapshotStage = 'snapshot_output';
    print(JSON.stringify({
        primary: hello.isWritablePrimary === true,
        secondary: hello.secondary === true,
        server_unix_ms: status.localTime.getTime(),
        uptime_ms: Number(status.uptimeMillis),
        dates,
        counters,
    }));
} catch (error) {
    const reason = [13, 18, 70, 91, 11600, 11602, 13435, 13436, 189].includes(error?.code)
        ? error.code : null;
    print(JSON.stringify({failed_stage: snapshotStage, known_mongo_error: reason}));
    quit(23);
}
