const fs = require('fs');
const admin = db.getSiblingDB('admin');
const auth = admin.auth('fixture-admin', JSON.parse(fs.readFileSync('/fixture-seeds/users.json', 'utf8')).admin);
if (!auth || auth.ok === 0) quit(21);
const hello = admin.runCommand({hello: 1});
const status = admin.runCommand({serverStatus: 1});
if (hello.ok !== 1 || status.ok !== 1 || status.version !== '8.0.32') quit(22);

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
for (const [name, path] of Object.entries(fields)) {
    const value = path.reduce((parent, field) => parent?.[field], status);
    if (value !== undefined && /^\d+$/.test(String(value))) counters[name] = String(value);
}
const dates = {};
for (const field of ['lastWriteDate', 'majorityWriteDate']) {
    const value = hello.lastWrite?.[field]?.getTime?.();
    if (Number.isSafeInteger(value)) dates[field] = value;
}
print(JSON.stringify({
    primary: hello.isWritablePrimary === true,
    secondary: hello.secondary === true,
    server_unix_ms: status.localTime.getTime(),
    uptime_ms: Number(status.uptimeMillis),
    dates,
    counters,
}));
