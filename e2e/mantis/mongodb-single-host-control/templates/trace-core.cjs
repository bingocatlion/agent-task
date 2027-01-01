const DB = 'mantis_execution';
const RUNNERS = 'execution_runners';
const RUNS = 'execution_run_snapshots';
const COMMANDS = 'execution_dispatch_commands';
const ROLES = {
    'runner-trace-writer': 'writer',
    'runner-trace-worker': 'worker',
    'runner-trace-api': 'api',
};
const FAMILIES = ['heartbeat', 'dispatch_fence', 'worker_claim', 'queue_fence',
    'worker_fence_unresolved', 'status_revoke', 'mutable_runner', 'unclassified'];
const R = DB + '.' + RUNNERS;
const S = DB + '.' + RUNS;
const C = DB + '.' + COMMANDS;
const MAX_ROWS = 6000;
const first = array => ({$arrayElemAt: [{$cond: [{$isArray: array}, array, []]}, 0]});
const object = input => ({$cond: [{$eq: [{$type: input}, 'object']}, input, {}]});
const field = (input, name) => ({$getField: {input: object(input), field: {$literal: name}}});
const present = (input, name) => ({$ne: [{$type: field(input, name)}, 'missing']});
const any = (...items) => ({$or: items});
const all = (...items) => ({$and: items});
const eq = (left, right) => ({$eq: [left, right]});
const coalesce = (...items) => ({$ifNull: items});
const from = (kind, condition) => ({case: condition, then: kind});
const choose = (branches, other = 'unclassified') => ({$switch: {branches, default: other}});
const inc = update => field(update, '$inc');
const set = update => coalesce(field(update, '$set'), field(first(update), '$set'), {});

function profileFilter() {
    return {
        $or: [
            {ns: R, op: 'update'},
            {'command.findAndModify': RUNNERS},
            {'command.update': RUNNERS},
            {appName: 'runner-trace-worker', $or: [
                {ns: S, op: 'update'}, {'command.findAndModify': RUNS}, {'command.update': RUNS}]},
            {ns: C, appName: 'runner-trace-writer', 'command.find': COMMANDS},
            {appName: 'runner-trace-monitor', 'command.find': RUNNERS, 'command.comment': 'runner-trace-begin'},
        ],
    };
}

function profilePipeline(subject, start, finish) {
    const update = coalesce('$command.u', field(first('$command.updates'), 'u'), '$command.update', {});
    const match = coalesce('$command.q', '$command.query', field(first('$command.updates'), 'q'), {});
    const runner = any(all(eq('$ns', R), eq('$op', 'update')),
        eq('$command.findAndModify', RUNNERS), eq('$command.update', RUNNERS));
    const run = any(eq('$ns', S), eq('$command.findAndModify', RUNS), eq('$command.update', RUNS));
    const fields = set(update);
    const status = eq(field(fields, 'status'), 'offline');
    const inTransaction = all(eq('$command.autocommit', false), {$ne: [{$type: '$command.txnNumber'}, 'missing']});
    return [
        {$match: {...profileFilter(), ts: {$gte: start, $lte: finish}}},
        {$sort: {ts: 1}},
        {$limit: MAX_ROWS + 1},
        {$project: {
            _id: 0, ts: 1, millis: 1, error: '$errCode', conflicts: '$writeConflicts',
            role: choose(Object.entries(ROLES).map(([app, role]) => from(role, eq('$appName', app)))),
            session: {$cond: [inTransaction, '$command.lsid.id', null]},
            transaction: {$cond: [inTransaction, '$command.txnNumber', null]},
            starts_snapshot: all(eq('$ns', C), eq('$command.startTransaction', true), inTransaction),
            trace_class: choose([
                from('writer_read', eq('$ns', C)),
                from('anchor', eq('$command.comment', 'runner-trace-begin')),
                from('claim_shape', all(run, any(present(fields, 'lease'), present(fields, 'fixed_first_claim')),
                    {$not: [present(fields, 'status')]})),
                from('queue_shape', all(run, present(fields, 'status'),
                    any(present(fields, 'queue_entered_at'), present(fields, 'queue_kind'), present(fields, 'admission_state')))),
                from('ignored_context', {$not: [runner]}),
                from('other_runner', all(eq({$type: field(match, '_id')}, 'string'),
                    {$ne: [field(match, '_id'), {$literal: subject}]})),
                from('unclassified', {$ne: [coalesce(field(match, '_id'), null), {$literal: subject}]}),
                from('heartbeat', all(present(fields, 'last_seen_at_ns'), present(fields, 'session_expires_at_ns'),
                    {$not: [inTransaction]})),
                from('dispatch_fence', all(present(fields, 'admission_fence'), eq('$appName', 'runner-trace-writer'))),
                from('worker_fence', all(present(fields, 'admission_fence'), eq('$appName', 'runner-trace-worker'))),
                from('status_revoke', any(status, present(fields, 'revoked_at_ns'))),
                from('mutable_runner', any(present(inc(update), 'write_guard'), present(fields, 'shared_project_ids'),
                    present(fields, 'session_token_hash'), present(fields, 'status'))),
            ]),
        }},
    ];
}

// Commit evidence only covers majority-confirmed one-record writes. An earlier
// partial transaction or a prepared transaction cannot be inferred from a
// visible fragment.
function oplogPipeline(subject, start, finish, earliest, majority, zeroTimestamp) {
    const target = ({$and: [eq('$$op.ns', R), eq('$$op.op', 'u'), eq('$$op.o2._id', {$literal: subject})]});
    const runs = eq('$$op.ns', S);
    const diff = '$$op.o.diff';
    const updateHas = name => any(present(field(diff, 'u'), name), present(field(diff, 'i'), name),
        present(diff, 's' + name), present('$$op.o', name));
    const opsHave = condition => ({$anyElementTrue: [{$map: {input: '$_traceOps', as: 'op', in: condition}}]});
    return [
        {$match: {wall: {$gte: start, $lte: finish}, ts: {$gte: earliest, $lte: majority}, $or: [
            {ns: R, op: 'u', 'o2._id': subject},
            {op: 'c', 'o.applyOps': {$elemMatch: {ns: R, op: 'u', 'o2._id': subject}},
                'o.partialTxn': {$ne: true}, 'o.prepare': {$ne: true},
                $or: [{prevOpTime: {$exists: false}}, {'prevOpTime.ts': zeroTimestamp}]},
        ]}},
        {$sort: {ts: 1}},
        {$limit: MAX_ROWS + 1},
        {$set: {_traceOps: {$cond: [{$isArray: '$o.applyOps'}, '$o.applyOps', [{ns: '$ns', op: '$op', o: '$o', o2: '$o2'}]]}}},
        {$project: {
            _id: 0, ts: '$wall',
            session: {$cond: [{$isArray: '$o.applyOps'}, '$lsid.id', null]},
            transaction: {$cond: [{$isArray: '$o.applyOps'}, '$txnNumber', null]},
            trace_class: choose([
                from('heartbeat', all({$not: [{$isArray: '$o.applyOps'}]},
                    opsHave(all(target, updateHas('last_seen_at_ns'), updateHas('session_expires_at_ns'))))),
                from('dispatch_fence', all(opsHave(all(target, updateHas('admission_fence'))),
                    opsHave(all(eq('$$op.ns', C), eq('$$op.op', 'i'))))),
                from('queue_fence', all(opsHave(all(target, updateHas('admission_fence'))),
                    opsHave(all(runs, eq('$$op.op', 'u'), updateHas('status'),
                        any(updateHas('admission_state'), updateHas('queue_entered_at')))))),
                from('worker_claim', all(opsHave(all(target, updateHas('admission_fence'))),
                    opsHave(all(runs, eq('$$op.op', 'u'), any(updateHas('lease'), updateHas('fixed_first_claim')))))),
                from('status_revoke', opsHave(all(target, any(updateHas('revoked_at_ns'),
                    eq(field(field(diff, 'u'), 'status'), 'offline'), eq(field('$$op.o', 'status'), 'offline'))))),
                from('mutable_runner', opsHave(all(target, any(updateHas('write_guard'), updateHas('shared_project_ids'),
                    updateHas('session_token_hash'), updateHas('status'))))),
            ]),
        }},
    ];
}

function key(row) {
    if (row.session == null && row.transaction == null) return null;
    if (row.session == null || row.transaction == null) throw new Error('incomplete_transaction_identity');
    return JSON.stringify([String(row.session), String(row.transaction)]);
}

function validateRows(rows, durable) {
    if (rows.length > MAX_ROWS) throw new Error('trace_limit_exceeded');
    const classes = durable ? FAMILIES : [...FAMILIES, 'writer_read', 'claim_shape', 'queue_shape', 'anchor',
        'ignored_context', 'other_runner', 'worker_fence'];
    for (const row of rows) {
        if (!(row.ts instanceof Date) || !Number.isFinite(row.ts.getTime()) ||
            !classes.includes(row.trace_class) || (!durable && ![...Object.values(ROLES), 'unclassified'].includes(row.role))) {
            throw new Error('invalid_trace_row');
        }
        key(row);
        for (const name of ['millis', 'error', 'conflicts']) {
            if (row[name] != null && (!Number.isSafeInteger(Number(row[name])) || Number(row[name]) < 0)) {
                throw new Error('invalid_trace_counter');
            }
        }
    }
}

function analyze(profiler, durable, start, finish) {
    validateRows(profiler, false);
    validateRows(durable, true);
    if (!(start < finish) || [...profiler, ...durable].some(row => row.ts < start || row.ts > finish)) {
        throw new Error('invalid_trace_window');
    }
    const groups = new Map();
    const cohort = row => {
        const identity = key(row);
        if (identity == null) return null;
        if (!groups.has(identity)) groups.set(identity, []);
        return groups.get(identity);
    };
    for (const row of profiler) cohort(row)?.push(row);
    const failures = profiler.filter(row => row.trace_class === 'dispatch_fence' && Number(row.error) === 112);
    if (profiler.filter(row => row.trace_class === 'anchor').length !== 1 ||
        !profiler.some(row => row.starts_snapshot) || !profiler.some(row => row.trace_class === 'dispatch_fence')) {
        throw new Error('missing_writer_profiling_coverage');
    }
    if (profiler.some(row => row.trace_class === 'other_runner')) throw new Error('unbound_runner_write');
    const classified = profiler.flatMap(row => {
        if (['claim_shape', 'queue_shape', 'ignored_context', 'writer_read', 'anchor'].includes(row.trace_class)) return [];
        let family = row.trace_class;
        if (family === 'worker_fence') {
            const companion = cohort(row) || [];
            const claim = companion.some(item => item.trace_class === 'claim_shape' && !item.error);
            const queue = companion.some(item => item.trace_class === 'queue_shape' && !item.error);
            family = claim === queue ? 'worker_fence_unresolved' : claim ? 'worker_claim' : 'queue_fence';
        }
        return [{row, family}];
    });
    const counts = {};
    for (const family of FAMILIES) {
        counts[family] = {profiled: classified.filter(item => item.family === family).length,
            majority_confirmed: durable.filter(row => row.trace_class === family).length};
    }
    const attempts = failures.map((row, index) => {
        const own = key(row);
        const starts = (cohort(row) || []).filter(item => item.starts_snapshot && !item.error);
        const snapshot = starts.length === 1 ? starts[0].ts : null;
        const bounded = snapshot != null && snapshot < row.ts;
        const contenders = bounded ? durable.filter(item => {
            const identity = key(item);
            return item.ts > snapshot && item.ts < row.ts && (identity == null || identity !== own);
        }) : [];
        const candidates = contenders.map(item => item.trace_class);
        // Equality at Mongo's millisecond timestamp boundary does not establish order.
        const ambiguousBoundary = bounded && durable.some(item => +item.ts === +snapshot || +item.ts === +row.ts);
        let finding = 'no_majority_confirmed_contender';
        if (!bounded || ambiguousBoundary) finding = 'snapshot_interval_unresolved';
        else if (candidates.includes('unclassified')) finding = 'unclassified_durable_contender';
        else if (candidates.length === 1) finding = 'single_observed_durable_contender';
        else if (candidates.length > 1) finding = 'overlapping_durable_contenders';
        return {attempt: index + 1, snapshot_ms: bounded ? +snapshot - +start : null, conflict_ms: +row.ts - +start,
            finding, durable_families: candidates};
    });
    return {format: 'mantis-runner-contention-diagnostic-v1', formal_release_evidence: false,
        window_ms: finish - start, counts, attempts, contender_proven: false};
}

module.exports = {MAX_ROWS, profileFilter, profilePipeline, oplogPipeline, analyze};
