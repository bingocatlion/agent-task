const DB = 'mantis_execution';
const RUNNERS = 'execution_runners';
const RUNS = 'execution_run_snapshots';
const COMMANDS = 'execution_dispatch_commands';
const RUNTIME = 'mantis-execution';
const MONITOR = 'runner-trace-monitor';
const FAMILIES = ['heartbeat', 'dispatch_fence', 'worker_claim', 'queue_fence',
    'admission_fence_unresolved', 'status_revoke', 'mutable_runner', 'unclassified'];
const R = DB + '.' + RUNNERS;
const S = DB + '.' + RUNS;
const C = DB + '.' + COMMANDS;
const MAX_ROWS = 6000;
const array = input => ({$cond: [{$isArray: input}, input, []]});
const element = (input, index) => ({$arrayElemAt: [array(input), index]});
const first = input => element(input, 0);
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
            {appName: RUNTIME, 'command.autocommit': false, $or: [
                {ns: S, op: 'update'}, {'command.findAndModify': RUNS}, {'command.update': RUNS}]},
            {ns: C, appName: RUNTIME, 'command.find': COMMANDS},
            {appName: MONITOR, 'command.find': RUNNERS, 'command.comment': 'runner-trace-begin'},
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
    const runtime = eq('$appName', RUNTIME);
    const transactional = eq('$command.autocommit', false);
    const inTransaction = all(transactional,
        {$in: [{$type: '$command.txnNumber'}, ['int', 'long']]}, eq({$type: '$command.lsid.id'}, 'binData'));
    const subjectMatch = eq(field(match, '_id'), {$literal: subject});

    // The frozen singleton and grouped dispatch paths start with the same two
    // reservation branches. Replay/lookups use different shapes. Read only
    // field types and constant predicates, and never project branch contents.
    const reservations = field('$command.filter', '$or');
    const commandKey = field(first(reservations), '_id');
    const runID = field(element(reservations, 1), 'run_id');
    const singleton = all(eq({$type: field(commandKey, 'project_id')}, 'string'),
        eq({$type: field(commandKey, 'key')}, 'string'), eq({$type: field(runID, '$eq')}, 'string'));
    const grouped = all({$isArray: field(commandKey, '$in')}, {$isArray: field(runID, '$in')});
    const dispatchStart = all(runtime, eq('$ns', C), eq('$command.find', COMMANDS), inTransaction,
        eq('$command.startTransaction', true), eq('$command.readConcern.level', 'snapshot'),
        eq({$size: array(reservations)}, 2), eq(field(runID, '$gt'), ''), any(singleton, grouped));
    const runnerFence = all(runtime, inTransaction, eq('$command.findAndModify', RUNNERS),
        eq(field(field(match, 'revoked_at_ns'), '$exists'), false),
        eq(field(fields, 'admission_checked_at'), {$literal: '$$NOW'}),
        eq({$type: field(fields, 'admission_fence')}, 'objectId'));
    return [
        {$match: {...profileFilter(), ts: {$gte: start, $lte: finish}}},
        {$sort: {ts: 1}},
        {$limit: MAX_ROWS + 1},
        {$project: {
            _id: 0, ts: 1, millis: 1, error: '$errCode', conflicts: '$writeConflicts',
            session: {$cond: [inTransaction, '$command.lsid.id', null]},
            transaction: {$cond: [inTransaction, '$command.txnNumber', null]},
            trace_class: choose([
                from('dispatch_reservation_start', dispatchStart),
                from('anchor', all(eq('$appName', MONITOR), eq('$command.find', RUNNERS),
                    eq('$command.comment', 'runner-trace-begin'),
                    eq(field('$command.filter', '_id'), {$literal: subject}))),
                from('claim_shape', all(runtime, inTransaction, run, present(fields, 'lease'),
                    eq(field(fields, 'fixed_first_claim'), false), {$not: [present(fields, 'status')]})),
                from('queue_shape', all(runtime, inTransaction, run, present(fields, 'status'),
                    present(fields, 'admission_state'), present(fields, 'queue_entered_at'))),
                from('ignored_context', {$not: [runner]}),
                from('other_runner', all(eq({$type: field(match, '_id')}, 'string'),
                    {$ne: [field(match, '_id'), {$literal: subject}]})),
                from('unclassified', {$not: [subjectMatch]}),
                from('heartbeat', all(present(fields, 'last_seen_at_ns'), present(fields, 'session_expires_at_ns'),
                    {$not: [transactional]})),
                from('shared_runner_fence', runnerFence),
                from('admission_fence_unresolved', present(fields, 'admission_fence')),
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
    // The BSON Binary default string encoding may be lossy for UUID bytes.
    return JSON.stringify([row.session.toString('hex'), String(row.transaction)]);
}

function validateRows(rows, durable) {
    if (rows.length > MAX_ROWS) throw new Error('trace_limit_exceeded');
    const classes = durable ? FAMILIES : ['heartbeat', 'status_revoke', 'mutable_runner', 'unclassified',
        'dispatch_reservation_start', 'shared_runner_fence', 'admission_fence_unresolved',
        'claim_shape', 'queue_shape', 'anchor', 'ignored_context', 'other_runner'];
    for (const row of rows) {
        if (!(row.ts instanceof Date) || !Number.isFinite(row.ts.getTime()) || !classes.includes(row.trace_class)) {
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
    for (const row of profiler) {
        const identity = key(row);
        if (identity == null) continue;
        if (!groups.has(identity)) groups.set(identity, []);
        groups.get(identity).push(row);
    }
    if (profiler.some(row => row.trace_class === 'other_runner')) throw new Error('unbound_runner_write');
    const classified = profiler.flatMap(row => {
        if (['claim_shape', 'queue_shape', 'ignored_context', 'dispatch_reservation_start', 'anchor']
            .includes(row.trace_class)) return [];
        if (row.trace_class !== 'shared_runner_fence') return [{row, family: row.trace_class}];

        const cohort = groups.get(key(row)) || [];
        const starts = cohort.filter(item => item.trace_class === 'dispatch_reservation_start');
        const afterFence = cohort.filter(item => item.ts >= row.ts && !Number(item.error));
        const claim = afterFence.some(item => item.trace_class === 'claim_shape');
        const queue = afterFence.some(item => item.trace_class === 'queue_shape');
        if (starts.length === 1 && !Number(starts[0].error) && starts[0].ts <= row.ts && !claim && !queue) {
            return [{row, family: 'dispatch_fence', snapshot: starts[0].ts}];
        }
        if (starts.length === 0 && !Number(row.error) && claim !== queue) {
            return [{row, family: claim ? 'worker_claim' : 'queue_fence'}];
        }
        return [{row, family: 'admission_fence_unresolved'}];
    });
    if (profiler.filter(row => row.trace_class === 'anchor').length !== 1 ||
        !classified.some(item => item.family === 'dispatch_fence')) {
        throw new Error('missing_writer_profiling_coverage');
    }
    const counts = {};
    for (const family of FAMILIES) {
        counts[family] = {profiled: classified.filter(item => item.family === family).length,
            majority_confirmed: durable.filter(row => row.trace_class === family).length};
    }
    const failures = classified.filter(({row, family}) => Number(row.error) === 112 &&
        (family === 'dispatch_fence' || family === 'admission_fence_unresolved'));
    const attempts = failures.map(({row, family, snapshot}, index) => {
        if (family === 'admission_fence_unresolved') {
            return {attempt: index + 1, snapshot_ms: null, conflict_ms: +row.ts - +start,
                finding: 'dispatch_role_unresolved', durable_families: []};
        }
        const own = key(row);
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
