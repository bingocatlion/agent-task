const fs = require('fs');
const {createHash} = require('crypto');
const trace = require('/fixture-seeds/trace-core.cjs');
const {equivalentFilter} = require('/fixture-seeds/profile-filter-shape.cjs');
const directory = '/runner-trace';
const scope = process.env.MANTIS_RF3_REPLICA;
const database = 'mantis_execution';
const primaryHost = /^mongo[123]:27017$/;
const token = /^mantis-rf3-95e5272b-[0-9]+-[0-9]+-mongo$/;
const fmt = {ok: true, formal_release_evidence: false};
let stage = 'before_profile_preflight';

function requireFixture(condition) {
    if (!condition) throw new Error('owned_runner_trace_invalid');
}

function mark(name, content = '') {
    fs.writeFileSync(directory + '/' + name, content, {flag: 'wx', mode: 0o644});
}

function wait(name, millis) {
    const deadline = Date.now() + millis;
    while (!fs.existsSync(directory + '/' + name)) {
        requireFixture(!fs.existsSync(directory + '/cancel'));
        if (Date.now() >= deadline) throw new Error('owned_runner_trace_timeout');
        sleep(50);
    }
}

function same(left, right) {
    return left.level === right.level && left.slowms === right.slowms && left.sampleRate === right.sampleRate &&
        equivalentFilter(left.filter, right.filter);
}

function readProfile(execution) {
    const settings = execution.runCommand({profile: -1});
    requireFixture(settings.ok === 1 && Number.isInteger(Number(settings.was)) &&
        Number.isSafeInteger(Number(settings.slowms)) && Number(settings.slowms) >= 0 &&
        Number.isFinite(Number(settings.sampleRate)) && Number(settings.sampleRate) >= 0 && Number(settings.sampleRate) <= 1);
    return {level: Number(settings.was), slowms: Number(settings.slowms), sampleRate: Number(settings.sampleRate),
        filter: settings.filter == null || settings.filter === 'unset' ? null : settings.filter};
}

function authenticate(admin) {
    const auth = admin.auth('fixture-admin', JSON.parse(fs.readFileSync('/fixture-seeds/users.json', 'utf8')).admin);
    requireFixture(auth && auth.ok !== 0);
}

function identity(admin, address) {
    const hello = admin.runCommand({hello: 1});
    const status = admin.runCommand({replSetGetStatus: 1});
    requireFixture(hello.ok === 1 && status.ok === 1 && hello.setName === scope &&
        hello.isWritablePrimary === true && hello.me === address && hello.electionId &&
        hello.hosts.length === 3 && hello.hosts.every(host => primaryHost.test(host)) &&
        new Set(hello.hosts).size === 3 && status.members.filter(member => member.health === 1 &&
            [1, 2].includes(member.state)).length === 3 && Number(status.majorityVoteCount) === 2 &&
        hello.localTime instanceof Date && status.optimes?.lastCommittedOpTime?.ts);
    return {serverTime: hello.localTime, election: String(hello.electionId), majority: status.optimes.lastCommittedOpTime.ts};
}

function main() {
    requireFixture(token.test(scope) && fs.existsSync(directory) && !fs.existsSync(directory + '/armed'));
    const discovery = db.getSiblingDB('admin').runCommand({hello: 1});
    requireFixture(discovery.ok === 1 && discovery.setName === scope && primaryHost.test(discovery.primary));
    const connection = new Mongo('mongodb://' + discovery.primary +
        '/?directConnection=true&tls=true&tlsCAFile=%2Frun%2Fmantis-tls%2Fca.crt' +
        '&serverSelectionTimeoutMS=2500&socketTimeoutMS=9000&appName=runner-trace-monitor');
    const admin = connection.getDB('admin');
    authenticate(admin);
    const first = identity(admin, discovery.primary);
    const version = admin.runCommand({buildInfo: 1});
    const config = admin.runCommand({replSetGetConfig: 1});
    requireFixture(version.ok === 1 && version.version === '8.0.32' && config.ok === 1 &&
        config.config._id === scope && config.config.members.length === 3 &&
        config.config.members.every(member => primaryHost.test(member.host) && member.votes === 1 && member.arbiterOnly !== true) &&
        config.config.writeConcernMajorityJournalDefault === true);
    const execution = connection.getDB(database);
    const filter = trace.profileFilter();
    const baseline = readProfile(execution);
    // A fresh fixture has no previous profiling session or raw profiler collection.
    requireFixture(baseline.level === 0 && baseline.filter === null &&
        execution.getCollectionInfos({name: 'system.profile'}).length === 0);

    // Prove that filter installation and "unset" round-trip on this server
    // while profiling is off. This probe cannot record a command.
    try {
        stage = 'profile_preflight_install';
        requireFixture(execution.runCommand({profile: 0, filter}).ok === 1);
        stage = 'profile_preflight_verify';
        requireFixture(same(readProfile(execution), {...baseline, filter}));
    } finally {
        const previousStage = stage;
        stage = 'profile_preflight_restore';
        const probe = readProfile(execution);
        requireFixture(probe.level === 0 && probe.slowms === baseline.slowms && probe.sampleRate === baseline.sampleRate);
        if (same(probe, {...baseline, filter})) {
            requireFixture(execution.runCommand({profile: 0, filter: 'unset'}).ok === 1);
        }
        requireFixture(same(readProfile(execution), baseline));
        stage = previousStage;
    }

    mark('filter-preflight-ready');
    stage = 'waiting_for_round';
    wait('request', 20 * 60 * 1000);
    requireFixture(!fs.existsSync(directory + '/stop') && !fs.existsSync(directory + '/cancel'));
    const digest = fs.readFileSync(directory + '/request', 'ascii');
    requireFixture(/^[a-f0-9]{64}$/.test(digest));
    const runners = execution.getCollection('execution_runners')
        .find({revoked_at_ns: {$exists: false}, status: 'online'}, {_id: 1}).limit(2).toArray();
    requireFixture(runners.length === 1 && typeof runners[0]._id === 'string' &&
        createHash('sha256').update(runners[0]._id).digest('hex') === digest);
    const subject = runners[0]._id;
    stage = 'waiting_to_arm';
    requireFixture(!fs.existsSync(directory + '/stop') && !fs.existsSync(directory + '/cancel'));
    let start, finish, end;
    let changed = false;
    try {
        // Arm is an idempotent, owned mutation. Mark first so uncertain replies
        // still enter restoration. Omit slowms/sampleRate in both mutations.
        changed = true;
        stage = 'install_profile';
        requireFixture(execution.runCommand({profile: 1, filter}).ok === 1);
        stage = 'verify_profile';
        requireFixture(same(readProfile(execution), {...baseline, level: 1, filter}));
        requireFixture(!fs.existsSync(directory + '/stop') && !fs.existsSync(directory + '/cancel'));
        stage = 'before_anchor';
        start = identity(admin, discovery.primary);
        requireFixture(start.election === first.election);
        requireFixture(execution.runCommand({find: 'execution_runners', filter: {_id: subject}, limit: 1,
            projection: {_id: 1}, comment: 'runner-trace-begin'}).ok === 1);
        mark('armed');
        stage = 'profiling_window';
        wait('stop', 370_000);
        end = identity(admin, discovery.primary);
        requireFixture(end.election === start.election);
        finish = end.serverTime;
    } finally {
        if (changed) {
            const previousStage = stage;
            stage = 'restore_profile';
            const observed = readProfile(execution);
            if (same(observed, {...baseline, level: 1, filter})) {
                requireFixture(execution.runCommand({profile: baseline.level, filter: 'unset'}).ok === 1);
            }
            requireFixture(same(readProfile(execution), baseline));
            mark('profile-restored');
            stage = previousStage;
        }
    }
    stage = 'collect_trace';
    const profileRows = execution.getCollection('system.profile')
        .aggregate(trace.profilePipeline(subject, start.serverTime, finish), {maxTimeMS: 6500}).toArray();
    const timestamp = (seconds, increment) =>
        EJSON.parse(JSON.stringify({$timestamp: {t: seconds, i: increment}}));
    const changes = connection.getDB('local').getCollection('oplog.rs')
        .aggregate(trace.oplogPipeline(subject, start.serverTime, finish,
            timestamp(Math.floor(+start.serverTime / 1000), 0), end.majority, timestamp(0, 0)),
        {maxTimeMS: 6500}).toArray();
    const sanitized = trace.analyze(profileRows, changes, start.serverTime, finish);
    sanitized.profile_restored = true;
    mark('runner-contention.json', JSON.stringify(sanitized) + '\n');
    mark('restored');
}

try {
    main();
    print(JSON.stringify(fmt));
} catch (error) {
    // Mongosh errors can contain credentials, a URI or the failed command.
    // Only empty sentinel files and a fixed message cross the fixture boundary.
    try {
        const failure = {scope: 'owned_runner_trace_failure', formal_release_evidence: false, stage};
        if (stage === 'collect_trace' && error?.message === 'missing_writer_profiling_coverage') {
            failure.reason = 'missing_writer_profiling_coverage';
        }
        mark('failure-stage.json', JSON.stringify(failure));
        mark('failed');
    } catch (_) {}
    print('runner_contention_diagnostic_failed');
    quit(23);
}
