// SPDX-License-Identifier: GPL-3.0-only
// Run exclusively on a disposable three-member RF3 diagnostic fixture.
const fs = require('fs');
const trace = require('/fixture-seeds/trace-core.cjs');
const {equivalentFilter} = require('/fixture-seeds/profile-filter-shape.cjs');
const scope = process.env.MANTIS_RF3_REPLICA;
let stage = 'fixture_scope';
const checks = {baseline_checked: false, filter_roundtrip: false, trace_armed: false,
    anchor_observed: false, profile_restored: false};

function requireFixture(condition) {
    if (!condition) throw new Error('invalid owned profiler state');
}

function readSettings(execution) {
    const settings = execution.runCommand({profile: -1});
    requireFixture(settings.ok === 1 && Number.isSafeInteger(Number(settings.was)) &&
        Number.isSafeInteger(Number(settings.slowms)) && Number(settings.slowms) >= 0 &&
        Number.isFinite(Number(settings.sampleRate)) && Number(settings.sampleRate) >= 0 && Number(settings.sampleRate) <= 1);
    return {level: Number(settings.was), slowms: Number(settings.slowms), sampleRate: Number(settings.sampleRate),
        filter: settings.filter == null || settings.filter === 'unset' ? null : settings.filter};
}

function matches(actual, baseline, level, filter) {
    return actual.level === level && actual.slowms === baseline.slowms && actual.sampleRate === baseline.sampleRate &&
        equivalentFilter(actual.filter, filter);
}

function verify() {
    requireFixture(/^mantis-rf3-014a35ca-[0-9]+-[0-9]+-mongo$/.test(scope));
    const admin = db.getSiblingDB('admin');
    const execution = db.getSiblingDB('mantis_execution');
    stage = 'owned_primary';
    const hello = admin.runCommand({hello: 1});
    requireFixture(hello.ok === 1 && hello.setName === scope && hello.isWritablePrimary === true && hello.hosts.length === 3);
    const config = JSON.parse(fs.readFileSync('/fixture-seeds/users.json', 'utf8'));
    const auth = admin.auth('fixture-admin', config.admin);
    requireFixture(auth && auth.ok !== 0);
    const version = admin.runCommand({buildInfo: 1});
    const state = admin.runCommand({replSetGetConfig: 1});
    requireFixture(version.ok === 1 && version.version === '8.0.32' && state.ok === 1 && state.config._id === scope &&
        state.config.writeConcernMajorityJournalDefault === true && state.config.members.length === 3);
    stage = 'initial_profiler_state';
    const baseline = readSettings(execution);
    requireFixture(baseline.level === 0 && baseline.filter === null && execution.getCollectionInfos({name:'system.profile'}).length === 0);
    checks.baseline_checked = true;
    const filter = trace.profileFilter();
    try {
        stage = 'profile_preflight_install';
        requireFixture(execution.runCommand({profile: 0, filter}).ok === 1);
        stage = 'profile_preflight_verify';
        requireFixture(matches(readSettings(execution), baseline, 0, filter));
        checks.filter_roundtrip = true;
        stage = 'profile_install';
        requireFixture(execution.runCommand({profile: 1, filter}).ok === 1);
        stage = 'profile_verify';
        requireFixture(matches(readSettings(execution), baseline, 1, filter));
        checks.trace_armed = true;
        stage = 'profile_anchor';
        requireFixture(execution.runCommand({find:'execution_runners', filter:{_id:'isolated-profile-qa'}, limit:1,
            projection:{_id:1}, comment:'runner-trace-begin'}).ok === 1);
        const anchors = execution.getCollection('system.profile').countDocuments({'command.comment':'runner-trace-begin',
            'command.find':'execution_runners', appName:'runner-trace-monitor'});
        requireFixture(anchors === 1);
        checks.anchor_observed = true;
    } finally {
        const previous = stage;
        stage = 'profile_restore';
        const current = readSettings(execution);
        if (matches(current, baseline, 0, filter) || matches(current, baseline, 1, filter)) {
            requireFixture(execution.runCommand({profile: 0, filter:'unset'}).ok === 1);
        }
        requireFixture(matches(readSettings(execution), baseline, 0, null));
        checks.profile_restored = true;
        stage = previous;
    }
}

const receipt = {scope:'mongodb_owned_profiler_roundtrip_qa',formal_release_evidence:false, mongo_version:'8.0.32', checks};
try {
    verify();
    print(JSON.stringify({...receipt, passed:true}));
} catch (error) {
    const reason = ['TypeError','ReferenceError','MongoServerError','MongoNetworkError','Error'].includes(error?.name)
        ? error.name : 'unclassified';
    print(JSON.stringify({...receipt, passed:false, failed_stage:stage, error_category:reason}));
    quit(23);
}
