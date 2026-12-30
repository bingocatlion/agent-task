// SPDX-License-Identifier: GPL-3.0-only
// Run through mongosh with the fixture CA on its healthy primary while all
// three members are available, after the execution catalog has been installed.

const fs = require("fs");
const admin = db.getSiblingDB("admin");
const execution = db.getSiblingDB("mantis_execution");
let stage = "unauthenticated read";
try {
    const query = { find: "execution_schema_history", filter: { _id: 1 }, limit: 1 };
    let denial;
    try {
        denial = execution.runCommand(query).code;
    } catch (error) {
        denial = error.code;
    }
    if (denial !== 13) throw Error();

    stage = "application role and catalog read";
    const accounts = JSON.parse(fs.readFileSync("/fixture-seeds/users.json", "utf8"));
    if (!admin.auth("mantis-execution", accounts.app)) throw Error();
    const app = admin.runCommand({ connectionStatus: 1 }).authInfo;
    const rows = execution.runCommand(query).cursor.firstBatch;
    if (rows.length !== 1 || app.authenticatedUsers.length !== 1 ||
        app.authenticatedUsers[0].user !== "mantis-execution" ||
        app.authenticatedUsers[0].db !== "admin" || app.authenticatedUserRoles.length !== 1 ||
        app.authenticatedUserRoles[0].role !== "readWrite" ||
        app.authenticatedUserRoles[0].db !== "mantis_execution") throw Error();

    stage = "authenticated topology and server configuration";
    admin.logout();
    if (!admin.auth("fixture-admin", accounts.admin)) throw Error();
    const options = admin.runCommand({ getCmdLineOpts: 1 });
    const config = admin.runCommand({ replSetGetConfig: 1 }).config;
    const status = admin.runCommand({ replSetGetStatus: 1 });
    const healthy = status.members.filter(member => Number(member.health) === 1 &&
        ["PRIMARY", "SECONDARY"].includes(member.stateStr));
    const members = config.members.map(member => ({
        member_id: String(member._id) + ":" + member.host,
        host: member.host,
        votes: Number(member.votes),
        arbiter_only: member.arbiterOnly === true,
    }));
    if (options.parsed.net.tls.mode !== "requireTLS" ||
        !/^mantis-rf3-[0-9a-f]{8}-[0-9]+-mongo$/.test(config._id) || status.set !== config._id ||
        status.myState !== 1 || Number(status.majorityVoteCount) !== 2 ||
        members.length !== 3 || healthy.length !== 3 ||
        !members.every(member => member.votes === 1 && !member.arbiter_only &&
            healthy.some(live => live.name === member.host)) ||
        config.writeConcernMajorityJournalDefault !== true) throw Error();

    print(JSON.stringify({
        format: "mantis-windows-rf3-mongodb-bootstrap-v1",
        fixture_owner: config._id,
        tls_mode: options.parsed.net.tls.mode,
        unauthenticated_read_code: denial,
        authenticated_app_role: app.authenticatedUserRoles[0],
        majority_journal: config.writeConcernMajorityJournalDefault,
        majority_vote_count: Number(status.majorityVoteCount),
        healthy_data_members: healthy.length,
        members,
    }));
} catch {
    print("MongoDB RF3 bootstrap observation rejected at " + stage);
    quit(1);
}
