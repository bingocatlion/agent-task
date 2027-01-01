// Exit status only. The host associates it with the independently owned member.
const fs = require('fs');
try {
    const admin = db.getSiblingDB('admin');
    const hello = admin.runCommand({hello: 1});
    const member = process.env.HOSTNAME;
    if (!/^mongo[123]$/.test(member) || hello.setName !== process.env.MANTIS_RF3_REPLICA ||
        hello.me !== member + ':27017') quit(12);
    const secrets = JSON.parse(fs.readFileSync('/fixture-seeds/users.json', 'utf8'));
    if (!admin.auth('fixture-admin', secrets.admin)) quit(13);
    const settings = db.getSiblingDB('mantis_execution').runCommand({profile: -1});
    if (settings.ok !== 1 || Number(settings.was) !== 0 ||
        (settings.filter != null && settings.filter !== 'unset')) quit(14);
} catch (_) {
    quit(15);
}
