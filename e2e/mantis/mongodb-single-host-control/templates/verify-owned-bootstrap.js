const fs = require('fs');
const secrets = JSON.parse(fs.readFileSync('/fixture-seeds/users.json','utf8'));
const scope = process.env.MANTIS_RF3_REPLICA;
const admin = db.getSiblingDB('admin');
const execution = db.getSiblingDB('mantis_execution');
let denied;
try { denied = execution.runCommand({listCollections:1}).code; }
catch (err) { denied = err.code; }
if (denied !== 13 || !admin.auth('fixture-admin',secrets.admin)) quit(11);
const cfg = admin.runCommand({replSetGetConfig:1});
const live = admin.runCommand({replSetGetStatus:1});
const opts = admin.runCommand({getCmdLineOpts:1});
const users = admin.runCommand({usersInfo:{forAllDBs:true}});
if ([cfg,live,opts,users].some(x=>x.ok!==1) || cfg.config._id!==scope) quit(12);
const role = users.users.flatMap(user=>user.roles).find(r=>r.db==='mantis_execution'&&r.role==='readWrite');
const tls = opts.parsed.net.tls.mode;
const healthy = live.members.filter(m=>m.health===1&&[1,2].includes(m.state)).length;
if (!role || tls!=='requireTLS' || healthy!==3 || live.majorityVoteCount!==2 || cfg.config.writeConcernMajorityJournalDefault!==true) quit(13);
print(JSON.stringify({format:'mantis-linux-rf3-mongodb-bootstrap-v1',fixture_owner:scope,tls_mode:tls,unauthenticated_read_code:denied,
  majority_journal:true,healthy_data_members:healthy,majority_vote_count:live.majorityVoteCount,authenticated_app_role:role,
  members:cfg.config.members.map(m=>({host:m.host,member_id:String(m._id)+':'+m.host,votes:m.votes,arbiter_only:m.arbiterOnly===true}))}));