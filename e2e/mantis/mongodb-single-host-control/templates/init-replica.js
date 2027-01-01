const replica = process.env.MANTIS_RF3_REPLICA;
const desired = [{"_id": 0, "host": "mongo1:27017", "priority": 2}, {"_id": 1, "host": "mongo2:27017", "priority": 1}, {"_id": 2, "host": "mongo3:27017", "priority": 1}];
const result = rs.initiate({_id: replica, writeConcernMajorityJournalDefault: true, members: desired});
if (result.ok !== 1) quit(12);
print(JSON.stringify({initiated: true, members: desired.map(item => item.host)}));
