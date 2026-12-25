//go:build ignore

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
	storageMongo "mantis.local/mantis/hub/storage/mongodb"
	storagePostgres "mantis.local/mantis/hub/storage/postgres"
)

func connection(uri string) *mongo.Client {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(time.Second))
	if err != nil {
		panic(err)
	}
	return client
}

func capacityConnection(uri string) *mongo.Client {
	if password := os.Getenv("MANTIS_FIXTURE_MONITOR_PASSWORD"); password != "" {
		credentials := url.UserPassword("fixture-monitor", password).String()
		uri = strings.Replace(uri, "mongodb://", "mongodb://"+credentials+"@", 1) +
			"&authSource=admin&authMechanism=SCRAM-SHA-256"
	}
	return connection(uri)
}

func mongoFixtureEndpoint(address string) bool {
	endpoint, err := netip.ParseAddrPort(address)
	if err != nil || !endpoint.Addr().Is4() || endpoint.Port() == 0 {
		return false
	}
	return endpoint.Addr() == netip.MustParseAddr("127.0.0.1") || (endpoint.Addr().IsPrivate() &&
		slices.Contains(strings.Split(os.Getenv("MANTIS_FIXTURE_MONGO_PRIVATE_ENDPOINTS"), ","), address))
}

func main() {
	if len(os.Args) != 5 || os.Getenv("MANTIS_FIXTURE_CA") == "" {
		panic("expected a fixture action, three configured addresses, and a test CA")
	}
	addresses := os.Args[2:]
	private := os.Getenv("MANTIS_FIXTURE_MONGO_PRIVATE_ENDPOINTS")
	if private != "" && strings.Join(addresses, ",") != private {
		panic("private endpoints do not match the isolated MongoDB fixture")
	}
	for _, address := range addresses {
		if !mongoFixtureEndpoint(address) {
			panic("fixture admin requires isolated MongoDB endpoints")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	tls := "&tls=true&tlsCAFile=" + url.QueryEscape(os.Getenv("MANTIS_FIXTURE_CA"))
	openReplica := connection
	if os.Args[1] == "capacity-write-counters" || os.Args[1] == "capacity-journal-settings" {
		openReplica = capacityConnection
	} else if os.Args[1] != "configure" && os.Getenv("MANTIS_FIXTURE_ADMIN_PASSWORD") != "" {
		openReplica = func(uri string) *mongo.Client {
			credentials := url.UserPassword("fixture-admin", os.Getenv("MANTIS_FIXTURE_ADMIN_PASSWORD")).String()
			return connection(strings.Replace(uri, "mongodb://", "mongodb://"+credentials+"@", 1) +
				"&authSource=admin&authMechanism=SCRAM-SHA-256")
		}
	}
	replica := openReplica("mongodb://" + strings.Join(addresses, ",") + "/?replicaSet=mantis-native" + tls)
	defer func() { _ = replica.Disconnect(context.Background()) }()
	bootstrap := addresses[0]
	if private != "" {
		bootstrap = fmt.Sprintf("127.0.0.1:%d", netip.MustParseAddrPort(addresses[0]).Port())
	}
	direct := connection("mongodb://" + bootstrap + "/?directConnection=true" + tls)
	defer func() { _ = direct.Disconnect(context.Background()) }()
	switch os.Args[1] {
	case "configure":
		var members bson.A
		for i, address := range addresses {
			member := bson.D{{Key: "_id", Value: i}, {Key: "host", Value: address}}
			if i == 0 && private != "" {
				member = append(member, bson.E{Key: "priority", Value: 2})
			}
			members = append(members, member)
		}
		if err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: bson.D{
			{Key: "_id", Value: "mantis-native"}, {Key: "members", Value: members},
		}}}).Err(); err != nil {
			panic(err)
		}
		primaryProbe := replica
		// Account bootstrap uses the localhost connection of the preferred
		// private member. Another member can win the initial election while
		// the higher-priority member is still catching up.
		if private != "" && os.Getenv("MANTIS_FIXTURE_RUNTIME_PASSWORD") != "" {
			primaryProbe = direct
		}
		primary := awaitPrimary(ctx, primaryProbe, "")
		if os.Getenv("MANTIS_FIXTURE_RUNTIME_PASSWORD") != "" {
			if !slices.Contains(addresses, primary) || (private != "" && primary != addresses[0]) {
				panic("expected the primary of the isolated replica set")
			}
			accountEndpoint := primary
			if private != "" {
				accountEndpoint = bootstrap
			}
			createFixtureAccounts(ctx, accountEndpoint, tls)
		}
		fmt.Println("MongoDB fixture primary ready", primary)
	case "primary":
		fmt.Println(awaitPrimary(ctx, replica, ""))
	case "after-loss":
		fmt.Println(awaitPrimary(ctx, replica, os.Getenv("MANTIS_FIXTURE_OLD_PRIMARY")))
	case "prefer-upgraded-member":
		preferUpgradedMember(ctx, replica, addresses)
	case "mixed-primary-status":
		printMixedPrimaryStatus(ctx, replica)
	case "mixed-legacy-command":
		printLegacyBulkRejection(ctx, replica)
	case "capacity-write-counters":
		printCapacityWriteCounters(ctx, replica)
	case "capacity-journal-settings":
		printCapacityJournalSettings(ctx, replica, addresses, tls)
	case "members-ready":
		awaitFixtureMemberStates(ctx, addresses, tls, false)
	case "minority":
		awaitFixtureMemberStates(ctx, []string{os.Getenv("MANTIS_FIXTURE_SURVIVING_MEMBER")}, tls, true)
	case "project-replication":
		verifyFixtureProjectReplication(ctx, addresses)
	case "start-claim-profile":
		setClaimProfile(ctx, replica, 2)
	case "stop-claim-profile":
		setClaimProfile(ctx, replica, 0)
	case "explain-profiled-claim":
		explainProfiledClaim(ctx, replica)
	case "change-fixture-receipt":
		changeFixtureReceipt(ctx, replica, 1)
	case "reset-fixture-receipt":
		changeFixtureReceipt(ctx, replica, -1)
	case "insert-fixture-unmapped-receipt":
		collection := retentionFixtureCollection(replica, "command_receipts")
		id := bson.D{{Key: "tenant", Value: "mongo-contract"}, {Key: "project", Value: "source-freeze"},
			{Key: "principal", Value: "owner"}, {Key: "kind", Value: "future-fixture-command"}, {Key: "request", Value: "unmapped-fixture"}}
		if _, err := collection.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "fingerprint", Value: strings.Repeat("e", 64)},
			{Key: "count", Value: 1}, {Key: "body", Value: []byte(`{"fixture":true}`)}}); err != nil {
			panic(err)
		}
	case "set-fixture-future-clock":
		advanceFixtureProjectClock(ctx, replica)
	case "age-fixture-retention-file":
		ageFixtureRetentionFile(ctx, replica)
	case "insert-fixture-pending-retention", "remove-fixture-pending-retention":
		setFixturePendingRetention(ctx, replica, os.Args[1] == "insert-fixture-pending-retention")
	case "read-fixture-conflict-review":
		row := struct {
			ReviewedAt time.Time `bson:"reviewed_at" json:"reviewed_at"`
			ReviewedBy string    `bson:"reviewed_by" json:"reviewed_by"`
		}{}
		filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
			{Key: "_id.change", Value: "preview-cutover-plan"}}
		if err := retentionFixtureCollection(replica, "plan_import_conflicts").FindOne(ctx, filter,
			options.FindOne().SetProjection(bson.D{{Key: "reviewed_at", Value: 1}, {Key: "reviewed_by", Value: 1}})).Decode(&row); err != nil {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(row); err != nil {
			panic(err)
		}
	case "read-fixture-mongo-return-core", "change-fixture-mongo-return-task", "reset-fixture-mongo-return-task",
		"insert-fixture-mongo-return-event", "remove-fixture-mongo-return-event":
		inspectReturnCore(ctx, replica, os.Args[1])
	case "read-fixture-mongo-return-authority-times":
		readReturnAuthorityTimes(ctx)
	case "verify-fixture-mongo-return-authority":
		verifyReturnAuthority(ctx)
	case "verify-fixture-mongo-return-review":
		verifyReturnReview(ctx, replica)
	case "verify-fixture-mongo-return-history":
		verifyReturnHistory(ctx)
	case "verify-fixture-mongo-return-document":
		verifyReturnDocument(ctx, replica)
	case "flip-fixture-mongo-return-document":
		flipReturnDocument(ctx, replica)
	case "read-fixture-mongo-return-catalog":
		readReturnCatalog(ctx, replica)
	case "read-fixture-mongo-return-memory-tombstone":
		readReturnMemoryTombstone(ctx, replica)
	case "verify-fixture-mongo-return-memory":
		verifyReturnMemory(ctx, replica)
	case "verify-fixture-mongo-return-file":
		verifyReturnFile(ctx, replica)
	case "verify-fixture-mongo-return-refs":
		verifyReturnRefs(ctx, replica)
	case "verify-fixture-mongo-return-graph":
		verifyReturnGraph(ctx, replica)
	case "change-fixture-mongo-return-graph-target":
		changeReturnGraphTarget(ctx, replica)
	case "verify-fixture-mongo-return-plan":
		verifyReturnPlan(ctx, replica)
	case "verify-fixture-mongo-return-legacy-rules":
		verifyReturnLegacyRules(ctx, replica)
	case "verify-fixture-mongo-return-rules":
		verifyReturnRules(ctx, replica)
	case "verify-fixture-mongo-return-registrations":
		verifyReturnRegistrations(ctx, replica)
	case "flip-fixture-mongo-return-registration":
		flipReturnRegistration(ctx, replica)
	case "verify-fixture-mongo-return-runner":
		verifyReturnRunner(ctx, replica)
	case "verify-fixture-runner-terminal-replay":
		verifyRunnerTerminalReplay(ctx, replica)
	case "flip-fixture-mongo-return-runner":
		flipReturnRunner(ctx, replica)
	case "fail-fixture-mongo-activation-insert", "clear-fixture-mongo-activation-insert":
		mongoReturnActivationInsertFault(ctx, replica, os.Args[1] == "fail-fixture-mongo-activation-insert")
	case "bump-fixture-mongo-activation-project", "reset-fixture-mongo-activation-project", "inspect-fixture-mongo-activation":
		mongoReturnActivationFixture(ctx, replica, os.Args[1])
	case "verify-fixture-mongo-return-control-receipt":
		verifyReturnControlReceipt(ctx, replica)
	case "flip-fixture-mongo-return-control-receipt":
		flipReturnControlReceipt(ctx, replica)
	case "insert-fixture-mongo-return-unknown-receipt", "remove-fixture-mongo-return-unknown-receipt":
		changeReturnUnknownReceipt(ctx, replica, os.Args[1] == "insert-fixture-mongo-return-unknown-receipt")
	case "verify-fixture-mongo-return-task-receipt":
		verifyReturnTaskReceipt(ctx, replica)
	case "flip-fixture-mongo-return-task-receipt":
		flipReturnTaskReceipt(ctx, replica)
	case "replace-fixture-mongo-return-frozen-rule":
		replaceReturnFrozenRule(ctx, replica)
	case "replace-fixture-mongo-return-legacy-rule", "replace-fixture-mongo-return-legacy-head":
		replaceReturnLegacyRule(ctx, replica, os.Args[1])
	case "flip-fixture-mongo-return-plan-file":
		flipReturnPlanFile(ctx, replica)
	case "insert-fixture-mongo-return-plan-sentinel", "remove-fixture-mongo-return-plan-sentinel", "count-fixture-mongo-return-plan-rows":
		returnPlanSentinel(ctx, replica, os.Args[1])
	case "change-fixture-mongo-return-ref-policy", "reset-fixture-mongo-return-ref-policy":
		changeReturnRefPolicy(ctx, replica, os.Args[1] == "reset-fixture-mongo-return-ref-policy")
	case "flip-fixture-mongo-return-file-candidate":
		flipReturnFileCandidate(ctx, replica)
	case "change-fixture-mongo-return-memory-search", "reset-fixture-mongo-return-memory-search":
		changeReturnMemorySearch(ctx, replica, os.Args[1] == "reset-fixture-mongo-return-memory-search")
	case "shift-fixture-mongo-return-checkpoint-time", "reset-fixture-mongo-return-checkpoint-time":
		shiftReturnCheckpointTime(ctx, replica, os.Args[1] == "reset-fixture-mongo-return-checkpoint-time")
	case "change-fixture-mongo-return-checkpoint", "reset-fixture-mongo-return-checkpoint":
		changeReturnCheckpoint(ctx, replica, os.Args[1] == "reset-fixture-mongo-return-checkpoint")
	case "change-fixture-mongo-return-grant", "reset-fixture-mongo-return-grant":
		changeReturnFixtureGrant(ctx, replica, os.Args[1] == "reset-fixture-mongo-return-grant")
	default:
		panic("unknown fixture action")
	}
}

func printCapacityJournalSettings(ctx context.Context, replica *mongo.Client, addresses []string, tls string) {
	var config struct {
		Config struct {
			MajorityJournalDefault bool `bson:"writeConcernMajorityJournalDefault"`
		} `bson:"config"`
	}
	if err := replica.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&config); err != nil {
		panic(err)
	}
	intervals := make([]*int, len(addresses))
	for i, address := range addresses {
		if address == os.Getenv("MANTIS_FIXTURE_OLD_PRIMARY") {
			continue
		}
		member := capacityConnection("mongodb://" + address + "/?directConnection=true" + tls)
		var settings struct {
			Interval int `bson:"journalCommitInterval"`
		}
		err := member.Database("admin").RunCommand(ctx,
			bson.D{{Key: "getParameter", Value: 1}, {Key: "journalCommitInterval", Value: 1}}).Decode(&settings)
		_ = member.Disconnect(ctx)
		if err != nil {
			panic(err)
		}
		intervals[i] = &settings.Interval
	}
	if err := json.NewEncoder(os.Stdout).Encode(struct {
		Intervals              []*int `json:"member_intervals_ms"`
		MajorityJournalDefault bool   `json:"majority_journal_default"`
	}{intervals, config.Config.MajorityJournalDefault}); err != nil {
		panic(err)
	}
}

func setClaimProfile(ctx context.Context, client *mongo.Client, level int) {
	db := checklistFixtureDatabase(client)
	if err := db.RunCommand(ctx, bson.D{{Key: "profile", Value: level}}).Err(); err != nil {
		panic(err)
	}
}

func checklistFixtureDatabase(client *mongo.Client) *mongo.Database {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_checklist_fixture" {
		panic("claim profiling requires the isolated MongoDB checklist database")
	}
	return client.Database("mantis_checklist_fixture")
}

func explainProfiledClaim(ctx context.Context, client *mongo.Client) {
	db := checklistFixtureDatabase(client)
	filter := bson.D{{Key: "command.aggregate", Value: "tasks"}, {Key: "command.pipeline", Value: bson.D{{Key: "$exists", Value: true}}}}
	var sample struct {
		Command bson.Raw `bson:"command"`
	}
	if err := db.Collection("system.profile").FindOne(ctx, filter, options.FindOne().SetSort(bson.D{{Key: "ts", Value: -1}})).Decode(&sample); err != nil {
		panic(err)
	}
	pipeline := sample.Command.Lookup("pipeline").Array()
	queryStages, err := pipeline.Values()
	if err != nil || len(queryStages) == 0 ||
		queryStages[0].Document().Lookup("$match", "_id.project").StringValue() != "mongo-checklist" {
		panic("profiled aggregate did not query the isolated checklist project")
	}
	stages := make(bson.A, 0, len(queryStages))
	for _, stage := range queryStages {
		stages = append(stages, stage.Document())
	}
	command := bson.D{{Key: "aggregate", Value: "tasks"}, {Key: "pipeline", Value: stages}, {Key: "cursor", Value: bson.D{}}}
	var result bson.Raw
	if err := db.RunCommand(ctx, bson.D{{Key: "explain", Value: command}, {Key: "verbosity", Value: "executionStats"}}).Decode(&result); err != nil {
		panic(err)
	}
	query := result
	if stages, ok := result.Lookup("stages").ArrayOK(); ok {
		entries, err := stages.Values()
		if err != nil {
			panic(err)
		}
		for _, entry := range entries {
			if cursor, ok := entry.Document().Lookup("$cursor").DocumentOK(); ok {
				query = cursor
				break
			}
		}
	}
	winning := query.Lookup("queryPlanner", "winningPlan").Document()
	stats := query.Lookup("executionStats").Document()
	report := struct {
		Indexes           []string `json:"indexes"`
		CollectionScan    bool     `json:"collection_scan"`
		DocumentsExamined int64    `json:"documents_examined"`
		KeysExamined      int64    `json:"keys_examined"`
	}{Indexes: []string{}, DocumentsExamined: stats.Lookup("totalDocsExamined").AsInt64(), KeysExamined: stats.Lookup("totalKeysExamined").AsInt64()}
	recordWinningPlan(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: winning}, &report.Indexes, &report.CollectionScan)
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(err)
	}
}

func recordWinningPlan(value bson.RawValue, indexes *[]string, scan *bool) {
	switch value.Type {
	case bson.TypeEmbeddedDocument:
		document := value.Document()
		if stage, ok := document.Lookup("stage").StringValueOK(); ok && stage == "COLLSCAN" {
			*scan = true
		}
		if name, ok := document.Lookup("indexName").StringValueOK(); ok {
			*indexes = append(*indexes, name)
		}
		elements, err := document.Elements()
		if err != nil {
			panic(err)
		}
		for _, element := range elements {
			recordWinningPlan(element.Value(), indexes, scan)
		}
	case bson.TypeArray:
		children, err := value.Array().Values()
		if err != nil {
			panic(err)
		}
		for _, child := range children {
			recordWinningPlan(child, indexes, scan)
		}
	}
}

type taskReceiptFixtureSample struct {
	Kind, Project, Principal, Request, Credential string
	ExpectedLease                                 string `json:"expected_lease"`
}

func verifyReturnTaskReceipt(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	if database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy" {
		panic("task receipt inspection requires the isolated return database")
	}
	var sample taskReceiptFixtureSample
	if err := json.Unmarshal([]byte(os.Getenv("MANTIS_FIXTURE_RETURN_TASK_RECEIPT_SAMPLE")), &sample); err != nil {
		panic("invalid task receipt fixture")
	}
	if sample.Project != "ready-project" && sample.Project != "empty-return-receipts" {
		panic("unexpected task receipt fixture project")
	}
	const tenant = "ready-check-team"
	key := storage.CommandKey{Project: sample.Project, Principal: sample.Principal, Kind: sample.Kind, RequestID: sample.Request}
	db := client.Database(database)
	var result map[string]any
	switch sample.Kind {
	case "create-task":
		result = readReturnTaskCreation(ctx, db, tenant, key)
	case "claim-task", "claim-next":
		result = probeReturnTaskClaim(ctx, db, tenant, key, sample)
	case storage.PostgresCheckpointReceiptKind:
		body := readReturnControlBody(ctx, db, tenant, key)
		result = map[string]any{"body_sha256": fmt.Sprintf("%x", sha256.Sum256(body))}
	default:
		panic("unexpected task receipt fixture kind")
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func readReturnTaskCreation(ctx context.Context, db *mongo.Database, tenant string, key storage.CommandKey) map[string]any {
	var header struct{ Count int }
	if err := db.Collection("command_receipts").FindOne(ctx, returnControlReceiptWhere(tenant, key)).Decode(&header); err != nil {
		panic(err)
	}
	filter := bson.D{{Key: "_id.receipt.tenant", Value: tenant}, {Key: "_id.receipt.project", Value: key.Project},
		{Key: "_id.receipt.principal", Value: key.Principal}, {Key: "_id.receipt.kind", Value: key.Kind}, {Key: "_id.receipt.request", Value: key.RequestID}}
	cursor, err := db.Collection("task_receipt_items").Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.ordinal", Value: 1}}))
	if err != nil {
		panic(err)
	}
	var items []struct{ Value storage.RuntimeTask }
	if err := cursor.All(ctx, &items); err != nil {
		panic(err)
	}
	if len(items) != header.Count {
		panic("task receipt count differs from the stored creation items")
	}
	tasks := make([]map[string]any, 0, len(items))
	for _, item := range items {
		row := item.Value
		tasks = append(tasks, map[string]any{"id": row.ID, "title": row.Title, "status": row.Status, "version": row.Version})
	}
	return map[string]any{"tasks": tasks}
}

func probeReturnTaskClaim(ctx context.Context, db *mongo.Database, tenant string, key storage.CommandKey,
	sample taskReceiptFixtureSample) map[string]any {
	if sample.Credential == "" {
		panic("sealed outcome inspection requires the original fixture credential")
	}
	body := readReturnControlBody(ctx, db, tenant, key)
	cipher, err := storage.NewClaimReceiptCipher(storage.ClaimReceiptKey(sample.Credential))
	if err != nil {
		panic(err)
	}
	raw, err := cipher.Open(nil, nil, body, storage.ClaimReceiptCoordinates(tenant, key))
	if err != nil {
		panic(err)
	}
	defer clear(raw)
	var lease *storage.TaskLease
	if err := json.Unmarshal(raw, &lease); err != nil {
		panic(err)
	}
	result := map[string]any{"body_sha256": fmt.Sprintf("%x", sha256.Sum256(body)), "empty": lease == nil}
	if lease != nil {
		var row struct{ Value storage.RuntimeTask }
		filter := bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "_id.project", Value: key.Project}, {Key: "_id.task", Value: lease.TaskID}}
		if err := db.Collection("tasks").FindOne(ctx, filter).Decode(&row); err != nil {
			panic(err)
		}
		result["original_lease_matches"] = lease.Token == sample.ExpectedLease && lease.AgentID == key.Principal
		result["lease_active"] = row.Value.Status == "doing" && row.Value.Holder == lease.AgentID &&
			row.Value.Generation == lease.LeaseGeneration && row.Value.LeaseUntil != nil
	}
	return result
}

func flipReturnTaskReceipt(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	agent := os.Getenv("MANTIS_FIXTURE_RETURN_TASK_RECEIPT_AGENT")
	if database != "mantis_contract_return_target" || agent == "" {
		panic("task receipt mutation requires the isolated return fixture and Agent")
	}
	command := storage.CommandKey{Project: "ready-project", Principal: agent, Kind: storage.PostgresCheckpointReceiptKind,
		RequestID: "return-checklist-approve-latest-checkpoint"}
	flipReturnReceiptBody(ctx, client.Database(database), "ready-check-team", command)
}

const controlReceiptFixtureChange = "return-reviewed-checklist"

type controlReceiptFixtureSample struct {
	Kind, Request, Token string
	TokenID              string    `json:"token_id"`
	AgentID              string    `json:"agent_id"`
	Expires              time.Time `json:"expires_at"`
	Generation           int64
}

func verifyReturnControlReceipt(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	owner := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || owner == "" {
		panic("control receipt inspection requires isolated fixture coordinates")
	}
	var sample controlReceiptFixtureSample
	if err := json.Unmarshal([]byte(os.Getenv("MANTIS_FIXTURE_RETURN_CONTROL_SAMPLE")), &sample); err != nil {
		panic("invalid control receipt fixture")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	db := client.Database(database)
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}
	result, err := probeReturnControlReceipt(ctx, store, db, key, owner, sample)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		result = map[string]any{"code": denied.Code}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func probeReturnControlReceipt(ctx context.Context, store *storageMongo.Store, db *mongo.Database, key storage.ProjectKey,
	owner string, sample controlReceiptFixtureSample) (map[string]any, error) {
	if sample.Kind == "writeback:"+controlReceiptFixtureChange {
		access := storage.TaskWritebackAccess{ProjectKey: key, Change: controlReceiptFixtureChange, Credential: owner}
		record, err := store.ReadWritebackReceipt(ctx, access, sample.Request)
		if err != nil {
			return nil, err
		}
		body := readReturnControlBody(ctx, db, key.Tenant, access.ReceiptKey(sample.Request))
		return map[string]any{"body_sha256": fmt.Sprintf("%x", sha256.Sum256(body)), "outcome": record.Receipt.Outcome,
			"recorded_at": record.Receipt.RecordedAt, "file_sha256": record.Receipt.FileSHA256, "confirmation_id": record.Report.ConfirmationID}, nil
	}
	command := storage.CommandKey{Project: key.Project, Principal: "@owner", Kind: sample.Kind, RequestID: sample.Request}
	body := readReturnControlBody(ctx, db, key.Tenant, command)
	result := map[string]any{"body_sha256": fmt.Sprintf("%x", sha256.Sum256(body))}
	if sample.Kind == storage.CredentialRenewalKind {
		var metadata storage.RuntimeCredentialMetadata
		if err := json.Unmarshal(body, &metadata); err != nil {
			return nil, err
		}
		result["original_matches"] = controlCredentialFixtureMatches(metadata, sample)
		return result, nil
	}
	if sample.Kind != storage.CredentialIssuanceKind && sample.Kind != storage.CredentialRotationKind {
		panic("unexpected credential receipt fixture kind")
	}
	original, err := storage.NewClaimReceiptCipher(storage.CredentialRotationKey(owner))
	if err != nil {
		return nil, err
	}
	other, err := storage.NewClaimReceiptCipher(storage.CredentialRotationKey(owner + "-different-fixture-owner"))
	if err != nil {
		return nil, err
	}
	coordinates := storage.ClaimReceiptCoordinates("", command)
	raw, err := original.Open(nil, nil, body, coordinates)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	var issued storage.RuntimeIssuedCredential
	if err := json.Unmarshal(raw, &issued); err != nil {
		return nil, err
	}
	wrong, denied := other.Open(nil, nil, body, coordinates)
	clear(wrong)
	result["original_matches"] = issued.Token == sample.Token && controlCredentialFixtureMatches(issued.RuntimeCredentialMetadata, sample)
	result["wrong_owner_denied"] = denied != nil
	actor, err := store.AuthenticateRuntime(storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST), key.Tenant, issued.Token)
	if err != nil {
		var rejected *storage.TaskClaimError
		if !errors.As(err, &rejected) || rejected.Code != "UNAUTHORIZED" {
			return nil, err
		}
	}
	result["original_active"] = err == nil && actor.ID == sample.AgentID && actor.Project == issued.Actor.Project
	return result, nil
}

func controlCredentialFixtureMatches(item storage.RuntimeCredentialMetadata, expected controlReceiptFixtureSample) bool {
	return item.TokenID == expected.TokenID && item.Actor.ID == expected.AgentID &&
		item.Generation == expected.Generation && item.Expires.Equal(expected.Expires)
}

func returnControlReceiptWhere(tenant string, key storage.CommandKey) bson.D {
	return bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "_id.project", Value: key.Project},
		{Key: "_id.principal", Value: key.Principal}, {Key: "_id.kind", Value: key.Kind}, {Key: "_id.request", Value: key.RequestID}}
}

func readReturnControlBody(ctx context.Context, db *mongo.Database, tenant string, key storage.CommandKey) []byte {
	var row struct{ Body []byte }
	if err := db.Collection("command_receipts").FindOne(ctx, returnControlReceiptWhere(tenant, key)).Decode(&row); err != nil {
		panic(err)
	}
	return row.Body
}

func flipReturnControlReceipt(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	request := os.Getenv("MANTIS_FIXTURE_RETURN_CONTROL_REQUEST")
	if database != "mantis_contract_return_target" || request != "return-postgres-confirm" {
		panic("control receipt mutation requires the isolated return fixture")
	}
	const tenant = "ready-check-team"
	db := client.Database(database)
	command := storage.CommandKey{Project: "ready-project", Principal: "@project", Kind: "writeback:" + controlReceiptFixtureChange, RequestID: request}
	flipReturnReceiptBody(ctx, db, tenant, command)
}

func mongoReturnActivationInsertFault(ctx context.Context, client *mongo.Client, enabled bool) {
	command := bson.D{{Key: "configureFailPoint", Value: "failCommand"}}
	if enabled {
		command = append(command, bson.E{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
			bson.E{Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"insert"}},
				{Key: "errorCode", Value: 121}, {Key: "appName", Value: "mantis-hub"}}})
	} else {
		command = append(command, bson.E{Key: "mode", Value: "off"})
	}
	if err := client.Database("admin").RunCommand(ctx, command).Err(); err != nil {
		panic(err)
	}
}

func mongoReturnActivationFixture(ctx context.Context, client *mongo.Client, action string) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	switch database {
	case "mantis_return_seal_a", "mantis_return_seal_b", "mantis_return_activated_copy":
	default:
		panic("activation fixture requires the isolated return database")
	}
	db := client.Database(database)
	filter := bson.D{{Key: "_id.tenant", Value: "postgres-return-seal"}}
	if action == "inspect-fixture-mongo-activation" {
		count := func(phase string) int64 {
			value, err := db.Collection("tenant_write_lanes").CountDocuments(ctx, append(filter, bson.E{Key: "phase", Value: phase}))
			if err != nil {
				panic(err)
			}
			return value
		}
		receipts, err := db.Collection("mongo_return_activations").CountDocuments(ctx, bson.D{})
		if err != nil || receipts > 1 {
			panic("could not read unique activation receipt")
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"open": count("writable"), "sealed": count("sealed"), "receipt": receipts == 1}); err != nil {
			panic(err)
		}
		return
	}
	delta := 1
	if action == "reset-fixture-mongo-activation-project" {
		delta = -1
	}
	filter = append(filter, bson.E{Key: "_id.project", Value: "return-seal-project"})
	result, err := db.Collection("projects").UpdateOne(ctx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "event_cursor", Value: delta}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic("failed to change the isolated activation project fixture")
	}
}

func changeReturnUnknownReceipt(ctx context.Context, client *mongo.Client, insert bool) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	if database != "mantis_contract_return_target" {
		panic("unknown receipt mutation requires the isolated return fixture")
	}
	collection := client.Database(database).Collection("command_receipts")
	command := storage.CommandKey{Project: "ready-project", Principal: "@project", Kind: "unmapped-fixture", RequestID: "extra-return-receipt"}
	filter := returnControlReceiptWhere("ready-check-team", command)
	if insert {
		identity := bson.D{{Key: "tenant", Value: "ready-check-team"}, {Key: "project", Value: command.Project},
			{Key: "principal", Value: command.Principal}, {Key: "kind", Value: command.Kind}, {Key: "request", Value: command.RequestID}}
		if _, err := collection.InsertOne(ctx, bson.D{{Key: "_id", Value: identity},
			{Key: "fingerprint", Value: strings.Repeat("0", 64)}, {Key: "count", Value: 1}}); err != nil {
			panic(err)
		}
		return
	}
	result, err := collection.DeleteOne(ctx, filter)
	if err != nil || result.DeletedCount != 1 {
		panic("failed to remove the unknown receipt fixture")
	}
}

func flipReturnReceiptBody(ctx context.Context, db *mongo.Database, tenant string, command storage.CommandKey) {
	old := readReturnControlBody(ctx, db, tenant, command)
	body := bytes.Clone(old)
	body[len(body)-1] ^= 1
	filter := append(returnControlReceiptWhere(tenant, command), bson.E{Key: "body", Value: old})
	result, err := db.Collection("command_receipts").UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "body", Value: body}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic("failed to mutate the isolated receipt fixture")
	}
}

const returnRunnerFixtureProject = "postgres-native-runner"

func verifyRunnerTerminalReplay(ctx context.Context, client *mongo.Client) {
	ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Tenant: "postgres-return-seal", Project: "return-settled-runner"},
		RequestID: "runner-success"}
	var observer storage.RunnerExecutions
	var body []byte
	if dsn := os.Getenv("MANTIS_FIXTURE_RUNNER_POSTGRES_DSN"); dsn != "" {
		target, err := url.Parse(dsn)
		if err != nil || target.Hostname() != "127.0.0.1" || target.Path != "/mantis_test_mongo_return_seal" ||
			target.Query().Get("sslmode") != "verify-full" {
			panic("terminal replay requires the isolated PostgreSQL TLS fixture")
		}
		store, err := storagePostgres.Open(ctx, dsn, storagePostgres.Options{})
		if err != nil {
			panic(err)
		}
		defer func() { _ = store.Close() }()
		observer = store
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			panic(err)
		}
		defer pool.Close()
		key := storage.RunnerTerminalReceiptKey(ref.Project, ref.RequestID)
		if err := pool.QueryRow(ctx, `SELECT body FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2
			AND principal_id=$3 AND kind=$4 AND request_id=$5`, ref.Tenant, key.Project, key.Principal, key.Kind, key.RequestID).Scan(&body); err != nil {
			panic(err)
		}
	} else {
		database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
		if database != "mantis_return_seal_a" && database != "mantis_return_seal_b" {
			panic("terminal replay requires an isolated activated MongoDB fixture")
		}
		store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
		if err != nil {
			panic(err)
		}
		defer func() { _ = store.Close(context.Background()) }()
		observer = store
		var row struct {
			TerminalResponse []byte `bson:"terminal_response"`
		}
		if err := client.Database(database).Collection("runner_dispatches").FindOne(ctx,
			bson.D{{Key: "_id.tenant", Value: ref.Tenant}, {Key: "_id.project", Value: ref.Project}, {Key: "_id.request", Value: ref.RequestID}}).Decode(&row); err != nil {
			panic(err)
		}
		body = row.TerminalResponse
	}
	input := storage.RunnerObservation{Status: "succeeded", RunID: os.Getenv("MANTIS_FIXTURE_RUNNER_RESULT_ID"),
		Evidence: os.Getenv("MANTIS_FIXTURE_RUNNER_RESULT_EVIDENCE")}
	replay, err := observer.ObserveRunnerDispatch(ctx, ref, "fixture_replay", input)
	if err != nil || replay.Status != input.Status || replay.RunID != input.RunID || replay.Key != os.Getenv("MANTIS_FIXTURE_RUNNER_RESULT_KEY") {
		panic(fmt.Errorf("terminal replay did not return the original dispatch: %w", err))
	}
	encoded, err := json.Marshal(replay)
	if err != nil || !bytes.Equal(body, encoded) {
		panic("active target did not replay the stored terminal response bytes")
	}
	input.Evidence += "\nChanged fixture evidence"
	_, err = observer.ObserveRunnerDispatch(ctx, ref, "fixture_replay", input)
	var conflict *storage.TaskClaimError
	if !errors.As(err, &conflict) || conflict.Code != "CONFLICT" {
		panic(fmt.Errorf("changed terminal evidence did not conflict: %w", err))
	}
	fmt.Printf("%x\n", sha256.Sum256(body))
}

func verifyReturnRunner(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	task := os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_TASK")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" || task == "" {
		panic("return Runner inspection requires isolated fixture coordinates")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: returnRunnerFixtureProject}
	result, err := probeReturnRunner(ctx, store, client.Database(database), key, task, credential)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		result = map[string]any{"code": denied.Code}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func probeReturnRunner(ctx context.Context, store *storageMongo.Store, db *mongo.Database, key storage.ProjectKey,
	task, credential string) (map[string]any, error) {
	view, err := store.ReadRunnerTaskDispatch(ctx, storage.TaskAccess{ProjectKey: key, TaskID: task, Credential: credential})
	if err != nil {
		return nil, err
	}
	policy, err := store.ReadRunnerAutoPolicy(ctx, key, os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_OWNER"))
	if err != nil {
		return nil, err
	}
	if view.Dispatch == nil || view.Dispatch.Target == nil {
		panic("migrated Runner task has no dispatch")
	}
	pending, err := store.PendingRunnerDispatches(ctx, key.Tenant, view.Dispatch.Target.BaseURL)
	if err != nil {
		return nil, err
	}
	request := os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_FIRST_ATTEMPT")
	var previous struct{ Value storage.Dispatch }
	filter := returnRunnerFixtureDispatch(request)
	if err := db.Collection("runner_dispatches").FindOne(ctx, filter).Decode(&previous); err != nil {
		return nil, err
	}
	failedRetry, err := readReturnRunnerRetry(ctx, db, key, os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_FAILED"))
	if err != nil {
		return nil, err
	}
	reblockedRetry, err := readReturnRunnerRetry(ctx, db, key, os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_REBLOCKED"))
	if err != nil {
		return nil, err
	}
	return map[string]any{"dispatch": view.Dispatch, "targets": view.Targets, "request_id": view.RequestID, "evidence": view.Evidence,
		"can_resume": view.CanResume, "policy": policy, "earlier_attempt": previous.Value, "pending": len(pending),
		"failed_requires_retry": failedRetry, "reblocked_requires_retry": reblockedRetry}, nil
}

func readReturnRunnerRetry(ctx context.Context, db *mongo.Database, key storage.ProjectKey, task string) (bool, error) {
	var row struct {
		Retry bool `bson:"runner_retry_required"`
	}
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project}, {Key: "_id.task", Value: task}}
	err := db.Collection("tasks").FindOne(ctx, filter).Decode(&row)
	return row.Retry, err
}

func returnRunnerFixtureDispatch(request string) bson.D {
	if request != "runner-failed-first" {
		panic("Runner inspection requires the fixed fixture request")
	}
	return bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: returnRunnerFixtureProject},
		{Key: "_id.request", Value: request}}
}

func flipReturnRunner(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	if database != "mantis_contract_return_target" {
		panic("Runner mutation requires the isolated return target")
	}
	filter := returnRunnerFixtureDispatch(os.Getenv("MANTIS_FIXTURE_RETURN_RUNNER_FIRST_ATTEMPT"))
	flip := bson.D{{Key: "$cond", Value: bson.A{
		bson.D{{Key: "$eq", Value: bson.A{"$evidence", "Changed Runner evidence"}}}, "$fixture_previous_evidence", "Changed Runner evidence",
	}}}
	oldEvidence := bson.D{{Key: "$cond", Value: bson.A{
		bson.D{{Key: "$eq", Value: bson.A{"$evidence", "Changed Runner evidence"}}}, "$$REMOVE", "$evidence",
	}}}
	result, err := client.Database(database).Collection("runner_dispatches").UpdateOne(ctx, filter,
		mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "evidence", Value: flip},
			{Key: "fixture_previous_evidence", Value: oldEvidence}}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic("failed to mutate the isolated Runner fixture")
	}
}

type registrationReturnSample struct {
	ID    string `json:"id"`
	Input struct {
		Code, Name, Proof string
		RequestID         string `json:"request_id"`
	} `json:"input"`
	Decision struct {
		Decision  string
		RequestID string `json:"request_id"`
	} `json:"decision"`
	ClaimRequest       string    `json:"claim_request"`
	OriginalCredential string    `json:"original_credential"`
	OriginalExpires    time.Time `json:"original_expires"`
	CurrentCredential  string    `json:"current_credential"`
	UnusedCode         string    `json:"unused_code"`
	ConsumedCode       string    `json:"consumed_code"`
}

func verifyReturnRegistrations(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" {
		panic("return registration inspection requires isolated fixture coordinates")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}
	inbox, err := store.ListRuntimeRegistrations(ctx, key, credential)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) || denied.Code != "FORBIDDEN" {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	var sample registrationReturnSample
	if err := json.Unmarshal([]byte(os.Getenv("MANTIS_FIXTURE_RETURN_REGISTRATION_SAMPLE")), &sample); err != nil {
		panic("invalid return registration fixture")
	}
	result := probeReturnRegistrationReceipts(ctx, client.Database(database), key, sample)
	result["inbox"] = inbox
	result["original_auth"] = returnRegistrationAuth(ctx, store, key, sample.ID, sample.OriginalCredential)
	result["current_auth"] = returnRegistrationAuth(ctx, store, key, sample.ID, sample.CurrentCredential)
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func probeReturnRegistrationReceipts(ctx context.Context, db *mongo.Database, key storage.ProjectKey, sample registrationReturnSample) map[string]any {
	digest := func(value string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(value))) }
	readReceipt := func(command storage.CommandKey) storage.Receipt {
		var row struct {
			Fingerprint           string
			CredentialFingerprint string `bson:"credential_fingerprint"`
			Body                  []byte
		}
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
			{Key: "_id.principal", Value: command.Principal}, {Key: "_id.kind", Value: command.Kind}, {Key: "_id.request", Value: command.RequestID}}
		if err := db.Collection("command_receipts").FindOne(ctx, filter).Decode(&row); err != nil {
			panic(err)
		}
		return storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}
	}
	submitKey := storage.RegistrationSubmissionKey(key.Project, digest(sample.Input.Code), sample.Input.RequestID)
	submitReceipt := readReceipt(submitKey)
	submission, err := storage.RecoverRegistrationSubmission(submitReceipt, digest(sample.Input.Proof), digest(sample.Input.Name))
	if err != nil {
		panic(err)
	}
	decisionKey := (storage.RegistrationDecisionCommand{ID: sample.ID, RequestID: sample.Decision.RequestID}).ReceiptKey(key.Project)
	decision := readReceipt(decisionKey)
	var publicDecision storage.RuntimeRegistration
	if err := json.Unmarshal(decision.Body, &publicDecision); err != nil {
		panic(err)
	}
	publicDecision.Created = publicDecision.Created.UTC()
	publicDecision.Expires = publicDecision.Expires.UTC()
	publicDecision.Updated = publicDecision.Updated.UTC()
	claimKey := storage.RegistrationClaimReceiptKey(key.Project, sample.ID, sample.ClaimRequest)
	claim := readReceipt(claimKey)
	opened, err := storage.OpenRegistrationClaim(sample.Input.Proof, claimKey, claim)
	if err != nil {
		panic(err)
	}
	_, denied := storage.OpenRegistrationClaim(digest(sample.Input.Proof), claimKey, claim)
	unused := readReturnFixtureInvitation(ctx, db, key, digest(sample.UnusedCode))
	consumed := readReturnFixtureInvitation(ctx, db, key, digest(sample.ConsumedCode))
	return map[string]any{"submission": submission, "decision": publicDecision,
		"receipt_hashes": map[string]string{
			submitKey.Kind: digest(string(submitReceipt.Body)), decisionKey.Kind: digest(string(decision.Body)), claimKey.Kind: digest(string(claim.Body)),
		},
		"sealed_claim_exact": opened.Token == sample.OriginalCredential && opened.Expires.Equal(sample.OriginalExpires) &&
			opened.Actor.ID == sample.ID && opened.Actor.Name == sample.Input.Name && opened.Actor.Scope == "read",
		"wrong_proof_denied": denied != nil, "scopes": []string{unused.Scope, consumed.Scope},
		"unused_expires": unused.Expires, "consumed_expires": consumed.Expires,
		"unused_consumed": unused.Used != nil, "direct_consumed": consumed.Used != nil}
}

type returnFixtureInvitation struct {
	Project, Scope string
	Approval       bool       `bson:"approval_required"`
	Expires        time.Time  `bson:"expires_at"`
	ExpiresOffset  int        `bson:"expires_before_millisecond"`
	Used           *time.Time `bson:"used_at"`
}

func readReturnFixtureInvitation(ctx context.Context, db *mongo.Database, key storage.ProjectKey, digest string) returnFixtureInvitation {
	var invitation returnFixtureInvitation
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.digest", Value: digest}}
	if err := db.Collection("agent_enrollments").FindOne(ctx, filter).Decode(&invitation); err != nil {
		panic(err)
	}
	if invitation.Project != key.Project || invitation.Approval {
		panic("migrated direct invitation has different project or approval policy")
	}
	invitation.Expires = invitation.Expires.Add(-time.Duration(invitation.ExpiresOffset))
	return invitation
}

func returnRegistrationAuth(ctx context.Context, store *storageMongo.Store, key storage.ProjectKey, id, credential string) string {
	actor, err := store.AuthenticateRuntime(ctx, key.Tenant, credential)
	if err != nil {
		var denied *storage.TaskClaimError
		if errors.As(err, &denied) && denied.Code == "UNAUTHORIZED" {
			return denied.Code
		}
		panic(err)
	}
	if actor.ID != id || actor.Project != key.Project || actor.Scope != "read" {
		panic("migrated registration authenticated as a different Agent")
	}
	return "accepted"
}

func flipReturnRegistration(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	id := os.Getenv("MANTIS_FIXTURE_RETURN_REGISTRATION_ID")
	if database != "mantis_contract_return_target" || id == "" {
		panic("registration mutation requires the isolated return target")
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.registration", Value: id},
		{Key: "value.project", Value: "ready-project"}, {Key: "value.state", Value: "rejected"}}
	flip := bson.D{{Key: "$cond", Value: bson.A{
		bson.D{{Key: "$eq", Value: bson.A{"$value.name", "Rejected registration"}}}, "Changed registration", "Rejected registration",
	}}}
	result, err := client.Database(database).Collection("agent_registrations").UpdateOne(ctx, filter,
		mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "value.name", Value: flip}}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic("failed to mutate isolated registration fixture")
	}
}

func verifyReturnRules(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	project := os.Getenv("MANTIS_FIXTURE_RETURN_RULE_PROJECT")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		(project != "ready-project" && project != "migrated-review-scope") || credential == "" {
		panic("return modern rule inspection requires isolated fixture coordinates")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	channel := os.Getenv("MANTIS_FIXTURE_RETURN_RULE_CHANNEL")
	if channel == "" {
		channel = storage.CredentialChannelREST
	}
	ctx = storage.WithCredentialRequestChannel(ctx, channel)
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: project}
	result, err := probeReturnRules(ctx, store, client.Database(database), key, credential)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		result = map[string]any{"code": denied.Code}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func probeReturnRules(ctx context.Context, store *storageMongo.Store, db *mongo.Database, key storage.ProjectKey, credential string) (map[string]any, error) {
	if slug := os.Getenv("MANTIS_FIXTURE_RETURN_RULE_SET"); slug != "" {
		draft, err := store.ReadRuntimeRuleDraft(ctx, key.Tenant, credential, slug)
		if err != nil {
			return nil, err
		}
		release, err := store.ReadRuntimeRuleRelease(ctx, key.Tenant, credential, slug, 3)
		if err != nil {
			return nil, err
		}
		unpublished, err := store.ReadRuntimeRuleDraft(ctx, key.Tenant, credential, "unpublished-migration-draft")
		if err != nil {
			return nil, err
		}
		grants, err := store.ListRuntimeRuleGrants(ctx, key.Tenant, credential,
			storage.RuleGrantActor{Project: key.Project, AgentID: os.Getenv("MANTIS_FIXTURE_RETURN_RULE_AGENT")})
		return map[string]any{"draft": draft, "release": release, "unpublished": unpublished, "grants": grants}, err
	}
	repository := os.Getenv("MANTIS_FIXTURE_RETURN_REPOSITORY")
	rendering, err := store.ReadRuntimeRuleRendering(ctx, key, credential, repository, "", "codex")
	if err != nil {
		return nil, err
	}
	draft, override, err := probeReturnRuleDelegation(ctx, store, db, key, credential)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"blocks": rendering.Blocks, "edit_draft": draft, "edit_override": override}
	if id := os.Getenv("MANTIS_FIXTURE_RETURN_RULE_REQUEST"); id != "" {
		states, err := store.ListRuntimeRuleSyncReceipts(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		result["workspace_states"] = states
		var row struct{ Body []byte }
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
			{Key: "_id.principal", Value: os.Getenv("MANTIS_FIXTURE_RETURN_RULE_AGENT")},
			{Key: "_id.kind", Value: "report_rule_sync"}, {Key: "_id.request", Value: id}}
		if err := db.Collection("command_receipts").FindOne(ctx, filter).Decode(&row); err != nil {
			return nil, err
		}
		result["workspace_receipt"] = json.RawMessage(row.Body)
	}
	return result, nil
}

func probeReturnRuleDelegation(ctx context.Context, store *storageMongo.Store, db *mongo.Database, key storage.ProjectKey, credential string) (bool, bool, error) {
	if storage.CredentialRequestChannel(ctx) == storage.CredentialChannelMCP {
		_, draft, override, err := store.ReadRuntimeRuleGrantsForDiscovery(ctx, key.Tenant, credential)
		return draft, override, err
	}
	// REST edit methods stay fenced. Check the stored credential-bound delegation after the authorized read.
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
		{Key: "_id.channel", Value: storage.CredentialChannelREST}, {Key: "enabled", Value: true},
		{Key: "credential", Value: fmt.Sprintf("%x", sha256.Sum256([]byte(credential)))}}
	cursor, err := db.Collection("rule_grants").Find(ctx, filter)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var draft, override bool
	for cursor.Next(ctx) {
		var row struct {
			ID struct{ Resource string } `bson:"_id"`
		}
		if err := cursor.Decode(&row); err != nil {
			return false, false, err
		}
		draft = draft || row.ID.Resource == storage.RuleSetResource
		override = override || row.ID.Resource == storage.ProjectRuleResource
	}
	return draft, override, cursor.Err()
}

func replaceReturnFrozenRule(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	version, err := strconv.Atoi(os.Getenv("MANTIS_FIXTURE_RETURN_RULE_VERSION"))
	if database != "mantis_contract_return_target" || err != nil || version < 1 {
		panic("return rule release mutation requires its isolated fixture coordinates")
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.slug", Value: "migrated-rule-catalog"},
		{Key: "_id.release", Value: 1}, {Key: "_id.path", Value: "policy.md"}, {Key: "_id.target", Value: "all"}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: version}}}}
	if result, err := client.Database(database).Collection("rule_set_release_files").UpdateOne(ctx, filter, update); err != nil || result.ModifiedCount != 1 {
		panic("return rule release fixture did not update the requested file")
	}
}

func verifyReturnLegacyRules(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	project := os.Getenv("MANTIS_FIXTURE_RETURN_LEGACY_PROJECT")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		(project != "ready-project" && project != "migrated-review-scope") || credential == "" {
		panic("return legacy rule inspection requires its isolated fixture coordinates")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: project}
	rules, err := store.ReadRuntimeLegacyRules(ctx, key, credential)
	result := map[string]any{"rules": rules}
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		result = map[string]any{"code": denied.Code}
	} else {
		refs, err := store.ReadRuntimeLegacyRuleReferences(ctx, key, credential)
		if err != nil {
			panic(err)
		}
		result["references"] = refs
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: project}}
		query := options.Find().SetSort(bson.D{{Key: "priority", Value: 1}, {Key: "_id.slug", Value: 1}})
		cursor, err := client.Database(database).Collection("legacy_rule_bindings").Find(ctx, filter, query)
		if err != nil {
			panic(err)
		}
		defer func() { _ = cursor.Close(ctx) }()
		bindings := make([]storage.RuleBinding, 0, len(refs))
		for cursor.Next(ctx) {
			var row struct {
				ID       struct{ Slug string } `bson:"_id"`
				Version  *int
				Priority int
			}
			if err := cursor.Decode(&row); err != nil {
				panic(err)
			}
			bindings = append(bindings, storage.RuleBinding{Project: project, Slug: row.ID.Slug, Version: row.Version, Priority: row.Priority})
		}
		if err := cursor.Err(); err != nil {
			panic(err)
		}
		result["bindings"] = bindings
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func replaceReturnLegacyRule(ctx context.Context, client *mongo.Client, action string) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	version, err := strconv.Atoi(os.Getenv("MANTIS_FIXTURE_RETURN_LEGACY_VERSION"))
	if database != "mantis_contract_return_target" || err != nil || version <= 0 {
		panic("return legacy rule mutation requires its isolated fixture coordinates")
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.slug", Value: "legacy-handover-checks"}}
	var update bson.D
	collection := "legacy_rule_heads"
	if action == "replace-fixture-mongo-return-legacy-head" {
		update = bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: version}}}}
	} else {
		collection = "legacy_rule_versions"
		filter = append(filter, bson.E{Key: "_id.version", Value: version})
		update = bson.D{{Key: "$set", Value: bson.D{{Key: "body", Value: os.Getenv("MANTIS_FIXTURE_RETURN_LEGACY_BODY")}}}}
	}
	if result, err := client.Database(database).Collection(collection).UpdateOne(ctx, filter, update); err != nil || result.ModifiedCount != 1 {
		panic("return legacy rule fixture did not update the requested row")
	}
}

func returnPlanSentinel(ctx context.Context, client *mongo.Client, action string) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	if database != "mantis_contract_return_target" {
		panic("return OpenSpec sentinel requires the isolated fixture database")
	}
	db := client.Database(database)
	stages := db.Collection("plan_stages")
	id := bson.D{{Key: "tenant", Value: "ready-check-team"}, {Key: "project", Value: "ready-project"},
		{Key: "change", Value: "return-only-sentinel"}, {Key: "reference", Value: "return-only-sentinel"}}
	switch action {
	case "insert-fixture-mongo-return-plan-sentinel":
		row := bson.D{{Key: "_id", Value: id}, {Key: "expected_version", Value: 0}, {Key: "manifest", Value: []byte{1}}}
		if _, err := stages.InsertOne(ctx, row); err != nil {
			panic(err)
		}
	case "remove-fixture-mongo-return-plan-sentinel":
		if result, err := stages.DeleteOne(ctx, bson.D{{Key: "_id", Value: id}}); err != nil || result.DeletedCount != 1 {
			panic("return OpenSpec sentinel was not removed")
		}
	case "count-fixture-mongo-return-plan-rows":
		counts := make(map[string]int64)
		for _, name := range []string{"plan_previews", "plan_stages", "plan_bundle_parts", "plan_import_conflicts"} {
			count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
			if err != nil {
				panic(err)
			}
			counts[name] = count
		}
		if err := json.NewEncoder(os.Stdout).Encode(counts); err != nil {
			panic(err)
		}
	}
}

func verifyReturnPlan(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	change := os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_CHANGE")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" || !storage.ValidRuntimeIdentifier(change) {
		panic("return OpenSpec inspection requires isolated fixture coordinates")
	}
	keyFile := os.Getenv("MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE")
	store, err := storageMongo.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), database, storageMongo.Options{ContentKeyFile: keyFile})
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}
	history, err := store.ListRuntimePlanImports(ctx, key, credential, change)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	conflicts, err := store.ListRuntimePlanConflicts(ctx, key, credential, change)
	if err != nil {
		panic(err)
	}
	ring, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		panic(err)
	}
	result := map[string]any{"history": history, "conflicts": conflicts}
	plans, err := store.ListRuntimePlans(ctx, key, credential, change)
	if err != nil {
		panic(err)
	}
	if len(plans) == 1 {
		result["updated_at"] = plans[0].Updated
	}
	db := client.Database(database)
	if id := os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_STAGE"); id != "" {
		var row struct {
			Manifest []byte
			Preview  string `bson:"preview_id"`
		}
		filter := returnPlanFilter(change, id)
		if err := db.Collection("plan_stages").FindOne(ctx, filter).Decode(&row); err != nil {
			panic(err)
		}
		result["manifest"] = json.RawMessage(openReturnPlanFixture(ring, key, change, id, "manifest", "", row.Manifest))
		result["completed_preview"] = row.Preview
		result["uploaded"] = readReturnPlanFixtureParts(ctx, db, ring, key, change, id, "stage-file")
	}
	if id := os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_PREVIEW"); id != "" {
		for kind, field := range map[string]string{"preview-view": "view", "preview-result": "publication"} {
			parts := readReturnPlanFixtureParts(ctx, db, ring, key, change, id, kind)
			var body []byte
			for index := 0; index < len(parts); index++ {
				body = append(body, parts[fmt.Sprintf("%08d", index)]...)
			}
			if len(body) != 0 {
				result[field] = json.RawMessage(body)
			}
		}
	}
	if id := os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_REVIEW"); id != "" {
		var row struct {
			ReviewedAt        time.Time `bson:"reviewed_at" json:"reviewed_at"`
			ReviewedBy        string    `bson:"reviewed_by" json:"reviewed_by"`
			LastSeen          time.Time `bson:"last_seen" json:"last_seen"`
			LastSeenRemainder int       `bson:"last_seen_submillis" json:"-"`
			ReviewRemainder   int       `bson:"reviewed_submillis" json:"-"`
		}
		if err := db.Collection("plan_import_conflicts").FindOne(ctx, returnPlanFilter(change, id)).Decode(&row); err != nil {
			panic(err)
		}
		row.LastSeen = row.LastSeen.UTC().Add(time.Duration(row.LastSeenRemainder))
		row.ReviewedAt = row.ReviewedAt.UTC().Add(time.Duration(row.ReviewRemainder))
		result["review"] = row
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func returnPlanFilter(change, id string) bson.D {
	return bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.change", Value: change}, {Key: "_id.reference", Value: id}}
}

func openReturnPlanFixture(ring *storage.ContentKeyring, key storage.ProjectKey, change, id, kind, part string, ciphertext []byte) []byte {
	fields := []string{kind, change, id}
	if part != "" {
		fields = append(fields, part)
	}
	binding, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	keyID, err := storage.ContentEnvelopeKeyID(ciphertext)
	if err != nil || keyID != ring.ActiveID() {
		panic("return OpenSpec parts must use the target key")
	}
	body, err := ring.Open("mantis-mongodb-plan/v1:"+key.Tenant, key.Project, binding, ciphertext)
	if err != nil {
		panic(err)
	}
	return body
}

func readReturnPlanFixtureParts(ctx context.Context, db *mongo.Database, ring *storage.ContentKeyring, key storage.ProjectKey, change, id, kind string) map[string]string {
	filter := append(returnPlanFilter(change, id), bson.E{Key: "_id.kind", Value: kind})
	cursor, err := db.Collection("plan_bundle_parts").Find(ctx, filter)
	if err != nil {
		panic(err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	parts := map[string]string{}
	for cursor.Next(ctx) {
		var row struct {
			ID      struct{ Part string } `bson:"_id"`
			Path    string
			Content []byte
		}
		if err := cursor.Decode(&row); err != nil {
			panic(err)
		}
		part := row.ID.Part
		if kind == "stage-file" {
			part = row.Path
		}
		body := openReturnPlanFixture(ring, key, change, id, kind, part, row.Content)
		parts[part] = string(body)
		clear(body)
	}
	if err := cursor.Err(); err != nil {
		panic(err)
	}
	return parts
}

func flipReturnPlanFile(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	change, stage := os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_CHANGE"), os.Getenv("MANTIS_FIXTURE_RETURN_PLAN_STAGE")
	if database != "mantis_contract_return_target" || !storage.ValidRuntimeIdentifier(change) || !storage.ValidRuntimeIdentifier(stage) {
		panic("return plan mutation requires its isolated fixture coordinates")
	}
	filter := append(returnPlanFilter(change, stage), bson.E{Key: "_id.kind", Value: "stage-file"}, bson.E{Key: "path", Value: "tasks.md"})
	parts := client.Database(database).Collection("plan_bundle_parts")
	var row struct{ Content []byte }
	if err := parts.FindOne(ctx, filter).Decode(&row); err != nil || len(row.Content) == 0 {
		panic("return staged file is missing")
	}
	row.Content[len(row.Content)-1] ^= 1
	if result, err := parts.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "content", Value: row.Content}}}}); err != nil || result.ModifiedCount != 1 {
		panic("return staged file fixture could not update ciphertext")
	}
}

func verifyReturnGraph(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	repository := os.Getenv("MANTIS_FIXTURE_RETURN_REPOSITORY")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" || repository == "" {
		panic("return graph inspection requires the isolated fixture database, credential and repository")
	}
	store, err := storageMongo.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), database, storageMongo.Options{
		ContentKeyFile: os.Getenv("MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE"), GraphBlobDir: os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_DIR")})
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}, RepositoryID: repository}
	status, err := store.RuntimeGraphStatus(ctx, ref, credential, os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_BRANCH"), os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_COMMIT"))
	result := map[string]any{"status": status}
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		result = map[string]any{"code": denied.Code}
	} else if status.Snapshot != nil {
		body, err := store.RuntimeGraphArtifact(ctx, ref, credential, status)
		if err != nil {
			panic(err)
		}
		result["artifact"] = json.RawMessage(body)
	}
	if request := os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_REQUEST"); request != "" {
		var row struct{ Body []byte }
		filter := bson.D{{Key: "_id.tenant", Value: ref.Tenant}, {Key: "_id.project", Value: ref.Project},
			{Key: "_id.principal", Value: "@owner"}, {Key: "_id.kind", Value: storage.GraphPublicationKind}, {Key: "_id.request", Value: request}}
		if err := client.Database(database).Collection("command_receipts").FindOne(ctx, filter).Decode(&row); err != nil {
			panic(err)
		}
		result["receipt"] = json.RawMessage(row.Body)
	}
	if buildID := os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_BUILD"); buildID != "" {
		build, err := store.ReadRuntimeGraphBuild(ctx, ref, credential, buildID)
		if err != nil {
			panic(err)
		}
		result["build"] = build
		filter := bson.D{{Key: "_id.tenant", Value: ref.Tenant}, {Key: "_id.project", Value: ref.Project},
			{Key: "_id.repository", Value: repository}, {Key: "_id.build", Value: buildID}}
		var row struct {
			Created   time.Time `bson:"created_at"`
			Remainder int       `bson:"created_submillis"`
		}
		if err := client.Database(database).Collection("repository_graph_builds").FindOne(ctx, filter).Decode(&row); err != nil {
			panic(err)
		}
		result["build_created_at"] = row.Created.UTC().Add(time.Duration(row.Remainder))
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func changeReturnGraphTarget(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	repository := os.Getenv("MANTIS_FIXTURE_RETURN_REPOSITORY")
	build := os.Getenv("MANTIS_FIXTURE_RETURN_GRAPH_BUILD")
	if database != "mantis_contract_return_target" || repository == "" || build == "" {
		panic("return graph pointer mutation requires its isolated fixture coordinates")
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.repository", Value: repository}, {Key: "_id.branch", Value: "main"}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "desired", Value: build}}}}
	result, err := client.Database(database).Collection("repository_graph_targets").UpdateOne(ctx, filter, update)
	if err != nil || result.MatchedCount != 1 {
		panic("return graph pointer fixture could not update the main branch target")
	}
}

func verifyReturnRefs(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	repository := os.Getenv("MANTIS_FIXTURE_RETURN_REPOSITORY")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" || repository == "" {
		panic("return refs inspection requires the isolated fixture database, credential and repository")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}, RepositoryID: repository}
	inventory, err := store.ReadRuntimeBranchInventory(ctx, ref, credential)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	result := map[string]any{"inventory": inventory}
	policy, err := store.ReadRuntimeRefPolicy(ctx, ref, credential)
	if err == nil {
		result["policy"] = policy
		for _, sample := range []struct{ env, kind, field string }{
			{"MANTIS_FIXTURE_RETURN_REPOSITORY_OBSERVATION", storage.BranchInventoryKind, "observation"},
			{"MANTIS_FIXTURE_RETURN_REPOSITORY_POLICY", storage.RefPolicyKind, "earlier_policy"},
		} {
			if request := os.Getenv(sample.env); request != "" {
				var row struct{ Body []byte }
				filter := bson.D{{Key: "_id.tenant", Value: ref.Tenant}, {Key: "_id.project", Value: ref.Project}, {Key: "_id.principal", Value: "@owner"},
					{Key: "_id.kind", Value: sample.kind}, {Key: "_id.request", Value: request}}
				if err := client.Database(database).Collection("command_receipts").FindOne(ctx, filter).Decode(&row); err != nil {
					panic(err)
				}
				result[sample.field] = json.RawMessage(row.Body)
			}
		}
	} else {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) || denied.Code != "FORBIDDEN" {
			panic(err)
		}
		result["policy_code"] = denied.Code
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func changeReturnRefPolicy(ctx context.Context, client *mongo.Client, reset bool) {
	const database = "mantis_contract_return_target"
	repository := os.Getenv("MANTIS_FIXTURE_RETURN_REPOSITORY")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || repository == "" {
		panic("ref policy changes require the isolated fixture database and its repository")
	}
	branch := "feature/ref"
	if reset {
		branch = "review"
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"}, {Key: "_id.repository", Value: repository}}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("repository_ref_policies")
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "grants.0.branches.0", Value: branch}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture's branch authorization: %v %v", result, err))
	}
}

func verifyReturnFile(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	conflict := os.Getenv("MANTIS_FIXTURE_RETURN_FILE_CONFLICT")
	var file storage.MemoryFileRef
	err := json.Unmarshal([]byte(os.Getenv("MANTIS_FIXTURE_RETURN_FILE")), &file)
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		credential == "" || conflict == "" || err != nil || file.Project != "ready-project" || file.Version < 1 {
		panic("return file inspection requires an isolated database, conflict, credential and pinned version")
	}
	store, err := storageMongo.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), database,
		storageMongo.Options{ContentKeyFile: os.Getenv("MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE")})
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: file.Project}
	doc, err := store.ReadRuntimeMemoryFileConflict(ctx, key, credential, conflict)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	preview, err := store.RetainRuntimeMemoryFiles(ctx, key, credential, storage.MemoryFileRetentionInput{
		Project: key.Project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 20,
	})
	if err != nil {
		panic(err)
	}
	db := client.Database(database)
	var pin struct {
		Actor     string    `bson:"pinned_by" json:"actor"`
		At        time.Time `bson:"pinned_at" json:"at"`
		Remainder int       `bson:"pinned_submillis" json:"-"`
	}
	pinFilter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
		{Key: "_id.scope", Value: "file"}, {Key: "_id.key", Value: file.Address().Key}, {Key: "_id.version", Value: file.Version}}
	if err := db.Collection("memory_file_pins").FindOne(ctx, pinFilter).Decode(&pin); err != nil {
		panic(err)
	}
	pin.At = pin.At.UTC().Add(time.Duration(pin.Remainder))
	var protected struct{ Incoming []byte }
	if err := db.Collection("memory_file_conflicts").FindOne(ctx, returnFileConflictFilter(conflict)).Decode(&protected); err != nil {
		panic(err)
	}
	keyID, err := storage.ContentEnvelopeKeyID(protected.Incoming)
	if err != nil {
		panic(err)
	}
	result := map[string]any{"conflict": doc, "pin": pin, "candidates": preview.FileVersions, "key_id": keyID,
		"encrypted": !bytes.Contains(protected.Incoming, []byte(doc.Incoming))}
	for _, receipt := range []struct{ kind, actor, environment, label string }{
		{"memory-file-sync", "owner", "MANTIS_FIXTURE_RETURN_FILE_REQUEST", "sync_receipt"},
		{storage.KnowledgeRetentionKind, "@owner", "MANTIS_FIXTURE_RETURN_RETENTION_REQUEST", "retention_receipt"},
	} {
		if request := os.Getenv(receipt.environment); request != "" {
			var row struct{ Body []byte }
			filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project}, {Key: "_id.kind", Value: receipt.kind},
				{Key: "_id.principal", Value: receipt.actor}, {Key: "_id.request", Value: request}}
			if err := db.Collection("command_receipts").FindOne(ctx, filter).Decode(&row); err != nil {
				panic(err)
			}
			result[receipt.label] = json.RawMessage(row.Body)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func returnFileConflictFilter(conflict string) bson.D {
	return bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"}, {Key: "_id.id", Value: conflict}}
}

func flipReturnFileCandidate(ctx context.Context, client *mongo.Client) {
	const database = "mantis_contract_return_target"
	id := os.Getenv("MANTIS_FIXTURE_RETURN_FILE_CONFLICT")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || id == "" {
		panic("file candidate changes require the isolated return fixture and its conflict ID")
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("memory_file_conflicts")
	filter := returnFileConflictFilter(id)
	var row struct{ Incoming []byte }
	if err := collection.FindOne(ctx, filter).Decode(&row); err != nil || len(row.Incoming) == 0 {
		panic(fmt.Sprintf("could not read the protected fixture candidate: %v", err))
	}
	row.Incoming[len(row.Incoming)-1] ^= 1
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "incoming", Value: row.Incoming}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture candidate: %v %v", result, err))
	}
}

func readReturnMemoryTombstone(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	key := os.Getenv("MANTIS_FIXTURE_RETURN_MEMORY_KEY")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || key == "" {
		panic("tombstone inspection requires an isolated return fixture and project memory key")
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.scope", Value: "project"}, {Key: "_id.key", Value: key}}
	var row struct {
		Deleted   time.Time `bson:"deleted_at"`
		Remainder int       `bson:"deleted_submillis"`
		Through   int       `bson:"retired"`
	}
	if err := client.Database(database).Collection("memory_heads").FindOne(ctx, filter).Decode(&row); err != nil {
		panic(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"deleted_at": row.Deleted.UTC().Add(time.Duration(row.Remainder)), "through": row.Through,
	}); err != nil {
		panic(err)
	}
}

func verifyReturnMemory(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	var ref storage.MemoryRef
	err := json.Unmarshal([]byte(os.Getenv("MANTIS_FIXTURE_RETURN_MEMORY")), &ref)
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		credential == "" || err != nil || ref.Project != "ready-project" {
		panic("return memory inspection requires the isolated fixture database, credential and memory address")
	}
	store, err := storageMongo.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), database,
		storageMongo.Options{ContentKeyFile: os.Getenv("MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE")})
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: ref.Project}
	if query := os.Getenv("MANTIS_FIXTURE_RETURN_MEMORY_SEARCH"); query != "" {
		keys := []string{}
		err := store.WalkRuntimeMemoryCatalog(ctx, key, credential, storage.MemoryCatalogFilter{Scope: ref.Scope, SearchText: query, Limit: 20},
			func(row storage.RuntimeMemoryRecord) (bool, error) {
				keys = append(keys, row.Key)
				return true, nil
			})
		if err != nil {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(keys); err != nil {
			panic(err)
		}
		return
	}
	record, err := store.ReadRuntimeMemory(ctx, key, credential, ref)
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	history, err := store.ListRuntimeMemoryHistory(ctx, key, credential, ref, "")
	if err != nil {
		panic(err)
	}
	versions := make([]int, 0, len(history))
	for _, row := range history {
		versions = append(versions, row.Version)
	}
	result := inspectReturnMemory(ctx, client.Database(database), key, record)
	result["record"], result["history"] = record, versions
	if request := os.Getenv("MANTIS_FIXTURE_RETURN_MEMORY_REQUEST"); request != "" {
		var receipt struct{ Body []byte }
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
			{Key: "_id.kind", Value: storage.MemoryWriteKind}, {Key: "_id.request", Value: request}, {Key: "_id.principal", Value: record.Author}}
		if err := client.Database(database).Collection("command_receipts").FindOne(ctx, filter).Decode(&receipt); err != nil {
			panic(err)
		}
		result["receipt"] = json.RawMessage(receipt.Body)
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func inspectReturnMemory(ctx context.Context, db *mongo.Database, key storage.ProjectKey, record storage.RuntimeMemoryRecord) map[string]any {
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project}, {Key: "_id.scope", Value: record.Scope},
		{Key: "_id.task", Value: record.TaskID}, {Key: "_id.owner", Value: record.Owner}, {Key: "_id.key", Value: record.Key}}
	var head struct {
		Retired int
		Search  *struct {
			KeyID   string `bson:"key_id" json:"key_id"`
			Version int    `json:"version"`
		}
	}
	if err := db.Collection("memory_heads").FindOne(ctx, filter).Decode(&head); err != nil {
		panic(err)
	}
	var sealed struct{ Content []byte }
	filter = append(filter, bson.E{Key: "_id.version", Value: record.Version})
	if err := db.Collection("memory_revisions").FindOne(ctx, filter).Decode(&sealed); err != nil {
		panic(err)
	}
	keyID, err := storage.ContentEnvelopeKeyID(sealed.Content)
	if err != nil {
		panic(err)
	}
	return map[string]any{"key_id": keyID, "encrypted": !bytes.Contains(sealed.Content, []byte(record.Body)),
		"retired": head.Retired, "search": head.Search}
}

func readReturnCatalog(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	if database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy" {
		panic("catalog inspection requires an isolated return fixture")
	}
	db := client.Database(database)
	var gate struct {
		Catalog struct {
			SourceAuthorizationVersion int64 `bson:"source_authorization_version"`
		}
	}
	if err := db.Collection("mongo_return_gate").FindOne(ctx, bson.D{{Key: "_id", Value: "database"}}).Decode(&gate); err != nil {
		panic(err)
	}
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "return-graph-only"}}
	planKeys, err := db.Collection("plan_content_keys").CountDocuments(ctx, filter)
	if err != nil {
		panic(err)
	}
	graphKeys, err := db.Collection("repository_graph_content_keys").CountDocuments(ctx, filter)
	if err != nil {
		panic(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]int64{
		"source_authorization_version": gate.Catalog.SourceAuthorizationVersion,
		"graph_only_plan_keys":         planKeys, "graph_only_graph_keys": graphKeys,
	}); err != nil {
		panic(err)
	}
}

func changeReturnMemorySearch(ctx context.Context, client *mongo.Client, reset bool) {
	const database = "mantis_contract_return_target"
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database {
		panic("memory search changes require the isolated return fixture")
	}
	change := 1
	if reset {
		change = -1
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("memory_heads")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.scope", Value: "project"}, {Key: "_id.key", Value: "cutover/repair-guide"}}
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "search.version", Value: change}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture memory projection: %v %v", result, err))
	}
}

func flipReturnDocument(ctx context.Context, client *mongo.Client) {
	const database = "mantis_contract_return_target"
	name := os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || name == "" {
		panic("document changes require the isolated return fixture and a fixture document name")
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("plan_documents")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.change", Value: ""}, {Key: "_id.task", Value: ""}, {Key: "_id.name", Value: name}, {Key: "_id.version", Value: 1}}
	var row struct {
		Content []byte
	}
	if err := collection.FindOne(ctx, filter).Decode(&row); err != nil {
		panic(err)
	}
	row.Content[len(row.Content)-1] ^= 1
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "content", Value: row.Content}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture document: %v %v", result, err))
	}
}

func verifyReturnDocument(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	name := os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT")
	version, err := strconv.Atoi(os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT_VERSION"))
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		credential == "" || name == "" || err != nil {
		panic("return document inspection requires the isolated fixture database, credential and document address")
	}
	store, err := storageMongo.OpenWithOptions(ctx, os.Getenv("MANTIS_MONGODB_URI"), database,
		storageMongo.Options{ContentKeyFile: os.Getenv("MANTIS_FIXTURE_RETURN_CONTENT_KEY_FILE")})
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}
	scope := storage.DocumentScope{Project: key.Project, TaskID: os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT_TASK"),
		Change: os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT_CHANGE")}
	document, err := store.ReadRuntimePlanDocument(ctx, key, credential, storage.DocumentRef{DocumentScope: scope, Name: name, Version: version})
	if err != nil {
		var denied *storage.TaskClaimError
		if !errors.As(err, &denied) {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"code": denied.Code}); err != nil {
			panic(err)
		}
		return
	}
	db := client.Database(database)
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
		{Key: "_id.change", Value: document.Change}, {Key: "_id.task", Value: document.TaskID},
		{Key: "_id.name", Value: document.Name}, {Key: "_id.version", Value: document.Version}}
	var sealed struct {
		Content []byte
	}
	if err := db.Collection("plan_documents").FindOne(ctx, filter).Decode(&sealed); err != nil {
		panic(err)
	}
	keyID, err := storage.ContentEnvelopeKeyID(sealed.Content)
	if err != nil {
		panic(err)
	}
	result := map[string]any{"document": document, "key_id": keyID, "encrypted": !bytes.Contains(sealed.Content, document.Content)}
	if request := os.Getenv("MANTIS_FIXTURE_RETURN_DOCUMENT_REQUEST"); request != "" {
		var receipt struct {
			Body []byte
		}
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
			{Key: "_id.kind", Value: storage.DocumentWriteKind}, {Key: "_id.request", Value: request},
			{Key: "_id.principal", Value: document.Author}}
		if err := db.Collection("command_receipts").FindOne(ctx, filter).Decode(&receipt); err != nil {
			panic(err)
		}
		result["receipt"] = json.RawMessage(receipt.Body)
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func verifyReturnHistory(ctx context.Context) {
	database, task := os.Getenv("MANTIS_FIXTURE_RETURN_DB"), os.Getenv("MANTIS_FIXTURE_RETURN_HISTORY_TASK")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || task == "" || credential == "" {
		panic("return history inspection requires the isolated fixture database, task and credential")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	in := storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: "ready-check-team", Project: "ready-project"}, TaskID: task, Credential: credential}
	row, err := store.ReadRuntimeTask(ctx, in)
	if err != nil {
		panic(err)
	}
	latest, err := store.ReadRuntimeLatestCheckpoint(ctx, in)
	if err != nil {
		panic(err)
	}
	older, err := store.ListRuntimeCheckpointHistory(ctx, in, latest.Version, 1)
	if err != nil {
		panic(err)
	}
	page, err := store.ReadRuntimeProjectEvents(ctx, in.ProjectKey, in.Credential, row.Notes[0].ID-1, true)
	if err != nil {
		panic(err)
	}
	events := make(map[int64]time.Time, len(row.Notes))
	for _, event := range page.Items {
		if event.TaskID == task {
			events[event.Cursor] = event.At
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"task_id": row.ID, "notes": row.Notes, "latest": latest, "prior_versions": older, "events": events,
	}); err != nil {
		panic(err)
	}
}

func changeReturnCheckpoint(ctx context.Context, client *mongo.Client, reset bool) {
	const database = "mantis_contract_return_target"
	task := os.Getenv("MANTIS_FIXTURE_RETURN_HISTORY_TASK")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || task == "" {
		panic("checkpoint changes require the isolated return fixture and a fixture task ID")
	}
	text := "Changed historical snapshot without changing row count"
	if reset {
		text = "Retain the first handoff checkpoint"
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("task_checkpoints")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.task", Value: task}, {Key: "_id.version", Value: int64(1)}}
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "snapshot.nextstep", Value: text}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture checkpoint: %v %v", result, err))
	}
}

func shiftReturnCheckpointTime(ctx context.Context, client *mongo.Client, reset bool) {
	const database = "mantis_contract_return_target"
	task := os.Getenv("MANTIS_FIXTURE_RETURN_HISTORY_TASK")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || task == "" {
		panic("timestamp changes require the isolated return fixture and a fixture task ID")
	}
	delta := 1
	if reset {
		delta = -1
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("task_checkpoints")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.task", Value: task}, {Key: "_id.version", Value: int64(1)},
		{Key: "saved_at_submillis", Value: bson.D{{Key: "$exists", Value: true}}}}
	change := bson.D{{Key: "$inc", Value: bson.D{{Key: "saved_at_submillis", Value: delta}}}}
	result, err := collection.UpdateOne(ctx, filter, change)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change fixture checkpoint precision: %v %v", result, err))
	}
}

func verifyReturnReview(ctx context.Context, client *mongo.Client) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	task := os.Getenv("MANTIS_FIXTURE_RETURN_REVIEW_TASK")
	change := os.Getenv("MANTIS_FIXTURE_RETURN_REVIEW_CHANGE")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") ||
		task == "" || change == "" || credential == "" {
		panic("return review inspection requires the isolated fixture database, task, change and credential")
	}
	project := os.Getenv("MANTIS_FIXTURE_RETURN_PROJECT")
	if project == "" {
		project = "ready-project"
	}
	key := storage.ProjectKey{Tenant: "ready-check-team", Project: project}
	var row struct {
		Submission struct {
			Agent    string `bson:"agent"`
			Digest   string `bson:"credential_digest"`
			Revision int64  `bson:"revision"`
		} `bson:"submission"`
		Preference struct {
			Agent             string     `bson:"agent"`
			Until             *time.Time `bson:"until"`
			BeforeMillisecond int        `bson:"until_before_millisecond"`
		} `bson:"preference"`
	}
	filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project}, {Key: "_id.task", Value: task}}
	if err := client.Database(database).Collection("tasks").FindOne(ctx, filter).Decode(&row); err != nil {
		panic(err)
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	pending, err := store.PendingWriteback(ctx, storage.TaskWritebackAccess{
		ProjectKey: key, Change: change, Credential: os.Getenv("MANTIS_OWNER_TOKEN"),
	})
	if err != nil {
		panic(err)
	}
	var preferredUntil *time.Time
	if row.Preference.Until != nil {
		value := row.Preference.Until.UTC().Add(-time.Duration(row.Preference.BeforeMillisecond))
		preferredUntil = &value
	}
	result := map[string]any{
		"preferred_until": preferredUntil,
		"submission": map[string]any{"agent": row.Submission.Agent, "revision": row.Submission.Revision,
			"original_credential": row.Submission.Digest == fmt.Sprintf("%x", sha256.Sum256([]byte(credential)))},
		"preferred_agent": row.Preference.Agent,
		"pending":         storage.PendingChecklistTasks(pending),
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func changeReturnFixtureGrant(ctx context.Context, client *mongo.Client, reset bool) {
	const database = "mantis_contract_return_target"
	agent := os.Getenv("MANTIS_FIXTURE_RETURN_AGENT")
	if os.Getenv("MANTIS_FIXTURE_RETURN_DB") != database || agent == "" {
		panic("grant changes require the isolated return fixture and a fixture Agent ID")
	}
	scope := "admin"
	if reset {
		scope = "read"
	}
	collection := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority())).Collection("project_grants")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "migrated-review-scope"}, {Key: "_id.actor", Value: agent}}
	result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "scope", Value: scope}}}})
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("could not change the fixture grant: %v %v", result, err))
	}
}

func readReturnAuthorityTimes(ctx context.Context) {
	database, agent := os.Getenv("MANTIS_FIXTURE_RETURN_DB"), os.Getenv("MANTIS_FIXTURE_RETURN_AGENT")
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || agent == "" || owner == "" {
		panic("authority time inspection requires an isolated return fixture, Agent and Owner")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	const tenant = "ready-check-team"
	tokens, err := store.ListRuntimeCredentials(ctx, storage.RuntimeCredentialChange{Tenant: tenant, AgentID: agent, OwnerCredential: owner}, 0)
	if err != nil {
		panic(err)
	}
	agents, err := store.ListRuntimeAgents(ctx, storage.ProjectKey{Tenant: tenant, Project: "ready-project"}, owner)
	if err != nil {
		panic(err)
	}
	for _, identity := range agents {
		if identity.ID == agent {
			if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"tokens": tokens, "heartbeat": identity.LastHeartbeat}); err != nil {
				panic(err)
			}
			return
		}
	}
	panic("Agent has no restored project presence")
}

func verifyReturnAuthority(ctx context.Context) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	credential := os.Getenv("MANTIS_FIXTURE_RETURN_CREDENTIAL")
	channel := os.Getenv("MANTIS_FIXTURE_RETURN_CHANNEL")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || credential == "" ||
		(channel != storage.CredentialChannelREST && channel != storage.CredentialChannelMCP) {
		panic("return authority requires an isolated fixture and an explicit credential and channel")
	}
	store, err := storageMongo.Open(ctx, os.Getenv("MANTIS_MONGODB_URI"), database)
	if err != nil {
		panic(err)
	}
	defer func() { _ = store.Close(context.Background()) }()
	const tenant = "ready-check-team"
	ctx = storage.WithCredentialRequestChannel(ctx, channel)
	actor, err := store.AuthenticateRuntime(ctx, tenant, credential)
	if project := os.Getenv("MANTIS_FIXTURE_RETURN_PROJECT"); project != "" && err == nil {
		key := storage.ProjectKey{Tenant: tenant, Project: project}
		if task := os.Getenv("MANTIS_FIXTURE_RETURN_SCOPE_TASK"); task != "" {
			_, err = store.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: task, Credential: credential})
		} else {
			err = store.CheckRuntimeProjectRead(ctx, key, credential)
		}
	}
	var result any = map[string]any{"id": actor.ID, "owner": actor.Owner, "project": actor.Project, "scope": actor.Scope}
	if err != nil {
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) {
			panic(err)
		}
		result = map[string]string{"code": fault.Code}
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}

func inspectReturnCore(ctx context.Context, client *mongo.Client, action string) {
	database := os.Getenv("MANTIS_FIXTURE_RETURN_DB")
	task := os.Getenv("MANTIS_FIXTURE_RETURN_TASK")
	if (database != "mantis_contract_return_target" && database != "mantis_contract_return_target_copy") || task == "" {
		panic("return inspection requires the isolated fixture database and task ID")
	}
	db := client.Database(database, options.Database().SetWriteConcern(writeconcern.Majority()))
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.task", Value: task}}
	if action == "insert-fixture-mongo-return-event" || action == "remove-fixture-mongo-return-event" {
		id := bson.D{{Key: "tenant", Value: "ready-check-team"}, {Key: "project", Value: "ready-project"}, {Key: "cursor", Value: int64(1)}}
		collection := db.Collection("project_events")
		if action == "insert-fixture-mongo-return-event" {
			if _, err := collection.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "value", Value: bson.D{}}}); err != nil {
				panic(err)
			}
		} else {
			if _, err := collection.DeleteOne(ctx, bson.D{{Key: "_id", Value: id}}); err != nil {
				panic(err)
			}
		}
		fmt.Println("true")
		return
	}
	if action != "read-fixture-mongo-return-core" {
		title := "Changed target row without changing the row count"
		if action == "reset-fixture-mongo-return-task" {
			title = os.Getenv("MANTIS_FIXTURE_RETURN_TITLE")
		}
		result, err := db.Collection("tasks").UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{{Key: "value.title", Value: title}}}})
		if err != nil || result.ModifiedCount != 1 {
			panic(fmt.Sprintf("failed to change the fixture task: %v %v", result, err))
		}
		fmt.Println("true")
		return
	}
	type taskValues struct {
		ID     string `bson:"id" json:"id"`
		Title  string `bson:"title" json:"title"`
		Status string `bson:"status" json:"status"`
	}
	var row struct {
		Value taskValues `bson:"value"`
	}
	if err := db.Collection("tasks").FindOne(ctx, filter).Decode(&row); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		panic(err)
	}
	counts := make(map[string]int64)
	for _, name := range []string{"projects", "repository_bindings", "plans", "tasks", "task_dependencies", "project_events"} {
		count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
		if err != nil {
			panic(err)
		}
		counts[name] = count
	}
	var dependencies []struct {
		ID       map[string]string `bson:"_id" json:"id"`
		Source   string            `bson:"source" json:"source"`
		Disabled bool              `bson:"disabled" json:"disabled"`
	}
	rows, err := db.Collection("task_dependencies").Find(ctx, bson.D{{Key: "_id.tenant", Value: "ready-check-team"},
		{Key: "_id.prerequisite", Value: task}}, options.Find().SetSort(bson.D{{Key: "_id.task", Value: 1}}))
	if err != nil {
		panic(err)
	}
	if err := rows.All(ctx, &dependencies); err != nil {
		panic(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"task": row.Value, "counts": counts, "dependencies": dependencies}); err != nil {
		panic(err)
	}
}

func retentionFixtureCollection(client *mongo.Client, name string) *mongo.Collection {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" {
		panic("retention mutation requires the isolated TLS contract fixture")
	}
	return client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection(name)
}

func ageFixtureRetentionFile(ctx context.Context, client *mongo.Client) {
	collection := retentionFixtureCollection(client, "memory_revisions")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.scope", Value: "file"}, {Key: "_id.key", Value: "transfer/memory/retention-fixture.md"}, {Key: "_id.version", Value: 1}}
	// Age the row solely for physical pruning. No product read opens the old envelope before deletion.
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "created_at", Value: time.Now().Add(-2 * time.Hour)}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to age the fixture file revision: %v %v", result, err))
	}
}

func setFixturePendingRetention(ctx context.Context, client *mongo.Client, pending bool) {
	collection := retentionFixtureCollection(client, "command_receipts")
	id := bson.D{{Key: "tenant", Value: "ready-check-team"}, {Key: "project", Value: "ready-project"},
		{Key: "principal", Value: "@owner"}, {Key: "kind", Value: "knowledge-retention-pending"}, {Key: "request", Value: "active"}}
	if pending {
		body := []byte(`{"RequestID":"pend-fixture-prune","FileVersions":0,"Objects":[]}`)
		if _, err := collection.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "fingerprint", Value: strings.Repeat("e", 64)},
			{Key: "count", Value: 1}, {Key: "body", Value: body}}); err != nil {
			panic(err)
		}
		return
	}
	result, err := collection.DeleteOne(ctx, bson.D{{Key: "_id", Value: id}})
	if err != nil || result.DeletedCount != 1 {
		panic(fmt.Sprintf("failed to remove the test-only pending receipt: %v %v", result, err))
	}
}

func advanceFixtureProjectClock(ctx context.Context, client *mongo.Client) {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" {
		panic("clock changes require the isolated TLS contract fixture")
	}
	collection := client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection("projects")
	filter := bson.D{{Key: "_id.tenant", Value: "clock-skew-team"}, {Key: "_id.project", Value: "clock-skew-project"}}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "lease_clock", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", (30 * time.Minute).Milliseconds()}}}}}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to set the fixture lease clock: %v %v", result, err))
	}
}

func changeFixtureReceipt(ctx context.Context, client *mongo.Client, delta int32) {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" || os.Getenv("MANTIS_TENANT_ID") != "mongo-contract" {
		panic("receipt changes require the isolated TLS contract fixture")
	}
	collection := client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection("command_receipts")
	filter := bson.D{{Key: "_id.tenant", Value: "mongo-contract"}, {Key: "_id.project", Value: "source-freeze"},
		{Key: "_id.kind", Value: "create-task"}, {Key: "_id.request", Value: "freeze-task"}}
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: delta}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to change the fixture receipt: %v %v", result, err))
	}
}

func createFixtureAccounts(ctx context.Context, endpoint, tls string) {
	database := os.Getenv("MANTIS_MONGODB_DATABASE")
	adminPassword := os.Getenv("MANTIS_FIXTURE_ADMIN_PASSWORD")
	migrationPassword := os.Getenv("MANTIS_FIXTURE_MIGRATION_PASSWORD")
	runtimePassword := os.Getenv("MANTIS_FIXTURE_RUNTIME_PASSWORD")
	if database != "mantis_contract" || len(adminPassword) < 32 || len(migrationPassword) < 32 || len(runtimePassword) < 32 {
		panic("expected generated credentials for the isolated MongoDB fixture")
	}
	uri := "mongodb://" + endpoint + "/?directConnection=true" + tls
	direct := connection(uri)
	defer func() { _ = direct.Disconnect(context.Background()) }()
	create := func(client *mongo.Client, database, user, password, role string) {
		cmd := bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: password}, {Key: "roles", Value: bson.A{role}},
			{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}
		if err := client.Database(database).RunCommand(ctx, cmd).Err(); err != nil {
			panic("could not grant the isolated MongoDB fixture role " + role)
		}
	}
	create(direct, "admin", "fixture-admin", adminPassword, "root")
	admin, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(time.Second).SetAuth(options.Credential{
		Username: "fixture-admin", Password: adminPassword, AuthSource: "admin",
	}))
	if err != nil {
		panic("could not configure the isolated MongoDB fixture administrator")
	}
	defer func() { _ = admin.Disconnect(context.Background()) }()
	create(admin, database, "fixture-migration", migrationPassword, "dbOwner")
	create(admin, database, "fixture-runtime", runtimePassword, "readWrite")
	if password := os.Getenv("MANTIS_FIXTURE_ROUNDTRIP_PASSWORD"); password != "" {
		if os.Getenv("MANTIS_FIXTURE_MONGO_PRIVATE_ENDPOINTS") == "" || len(password) < 32 {
			panic("expected a generated round-trip credential for the isolated private fixture")
		}
		roles := bson.A{}
		for _, name := range []string{database, database + "_frozen_clone", database + "_ready_clone", database + "_sealed_clone",
			database + "_return_target", database + "_return_target_occupied", database + "_return_target_copy",
			"mantis_return_seal_a", "mantis_return_seal_b", "mantis_return_activated_copy"} {
			roles = append(roles, bson.D{{Key: "role", Value: "dbOwner"}, {Key: "db", Value: name}})
		}
		if err := admin.Database("admin").RunCommand(ctx, bson.D{{Key: "createUser", Value: "fixture-roundtrip"},
			{Key: "pwd", Value: password}, {Key: "roles", Value: roles},
			{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}).Err(); err != nil {
			panic("could not grant the isolated round-trip roles")
		}
	}
	if password := os.Getenv("MANTIS_FIXTURE_MONITOR_PASSWORD"); password != "" {
		create(admin, "admin", "fixture-monitor", password, "clusterMonitor")
	}
}

func verifyFixtureProjectReplication(ctx context.Context, addresses []string) {
	const database = "mantis_contract"
	const tenant = "mongo-contract"
	project := os.Getenv("MANTIS_FIXTURE_PROJECT")
	request := os.Getenv("MANTIS_FIXTURE_PROJECT_REQUEST")
	expected, err := strconv.ParseInt(os.Getenv("MANTIS_FIXTURE_PROJECT_COUNT"), 10, 64)
	if err != nil || (expected != 0 && expected != 1) || !storage.ValidRuntimeIdentifier(project) ||
		!storage.ValidRuntimeIdentifier(request) || os.Getenv("MANTIS_MONGODB_DATABASE") != database ||
		os.Getenv("MANTIS_TENANT_ID") != tenant {
		panic("expected a project, request and row count in the isolated replica set")
	}
	scope := bson.D{{Key: "_id.tenant", Value: tenant}, {Key: "_id.project", Value: project}}
	receipt := slices.Concat(scope, bson.D{{Key: "_id.principal", Value: "@owner"},
		{Key: "_id.kind", Value: storage.ProjectCreationKind}, {Key: "_id.request", Value: request}})
	type memberRows struct {
		Member         int   `json:"member"`
		Projects       int64 `json:"projects"`
		Receipts       int64 `json:"receipts"`
		CreationEvents int64 `json:"creation_events"`
	}
	concern := readconcern.Majority()
	if expected == 0 {
		// Inspect what each member actually stores before retry, including writes
		// that would be hidden by a majority read.
		concern = readconcern.Local()
	}
	rows := make([]memberRows, 0, len(addresses))
	for member, address := range addresses {
		cfg := options.Client().ApplyURI(os.Getenv("MANTIS_MONGODB_URI")).SetHosts([]string{address}).
			SetDirect(true).SetReadPreference(readpref.Nearest()).SetReadConcern(concern).
			SetServerSelectionTimeout(time.Second)
		if cfg.TLSConfig == nil || cfg.TLSConfig.InsecureSkipVerify || cfg.Auth == nil || cfg.Auth.Username != "fixture-runtime" {
			panic("member replication checks require verified TLS and the fixture runtime user")
		}
		client, err := mongo.Connect(cfg)
		if err != nil {
			panic(err)
		}
		defer func() { _ = client.Disconnect(context.Background()) }()
		db := client.Database(database)
		var identity struct {
			Set string `bson:"setName"`
			Me  string `bson:"me"`
		}
		err = client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&identity)
		if err != nil || identity.Set != "mantis-native" || identity.Me != address {
			panic(fmt.Sprintf("direct MongoDB member %d did not confirm its replica-set address: %v", member, err))
		}
		count := func(collection string, filter bson.D) int64 {
			n, err := db.Collection(collection).CountDocuments(ctx, filter, options.Count().SetLimit(2))
			if err != nil || n > expected {
				panic(fmt.Sprintf("MongoDB member %d collection %s returned %d rows, expected %d: %v", member, collection, n, expected, err))
			}
			return n
		}
		for {
			row := memberRows{member, count("projects", scope), count("command_receipts", receipt), count("project_events", scope)}
			if row.Projects == expected && row.Receipts == expected && row.CreationEvents == expected {
				rows = append(rows, row)
				break
			}
			select {
			case <-ctx.Done():
				panic(fmt.Sprintf("MongoDB member %d did not replicate the project, receipt and creation event: %v", member, ctx.Err()))
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	evidence := struct {
		ReadConcern string       `json:"read_concern"`
		Members     []memberRows `json:"members"`
	}{concern.Level, rows}
	if err := json.NewEncoder(os.Stdout).Encode(evidence); err != nil {
		panic(err)
	}
}

func awaitFixtureMemberStates(ctx context.Context, addresses []string, tls string, minority bool) {
	clients := make([]*mongo.Client, 0, len(addresses))
	for _, address := range addresses {
		if !mongoFixtureEndpoint(address) {
			panic("expected an address from the isolated MongoDB fixture")
		}
		client := connection("mongodb://" + address + "/?directConnection=true" + tls)
		clients = append(clients, client)
		defer func() { _ = client.Disconnect(context.Background()) }()
	}
	for ctx.Err() == nil {
		var primaries, secondaries int
		for _, client := range clients {
			var state struct {
				Set       string `bson:"setName"`
				Primary   bool   `bson:"isWritablePrimary"`
				Secondary bool   `bson:"secondary"`
			}
			if client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&state) != nil || state.Set != "mantis-native" {
				continue
			}
			if state.Primary {
				primaries++
			} else if state.Secondary {
				secondaries++
			}
		}
		if (minority && secondaries == 1) || (!minority && primaries == 1 && secondaries == len(clients)-1) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	panic("MongoDB did not reach the expected replica set member states")
}

func awaitPrimary(ctx context.Context, client *mongo.Client, exclude string) string {
	for ctx.Err() == nil {
		var state struct {
			Primary bool   `bson:"isWritablePrimary"`
			Me      string `bson:"me"`
		}
		if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&state); err == nil &&
			state.Primary && state.Me != "" && state.Me != exclude {
			return state.Me
		}
		time.Sleep(200 * time.Millisecond)
	}
	panic(ctx.Err())
}

func preferUpgradedMember(ctx context.Context, client *mongo.Client, addresses []string) {
	target := os.Getenv("MANTIS_FIXTURE_UPGRADED_MEMBER")
	primary := awaitPrimary(ctx, client, "")
	if !slices.Contains(addresses, target) || target == primary {
		panic("expected the upgraded fixture member to be a secondary")
	}
	admin := client.Database("admin")
	var response struct {
		Config struct {
			Version int32
			Members []struct {
				Host     string
				Priority float64
				Extra    bson.M `bson:",inline"`
			}
			Extra bson.M `bson:",inline"`
		}
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&response); err != nil {
		panic(err)
	}
	updated := false
	for i, member := range response.Config.Members {
		if !slices.Contains(addresses, member.Host) {
			panic("reconfiguration requires an isolated fixture replica set")
		}
		if member.Host == target {
			response.Config.Members[i].Priority = 2
			updated = true
		}
	}
	if !updated {
		panic("could not find the upgraded member in the fixture configuration")
	}
	response.Config.Version++
	if err := admin.RunCommand(ctx, bson.D{{Key: "replSetReconfig", Value: response.Config}}).Err(); err != nil {
		panic(err)
	}
	if awaitPrimary(ctx, client, primary) != target {
		panic("the upgraded member did not become primary")
	}
}

func printMixedPrimaryStatus(ctx context.Context, client *mongo.Client) {
	admin := client.Database("admin")
	version, err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Raw()
	if err != nil {
		panic(err)
	}
	fcv, err := admin.RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: "featureCompatibilityVersion", Value: 1}}).Raw()
	if err != nil {
		panic(err)
	}
	status, err := admin.RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Raw()
	if err != nil {
		panic(err)
	}
	bulk, _ := status.Lookup("metrics", "commands", "bulkWrite", "total").AsInt64OK()
	failed, _ := status.Lookup("metrics", "commands", "bulkWrite", "failed").AsInt64OK()
	aborted, ok := status.Lookup("transactions", "totalAborted").AsInt64OK()
	if !ok {
		panic("expected the transaction abort counter on the mixed fixture primary")
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"version": version.Lookup("version").StringValue(), "feature_compatibility": fcv.Lookup("featureCompatibilityVersion", "version").StringValue(),
		"bulk_writes": bulk, "bulk_write_failures": failed, "transactions_aborted": aborted,
	}); err != nil {
		panic(err)
	}
}

func printLegacyBulkRejection(ctx context.Context, client *mongo.Client) {
	command := bson.D{{Key: "bulkWrite", Value: 1}, {Key: "ordered", Value: true}, {Key: "errorsOnly", Value: true},
		{Key: "ops", Value: bson.A{}}, {Key: "nsInfo", Value: bson.A{}}}
	var rejected mongo.CommandError
	if err := client.Database("admin").RunCommand(ctx, command).Err(); !errors.As(err, &rejected) {
		panic(fmt.Sprintf("expected the legacy command parser to reject the request: %v", err))
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"code": rejected.Code, "message": rejected.Message}); err != nil {
		panic(err)
	}
}

// printCapacityWriteCounters reports only aggregate counters from the isolated fixture.
func printCapacityWriteCounters(ctx context.Context, client *mongo.Client) {
	result, err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Raw()
	if err != nil {
		panic(err)
	}
	fields := map[string][]string{
		"write_conflicts":        {"metrics", "operation", "writeConflicts"},
		"transactions_aborted":   {"transactions", "totalAborted"},
		"transactions_committed": {"transactions", "totalCommitted"},
	}
	counters := make(map[string]int64, len(fields))
	for key, path := range fields {
		value, err := result.LookupErr(path...)
		count, valid := value.AsInt64OK()
		if err != nil || !valid || count < 0 {
			panic("MongoDB capacity fixture is missing counter " + key)
		}
		counters[key] = count
	}
	bulkWrites, _ := result.Lookup("metrics", "commands", "bulkWrite", "total").AsInt64OK()
	counters["client_bulk_write_commands"] = bulkWrites
	if err := json.NewEncoder(os.Stdout).Encode(counters); err != nil {
		panic(err)
	}
}
