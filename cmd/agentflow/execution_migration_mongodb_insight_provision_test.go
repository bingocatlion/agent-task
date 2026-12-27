// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoInsightProvisionFlags(t *testing.T) {
	both := []string{
		"-" + mongoInsightProvisionApprovalFlag + "=owner.json",
		"-" + mongoInsightProvisionApprovalSHAFlag + "=" + strings.Repeat("a", 64),
		"-" + mongoInsightProvisionHandoffFlag + "=handoff.json",
		"-" + mongoInsightProvisionHandoffSHAFlag + "=" + strings.Repeat("b", 64),
		"-" + mongoHandoffInsightFileFlag + "=coverage.json",
		"-" + mongoHandoffInsightSHAFlag + "=" + strings.Repeat("c", 64),
	}
	for _, tc := range []struct {
		name, action string
		flags        []string
		ok           bool
	}{
		{"provision", migrationMongoProvisionInsight, both, true},
		{"read back", migrationMongoVerifyInsightProvision, both, true},
		{"missing coverage", migrationMongoProvisionInsight, both[:4], false},
		{"handoff verify stays read-only", migrationMongoHandoffVerify, both, false},
		{"ordinary verify stays read-only", migrationMongoVerifyAction, both, false},
		{"runtime guard", "", both, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet(tc.name, flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			registerMySQLMongoMigrationFlags(fs)
			if err := fs.Parse(tc.flags); err != nil {
				t.Fatal(err)
			}
			if err := validateMySQLMongoCommandFlags(fs, tc.action); (err == nil) != tc.ok {
				t.Fatalf("provision flag check = %v, allowed %t", err, tc.ok)
			}
		})
	}
}

func TestMySQLMongoInsightProvisionFixtureScope(t *testing.T) {
	candidate := executionmongo.MySQLMongoCandidate{Database: "mantis_test_execution", JournalDatabase: "mantis_test_journal"}
	intent := executionmongo.MySQLMongoProjectMigration{ProjectID: "fixture-project", BatchID: "fixture-batch"}
	want := mysqlMongoMigrationCLIArgs(migrationMongoHandoffVerify, candidate, intent)
	if !slices.Contains(want, "-db-driver=mongodb") {
		t.Fatal("handoff fixture arguments must select the MongoDB driver")
	}
	for _, action := range []string{migrationMongoProvisionInsight, migrationMongoVerifyInsightProvision} {
		want[0] = "-db-action=" + action
		if got := mysqlMongoMigrationCLIArgs(action, candidate, intent); !slices.Equal(got, want) {
			t.Fatalf("%s must use the same scoped fixture arguments as handoff verification", action)
		}
	}
}

type insightProvisionFixtureCLI struct {
	handoff mysqlMongoHandoffFixture
	proofs  []string
}

func (p insightProvisionFixtureCLI) run(t *testing.T, action, actor string, extra ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	f := p.handoff
	args := append(mysqlMongoMigrationCLIArgs(action, f.intent.Candidate, f.intent.Stage),
		"-"+mongoRuntimeAccountFlag+"="+mongoMigrationFixtureAccount(f.intent.RuntimeAccount),
		"-"+mongoVerifiedStageFlag+"="+f.intent.VerifiedStageSHA256)
	args = append(args, p.proofs...)
	args = append(args, extra...)
	cmd := exec.CommandContext(ctx, f.client.binary, args...)
	cmd.Dir = f.client.workdir
	cmd.Env = []string{
		"MANTIS_MONGODB_URI=", "MANTIS_MONGODB_DATABASE=", mongoMigrationSourceEnv + "=" + f.client.source,
		mongoInsightProvisionURIEnv + "=" + actor, mongoMigrationReaderEnv + "=" + f.client.reader,
	}
	raw, err := f.client.output(cmd)
	if credential, parseErr := url.Parse(actor); parseErr == nil && credential.User != nil {
		if password, _ := credential.User.Password(); password != "" &&
			(bytes.Contains(raw, []byte(password)) || (err != nil && strings.Contains(err.Error(), password))) {
			return nil, errors.New("provisioning printed a disposable fixture credential")
		}
	}
	return raw, err
}

func insightProvisionFixtureFile(t *testing.T, body []byte) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "approved.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, fmt.Sprintf("%x", sha256.Sum256(body))
}

func insightProvisionFixtureApproval(t *testing.T, value executionmongo.MySQLMongoInsightSourceApproval) []string {
	t.Helper()
	var body bytes.Buffer
	if err := writeExecutionMigrationReport(&body, "fixture Insight owner approval", value); err != nil {
		t.Fatal(err)
	}
	path, digest := insightProvisionFixtureFile(t, body.Bytes())
	return []string{"-" + mongoInsightProvisionApprovalFlag + "=" + path, "-" + mongoInsightProvisionApprovalSHAFlag + "=" + digest}
}

// Match fixed application diagnostics. The child process error may contain
// connection details and must never be written to the retained fixture report.
func mysqlMongoInsightSharedFixtureOutcome(err error) string {
	message := err.Error()
	for _, item := range []struct{ marker, outcome string }{
		{"dedicated MySQL source session", "source_session"},
		{"could not identify the pinned MySQL source", "source_session"},
		{"MySQL export source identity changed", "source_session"},
		{"verify the MySQL source maintenance settings", "source_fence"},
		{"verify the MySQL replication applier state", "source_fence"},
		{"verify durable MySQL maintenance and replication settings", "source_fence"},
		{"outside its read-only scope", "source_account"},
		{"dedicated MySQL source reader", "source_account"},
		{"handoff source account", "source_account"},
		{"dedicated MySQL source instance", "source_account"},
		{"MySQL source binding", "source_binding"},
		{"bounded MongoDB handoff source scope", "source_inventory"},
		{"handoff source is missing a covered relation", "source_inventory"},
		{"contains data outside the one-project MongoDB handoff", "source_inventory"},
		{"handoff differs from its independently approved source roster", "source_inventory"},
		{"original MySQL request failed (error ", "source_request"},
		{"candidate requires explicitly enabled authentication", "candidate_inventory"},
		{"candidate accounts", "candidate_inventory"},
		{"candidate database inventory", "candidate_inventory"},
		{"only the declared migration accounts", "candidate_inventory"},
		{"invalid handoff record", "candidate_witness"},
		{"exact preinstalled execution runtime fence", "candidate_witness"},
		{"exact committed project stage", "candidate_witness"},
		{"stage differs from the independently verified receipt", "candidate_witness"},
	} {
		if strings.Contains(message, item.marker) {
			return item.outcome
		}
	}
	return "other"
}

func TestMySQLMongoInsightConcurrentDiagnostics(t *testing.T) {
	const secret = "mongodb://fixture:disposable@fixture:27017"
	for _, item := range []struct{ failure, outcome string }{
		{"migration-stage could not open its dedicated MySQL source session", "source_session"},
		{"migration cutover could not verify durable MySQL maintenance and replication settings", "source_fence"},
		{"MongoDB handoff source account has privileges outside its read-only scope", "source_account"},
		{"MySQL source binding differs from the exact MongoDB handoff intent", "source_binding"},
		{"could not inspect the bounded MongoDB handoff source scope", "source_inventory"},
		{"db-action original MySQL request failed (error 1205)", "source_request"},
		{"could not verify the MongoDB migration candidate database inventory", "candidate_inventory"},
		{"MongoDB migration candidate has an invalid handoff record", "candidate_witness"},
		{"unrecognized child diagnostic", "other"},
	} {
		err := fmt.Errorf("%s: %s", item.failure, secret)
		provision, alias := insightProvisionConcurrentOutcome(nil, err), insightAliasApprovalFixtureOutcome(nil, err)
		if provision != item.outcome || alias != item.outcome {
			t.Errorf("%s: provision = %s, alias = %s", item.outcome, provision, alias)
		}
	}
}

func insightProvisionConcurrentOutcome(raw []byte, err error) string {
	if err == nil && len(raw) != 0 {
		return "receipt"
	}
	if err == nil {
		return "output_refused"
	}
	for _, diagnostic := range []struct {
		marker  string
		outcome string
	}{
		{"could not acquire the MySQL global read lock", "source_lock"},
		{"super_read_only", "source_fence"},
		{"original frozen MySQL", "source_proof"},
		{"source proof changed", "source_proof"},
		{"source digest changed", "source_proof"},
		{"no live API or Worker", "candidate_lease"},
		{"exact dedicated operation login", "candidate_account"},
		{"outside its dedicated scope", "candidate_account"},
		{"exact native source insert privilege", "candidate_account"},
		{"exact active approved owner", "candidate_owner"},
		{"unapproved native Insight source", "candidate_source"},
		{"differs from its exact owner approval", "candidate_source"},
		{"could not provision the approved native Insight source", "native_insert"},
		{"database connection or request failed", "database_request"},
		{"context deadline exceeded", "deadline"},
		{"signal: killed", "process_killed"},
		{"printed a", "output_refused"},
		{"stdout must contain", "output_refused"},
	} {
		if strings.Contains(err.Error(), diagnostic.marker) {
			return diagnostic.outcome
		}
	}
	return mysqlMongoInsightSharedFixtureOutcome(err)
}

func TestMySQLMongoInsightSourceProvision(t *testing.T) {
	const env = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_INSIGHT_SOURCE_PROVISION"
	if mode := os.Getenv(env); mode == "" {
		t.Skip("requires a clean authenticated MySQL/MongoDB provisioning fixture")
	} else if mode != "1" {
		t.Fatalf("set %s=1 for a fresh fixture", env)
	}
	f := prepareMySQLMongoHandoffFixture(t, "insight-coverage")
	coverage, err := f.client.run(t.Context(), migrationMongoVerifyAction, f.intent.Stage, f.client.source, "-"+mongoFrozenInsightCoverageFlag)
	if err != nil {
		t.Fatal(err)
	}
	coveragePath, coverageSHA := insightProvisionFixtureFile(t, coverage)
	f.intent.FrozenInsightSHA256 = coverageSHA
	f.narrowStager(t)
	_, authorization, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source,
		f.intent, "-"+mongoHandoffInsightFileFlag+"="+coveragePath)
	if err != nil {
		t.Fatal(err)
	}
	_, independent, err := f.decision(t, migrationMongoHandoffVerify, mongoMigrationInvalidFixtureSecret, f.intent)
	if err != nil || !bytes.Equal(authorization, independent) {
		t.Fatal("the independent account did not reproduce the exact approved handoff")
	}
	handoffPath, handoffSHA := insightProvisionFixtureFile(t, independent)
	cli := insightProvisionFixtureCLI{handoff: f, proofs: []string{
		"-" + mongoHandoffInsightFileFlag + "=" + coveragePath, "-" + mongoHandoffInsightSHAFlag + "=" + coverageSHA,
		"-" + mongoInsightProvisionHandoffFlag + "=" + handoffPath, "-" + mongoInsightProvisionHandoffSHAFlag + "=" + handoffSHA,
	}}
	approved := executionmongo.MySQLMongoInsightSourceApproval{
		Kind: "mysql-mongodb-insight-source-approval", Version: 1, ProjectID: f.intent.Stage.ProjectID, OwnerUserID: myMongoFixtureUser,
		HandoffSHA256: handoffSHA, FrozenInsightSHA256: coverageSHA, ArchivedSourceID: fixtureOriginalInsightSource,
		TargetSourceID: executionmongo.MySQLMongoInsightTargetSourceID(handoffSHA, f.intent.Stage.ProjectID, fixtureOriginalInsightSource),
		Name:           "Independent fixture target", ExpiresAt: time.Now().UTC().Truncate(time.Second).Add(30 * time.Minute),
		TargetCredentialSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("disposable-new-Insight-credential-fixture"))),
	}
	approval := insightProvisionFixtureApproval(t, approved)
	reject := func(action, actor, reason string, flags []string) {
		t.Helper()
		if body, err := cli.run(t, action, actor, flags...); err == nil || len(body) != 0 || !strings.Contains(err.Error(), reason) {
			t.Fatalf("expected safe refusal %q without a receipt: %v", reason, err)
		}
	}
	f.assertNoNativeInsightRows(t)
	reject(migrationMongoProvisionInsight, f.client.reader, "exact dedicated operation login", approval)
	reject(migrationMongoProvisionInsight, f.client.stager, "exact dedicated operation login", approval)
	f.assertNoNativeInsightRows(t)
	runtimeURI := f.installRuntime(t)
	reject(migrationMongoProvisionInsight, runtimeURI, "outside its dedicated scope", approval)
	verifyOnly := f.createRole(t, "fixture_mongo_insight_provision_read_only", f.commonPrivileges())
	updateRuntimeRole := func(roles bson.A) {
		t.Helper()
		account := f.intent.RuntimeAccount
		if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(),
			bson.D{{Key: "updateUser", Value: account.User}, {Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
			t.Fatal("could not restrict the disposable approved runtime principal")
		}
	}
	updateRuntimeRole(verifyOnly)
	reject(migrationMongoProvisionInsight, runtimeURI, "lacks its exact native source insert privilege", approval)
	provisionRole := f.createRole(t, "fixture_mongo_insight_provision", append(f.commonPrivileges(),
		mongoHandoffFixturePrivilege(f.intent.Candidate.Database, "execution_insight_sources", "insert")))
	updateRuntimeRole(provisionRole)
	reject(migrationMongoVerifyInsightProvision, "", "was not provisioned", approval)
	f.assertNoNativeInsightRows(t)
	writerAsVerifier := cli
	wrongReader := *f.client
	wrongReader.reader = runtimeURI
	writerAsVerifier.handoff.client = &wrongReader
	if raw, err := writerAsVerifier.run(t, migrationMongoVerifyInsightProvision, "", approval...); err == nil ||
		!strings.Contains(err.Error(), "exact dedicated operation login") || len(raw) != 0 {
		t.Fatalf("independent source verification accepted the provision writer: %v", err)
	}
	f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, handoffSHA, "worker", "lacks its exact Worker heartbeat privileges")

	live := f.admin.Collection("execution_engine_instances")
	if _, err := live.InsertOne(t.Context(), bson.M{"_id": "fixture-live-worker", "role": "worker", "lease_until": time.Now().Add(time.Minute)}); err != nil {
		t.Fatal("could not prepare a disposable live instance check")
	}
	reject(migrationMongoProvisionInsight, runtimeURI, "no live API or Worker", approval)
	if _, err := live.DeleteOne(t.Context(), bson.M{"_id": "fixture-live-worker"}); err != nil {
		t.Fatal("could not remove the disposable live instance")
	}

	f.unfreezeSource(t)
	reject(migrationMongoProvisionInsight, runtimeURI, "migration-stage requires MySQL super_read_only and performance_schema", approval)
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL super_read_only = ON")
	reject(migrationMongoProvisionInsight, runtimeURI, "requires persisted MySQL super_read_only", approval)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")
	f.assertNoNativeInsightRows(t)
	bad := approved
	bad.ArchivedSourceID = "not-in-frozen-roster"
	bad.TargetSourceID = executionmongo.MySQLMongoInsightTargetSourceID(handoffSHA, bad.ProjectID, bad.ArchivedSourceID)
	reject(migrationMongoProvisionInsight, runtimeURI, "lacks an exact original source", insightProvisionFixtureApproval(t, bad))
	bad = approved
	bad.TargetCredentialSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("disposable-handoff-fixture:"+fixtureOriginalInsightSource)))
	reject(migrationMongoProvisionInsight, runtimeURI, "not distinct from the frozen source credentials", insightProvisionFixtureApproval(t, bad))
	bad = approved
	bad.ProjectID = "outside-the-handoff-project"
	reject(migrationMongoProvisionInsight, runtimeURI, "exact approved project, original source, target identity", insightProvisionFixtureApproval(t, bad))
	bad = approved
	bad.TargetSourceID = "different-from-approved-target"
	reject(migrationMongoProvisionInsight, runtimeURI, "exact approved project, original source, target identity", insightProvisionFixtureApproval(t, bad))
	reject(migrationMongoProvisionInsight, runtimeURI, "differs from the approved SHA-256", append(append([]string(nil), approval...),
		"-"+mongoInsightProvisionApprovalSHAFlag+"="+strings.Repeat("a", 64)))

	bad = approved
	bad.OwnerUserID++
	reject(migrationMongoProvisionInsight, runtimeURI, "does not have the exact approved owner", insightProvisionFixtureApproval(t, bad))
	projects := f.admin.Collection("execution_projects")
	setOwner := func(id int64) {
		t.Helper()
		if _, err := projects.UpdateOne(t.Context(), bson.M{"_id": approved.ProjectID}, bson.M{"$set": bson.M{"owner_user_id": id}}); err != nil {
			t.Fatal("could not set the disposable target project owner")
		}
	}
	setOwner(myMongoFixtureUser + 1)
	reject(migrationMongoProvisionInsight, runtimeURI, "does not have the exact active approved owner", approval)
	setOwner(myMongoFixtureUser)

	sources := f.admin.Collection("execution_insight_sources")
	for _, conflicting := range []struct{ id, project string }{
		{fixtureOriginalInsightSource, approved.ProjectID}, {approved.TargetSourceID, "another-project"},
	} {
		hash := sha256.Sum256([]byte("disposable-conflicting-source:" + conflicting.id))
		if _, err := sources.InsertOne(t.Context(), bson.M{"_id": conflicting.id, "project_id": conflicting.project, "token_hash": fmt.Sprintf("%x", hash)}); err != nil {
			t.Fatal("could not seed a disposable conflicting source")
		}
	}
	reject(migrationMongoProvisionInsight, runtimeURI, "ambiguous, foreign or unapproved native Insight source", approval)
	if _, err := sources.DeleteMany(t.Context(), bson.M{"_id": bson.M{"$in": []string{fixtureOriginalInsightSource, approved.TargetSourceID}}}); err != nil {
		t.Fatal("could not remove the disposable conflicting sources")
	}
	f.assertNoNativeInsightRows(t)

	journalCount, err := f.journal.CountDocuments(t.Context(), bson.D{})
	if err != nil {
		t.Fatal("could not count the exact candidate journal")
	}
	type result struct {
		worker int
		raw    []byte
		err    error
	}
	start := make(chan struct{})
	resultCh := make(chan result, 2)
	var results [2]result
	for worker := range results {
		go func() {
			<-start
			raw, err := cli.run(t, migrationMongoProvisionInsight, runtimeURI, approval...)
			resultCh <- result{worker: worker, raw: raw, err: err}
		}()
	}
	close(start)
	for range results {
		result := <-resultCh
		results[result.worker] = result
	}
	a, b := results[0], results[1]
	first := insightProvisionConcurrentOutcome(a.raw, a.err)
	second := insightProvisionConcurrentOutcome(b.raw, b.err)
	comparison := "unavailable"
	if first == "receipt" && second == "receipt" {
		comparison = "different"
		if bytes.Equal(a.raw, b.raw) {
			comparison = "exact"
		}
	}
	t.Logf("mongo_insight_provision_concurrent worker1=%s worker2=%s receipt=%s", first, second, comparison)
	if comparison != "exact" {
		t.Fatal("concurrent approved provisioning did not replay exact bytes")
	}
	var receipt executionmongo.MySQLMongoInsightProvisionReceipt
	if err := json.Unmarshal(a.raw, &receipt); err != nil || receipt.ProjectID != approved.ProjectID ||
		receipt.TargetSourceID != approved.TargetSourceID || receipt.ArchivedSourceID != approved.ArchivedSourceID ||
		receipt.HandoffSHA256 != handoffSHA || receipt.FrozenInsightSHA256 != coverageSHA ||
		bytes.Contains(a.raw, []byte(approved.TargetCredentialSHA256)) {
		t.Fatal("target source receipt did not bind the approved scope or contained a credential digest")
	}
	if raw, err := cli.run(t, migrationMongoVerifyInsightProvision, "", approval...); err != nil || !bytes.Equal(raw, a.raw) {
		t.Fatalf("independent post-provision verification did not reproduce the receipt: %v", err)
	}
	if count, err := sources.CountDocuments(t.Context(), bson.D{}); err != nil || count != 1 {
		t.Fatal("target source provisioning did not create exactly one native source")
	}
	var nativeCredential struct {
		Hash string `bson:"token_hash"`
	}
	if err := sources.FindOne(t.Context(), bson.M{"_id": approved.TargetSourceID}).Decode(&nativeCredential); err != nil || nativeCredential.Hash != approved.TargetCredentialSHA256 {
		t.Fatal("target source does not bind the exact approved native credential digest")
	}
	duplicateCredential := approved
	duplicateCredential.ArchivedSourceID = fixtureUnusedInsightSource
	duplicateCredential.TargetSourceID = executionmongo.MySQLMongoInsightTargetSourceID(handoffSHA, approved.ProjectID, fixtureUnusedInsightSource)
	reject(migrationMongoProvisionInsight, runtimeURI, "already belongs to another native Insight source",
		insightProvisionFixtureApproval(t, duplicateCredential))
	if count, err := f.journal.CountDocuments(t.Context(), bson.D{}); err != nil || count != journalCount {
		t.Fatal("target source provisioning changed the migration journal")
	}
	if count, err := f.admin.Collection("execution_insight_executions").CountDocuments(t.Context(), bson.D{}); err != nil || count != 0 {
		t.Fatal("target source provisioning changed the native execution ledger")
	}
	f.assertExactDecision(t, migrationMongoHandoffVerify, independent)
	f.assertSourceFrozen(t)

	bad = approved
	bad.Name = "Different approval cannot replace the existing exact target"
	reject(migrationMongoProvisionInsight, runtimeURI, "differs from its exact owner approval", insightProvisionFixtureApproval(t, bad))
	if _, err := sources.UpdateOne(t.Context(), bson.M{"_id": approved.TargetSourceID},
		bson.M{"$set": bson.M{"revoked_at_ns": time.Now().UnixNano()}}); err != nil {
		t.Fatal("could not revoke the disposable target source")
	}
	reject(migrationMongoProvisionInsight, runtimeURI, "differs from its exact owner approval", approval)
	reject(migrationMongoVerifyInsightProvision, "", "differs from its exact owner approval", approval)
	t.Log("mongo_forward_insight_source_provision=verified_and_replayed")
}
