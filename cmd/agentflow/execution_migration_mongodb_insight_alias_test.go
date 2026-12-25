// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMySQLMongoInsightAliasOptions(t *testing.T) {
	body := `{"version":1,"projectId":"project","handoffSha256":"sha","pairs":[{"archivedSourceId":"old","liveSourceId":"new"}]}`
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{body, true},
		{body + "\n\t", true},
		{body + " null", false},
		{strings.Replace(body, `"version":1`, `"Version":1`, 1), false},
		{strings.Replace(body, `"version":1`, `"version":1,"version":1`, 1), false},
		{strings.Replace(body, `"version":1`, `"version":"1"`, 1), false},
		{strings.Replace(body, `"liveSourceId":"new"`, `"liveSourceId":"new","extra":1`, 1), false},
		{strings.Replace(body, `"liveSourceId":"new"`, `"liveSourceId":"new","liveSourceId":"new"`, 1), false},
		{strings.Replace(body, `"liveSourceId":"new"`, `"liveSourceId":null`, 1), false},
	} {
		if _, err := parseInsightAliasProposal([]byte(tc.body)); (err == nil) != tc.ok {
			t.Fatalf("alias proposal parse error = %v for %s", err, tc.body)
		}
	}
	args := []string{"-" + mongoInsightAliasProposalFlag + "=alias.json", "-" + mongoInsightAliasEvidenceFlag + "=evidence.json",
		"-" + mongoInsightAliasEvidenceSHAFlag + "=approved", "-" + mongoHandoffInsightSHAFlag + "=frozen"}
	reconcile := "-" + mongoInsightReconcileFlag
	qualify := "-" + mongoInsightReconcileProofFlag
	approvals := append(append([]string{}, args...), "-"+mongoInsightAliasApprovalFlag+"=owner.json", "-"+mongoInsightAliasApprovalSHAFlag+"=approved")
	for _, tc := range []struct {
		action string
		args   []string
		ok     bool
	}{
		{migrationMongoHandoffVerify, args, true},
		{migrationMongoHandoffVerify, append(append([]string{}, args...), reconcile), true},
		{migrationMongoHandoffVerify, append(append([]string{}, args...), reconcile, qualify), true},
		{migrationMongoHandoffVerify, append(append([]string{}, args...), qualify), false},
		{migrationMongoHandoffVerify, approvals, false},
		{migrationMongoApproveInsightAliases, approvals, true},
		{migrationMongoVerifyInsightAliasApproval, approvals, true},
		{migrationMongoApproveInsightAliases, args, false},
		{migrationMongoApproveInsightAliases, append(append([]string{}, approvals...), reconcile), false},
		{migrationMongoVerifyInsightAliasApproval, nil, false},
		{migrationMongoHandoffVerify, []string{reconcile}, false},
		{migrationMongoHandoffVerify, args[:3], false},
		{migrationMongoHandoffVerify, args[1:], false},
		{migrationMongoHandoffVerify, args[3:], true},
		{migrationMongoHandoffVerify, nil, true},
		{string(executionmongo.AuthorizeMySQLMongoHandoff), args, false},
		{migrationMongoProvisionInsight, args, false},
		{migrationMongoProvisionInsight, []string{reconcile}, false},
		{migrationMongoVerifyAction, args, false},
		{"", args, false},
	} {
		fs := flag.NewFlagSet("insight-alias", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		registerMySQLMongoMigrationFlags(fs)
		if err := fs.Parse(tc.args); err != nil {
			t.Fatal(err)
		}
		if err := validateMySQLMongoCommandFlags(fs, tc.action); (err == nil) != tc.ok {
			t.Fatalf("alias flags for %q allowed = %t, want %t", tc.action, err == nil, tc.ok)
		}
	}
}

func TestMySQLMongoInsightAliasVerification(t *testing.T) {
	const env = "MANTIS_EXECUTION_TEST_MYSQL_MONGODB_INSIGHT_ALIAS"
	mode := os.Getenv(env)
	if mode == "" {
		t.Skip("requires a clean authenticated MySQL/MongoDB alias fixture")
	} else if mode != "1" && mode != "approve" {
		t.Fatalf("set %s to 1 or approve for a fresh fixture", env)
	}
	f := prepareMySQLMongoHandoffFixture(t, "insight-coverage")
	coverage, err := f.client.run(t.Context(), migrationMongoVerifyAction, f.intent.Stage, f.client.source, "-"+mongoFrozenInsightCoverageFlag)
	if err != nil {
		t.Fatal(err)
	}
	coveragePath, coverageSHA := insightProvisionFixtureFile(t, coverage)
	identities, err := f.client.run(t.Context(), migrationMongoVerifyAction, f.intent.Stage, f.client.source,
		"-"+mongoFrozenInsightExportFlag+"="+coveragePath, "-"+mongoFrozenInsightExportSHAFlag+"="+coverageSHA,
		"-"+mongoFrozenInsightReplayEvidenceFlag)
	if err != nil {
		t.Fatal(err)
	}
	evidence := executionmongo.MySQLMongoInsightAliasEvidence{Version: 1}
	if json.Unmarshal(coverage, &evidence.Coverage) != nil || json.Unmarshal(identities, &evidence.OriginalIdentities) != nil ||
		evidence.OriginalIdentities.Version != 2 || len(evidence.OriginalIdentities.Sources) != 2 || len(evidence.OriginalIdentities.Executions) != 1 {
		t.Fatal("expected the exact independent original replay export")
	}
	var payload []byte
	original := evidence.OriginalIdentities.Executions[0]
	if err := f.sourceAdmin.QueryRowContext(t.Context(), "SELECT payload FROM insight_executions WHERE id=?", original.RecordKey).Scan(&payload); err != nil {
		t.Fatal("could not read the disposable archived observation")
	}
	f.intent.FrozenInsightSHA256 = coverageSHA
	f.narrowStager(t)
	_, authorized, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source,
		f.intent, "-"+mongoHandoffInsightFileFlag+"="+coveragePath)
	if err != nil {
		t.Fatal(err)
	}
	f.assertExactDecision(t, migrationMongoHandoffVerify, authorized)
	handoffPath, handoffSHA := insightProvisionFixtureFile(t, authorized)
	provision := insightProvisionFixtureCLI{handoff: f, proofs: []string{
		"-" + mongoHandoffInsightFileFlag + "=" + coveragePath, "-" + mongoHandoffInsightSHAFlag + "=" + coverageSHA,
		"-" + mongoInsightProvisionHandoffFlag + "=" + handoffPath, "-" + mongoInsightProvisionHandoffSHAFlag + "=" + handoffSHA,
	}}
	runtimeURI := f.installRuntime(t)
	roles := f.createRole(t, "fixture_mongo_insight_alias_provision", append(f.commonPrivileges(),
		mongoHandoffFixturePrivilege(f.intent.Candidate.Database, "execution_insight_sources", "insert")))
	account := f.intent.RuntimeAccount
	if err := f.admin.Client().Database(account.Database).RunCommand(t.Context(),
		bson.D{{Key: "updateUser", Value: account.User}, {Key: "roles", Value: roles}, {Key: "writeConcern", Value: mongoHandoffFixtureMajority()}}).Err(); err != nil {
		t.Fatal("could not narrow the disposable provision principal")
	}
	target := executionmongo.MySQLMongoInsightTargetSourceID(handoffSHA, f.intent.Stage.ProjectID, fixtureOriginalInsightSource)
	credentialDigest := insightAliasFileSHA([]byte("disposable-native-insight-alias-credential"))
	approval := insightProvisionFixtureApproval(t, executionmongo.MySQLMongoInsightSourceApproval{
		Kind: "mysql-mongodb-insight-source-approval", Version: 1, ProjectID: f.intent.Stage.ProjectID, OwnerUserID: myMongoFixtureUser,
		HandoffSHA256: handoffSHA, FrozenInsightSHA256: coverageSHA, ArchivedSourceID: fixtureOriginalInsightSource, TargetSourceID: target,
		Name: "Disposable alias target", ExpiresAt: time.Now().UTC().Truncate(time.Second).Add(30 * time.Minute),
		TargetCredentialSHA256: credentialDigest,
	})
	provisioned, err := provision.run(t, migrationMongoProvisionInsight, runtimeURI, approval...)
	if err != nil {
		t.Fatal(err)
	}
	independent, err := provision.run(t, migrationMongoVerifyInsightProvision, "", approval...)
	var proof executionmongo.MySQLMongoInsightAliasProvisionProof
	if err != nil || !bytes.Equal(independent, provisioned) || json.Unmarshal(independent, &proof.Receipt) != nil {
		t.Fatal("expected a byte-exact independent provision readback")
	}
	proof.ReceiptSHA256 = insightAliasFileSHA(independent)
	evidence.Provisions = []executionmongo.MySQLMongoInsightAliasProvisionProof{proof}
	f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, handoffSHA, "worker", "lacks its exact Worker heartbeat privileges")
	pair := executionmongo.MySQLMongoInsightAliasPair{ArchivedSourceID: fixtureOriginalInsightSource, LiveSourceID: target}
	proposal := executionmongo.MySQLMongoInsightAliasProposal{Version: 1, ProjectID: f.intent.Stage.ProjectID,
		HandoffSHA256: handoffSHA, Pairs: []executionmongo.MySQLMongoInsightAliasPair{pair}}
	files := func(p executionmongo.MySQLMongoInsightAliasProposal, e executionmongo.MySQLMongoInsightAliasEvidence) []string {
		t.Helper()
		var proposalBody, evidenceBody bytes.Buffer
		if writeExecutionMigrationReport(&proposalBody, "alias proposal fixture", p) != nil ||
			writeExecutionMigrationReport(&evidenceBody, "alias evidence fixture", e) != nil {
			t.Fatal("could not encode the disposable alias request")
		}
		path, _ := insightProvisionFixtureFile(t, proposalBody.Bytes())
		evidencePath, evidenceSHA := insightProvisionFixtureFile(t, evidenceBody.Bytes())
		return []string{"-" + mongoInsightAliasProposalFlag + "=" + path,
			"-" + mongoInsightAliasEvidenceFlag + "=" + evidencePath,
			"-" + mongoInsightAliasEvidenceSHAFlag + "=" + evidenceSHA}
	}
	flags := files(proposal, evidence)
	verify := func(fixture mysqlMongoHandoffFixture, flags []string) ([]byte, error) {
		_, raw, err := fixture.decision(t, migrationMongoHandoffVerify, mongoMigrationInvalidFixtureSecret, fixture.intent, flags...)
		return raw, err
	}
	expect := func(count int) []byte {
		t.Helper()
		raw, err := verify(f, flags)
		var receipt executionmongo.MySQLMongoInsightAliasReceipt
		if err != nil {
			t.Fatal(err)
		}
		if json.Unmarshal(raw, &receipt) != nil || receipt.Kind != "mysql-mongodb-insight-alias-candidate" ||
			receipt.Version != 1 || receipt.Status != "candidate" || receipt.ProjectID != proposal.ProjectID ||
			receipt.HandoffSHA256 != handoffSHA || receipt.TargetWriteAuthorized || receipt.Reconciled != nil ||
			len(receipt.Mappings) != 1 || receipt.Mappings[0].MySQLMongoInsightAliasPair != pair || receipt.Mappings[0].OverlapCount != count ||
			bytes.Contains(raw, []byte(credentialDigest)) || bytes.Contains(raw, []byte(original.RecordID)) {
			t.Fatal("unexpected or unsafe alias candidate receipt")
		}
		return raw
	}
	reject := func(fixture mysqlMongoHandoffFixture, flags []string, marker string) {
		t.Helper()
		raw, err := verify(fixture, flags)
		if err == nil || len(raw) != 0 || !strings.Contains(err.Error(), marker) {
			t.Fatalf("expected a read-only alias refusal at %q without a receipt: %v", marker, err)
		}
	}
	expect(0)
	wrongReader := *f.client
	wrongReader.reader = f.client.stager
	wrong := f
	wrong.client = &wrongReader
	reject(wrong, flags, "exact dedicated operation login")
	mismatched := evidence
	mismatched.OriginalIdentities.Executions = []executionmongo.MySQLMongoFrozenInsightExecutionIdentity{}
	reject(f, files(proposal, mismatched), "exact original v2 identity evidence")
	mismatched = evidence
	mismatched.OriginalIdentities.Sources = append(mismatched.OriginalIdentities.Sources[:0:0], mismatched.OriginalIdentities.Sources...)
	mismatched.OriginalIdentities.Sources[1].ID = "invented-original-source"
	reject(f, files(proposal, mismatched), "approved original source commitment")
	wrongProposal := proposal
	wrongProposal.Pairs = []executionmongo.MySQLMongoInsightAliasPair{pair, pair}
	reject(f, files(wrongProposal, evidence), "duplicated or ambiguous source identities")
	wrongProposal = proposal
	wrongProposal.ProjectID = "different-project"
	reject(f, files(wrongProposal, evidence), "one exact project")

	sources := f.admin.Collection("execution_insight_sources")
	beforeSource, err := sources.FindOne(t.Context(), bson.M{"_id": target}).Raw()
	if err != nil {
		t.Fatal("missing the already independently verified source")
	}
	executions := f.admin.Collection("execution_insight_executions")
	var value domain.InsightExecution
	if json.Unmarshal(payload, &value) != nil {
		t.Fatal("invalid disposable original observation")
	}
	var archivedTokens int64
	for _, usage := range value.Usage {
		archivedTokens += usage.InputTokens + usage.OutputTokens
	}
	reconciledFlags := append(append([]string{}, flags...), "-"+mongoInsightReconcileFlag)
	expectReconciled := func(nativeCount, overlapCount, executionCount int, tokens int64) []byte {
		t.Helper()
		raw, err := verify(f, reconciledFlags)
		var receipt executionmongo.MySQLMongoInsightAliasReceipt
		want := executionmongo.MySQLMongoInsightReconciledMetrics{
			SourceCount: 2, ArchivedExecutionCount: 1, NativeExecutionCount: nativeCount,
			OverlapExecutionCount: overlapCount, ExecutionCount: executionCount, TotalTokens: tokens,
		}
		if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.TargetWriteAuthorized || receipt.Reconciled == nil ||
			*receipt.Reconciled != want || bytes.Contains(raw, []byte(credentialDigest)) || bytes.Contains(raw, []byte(original.RecordID)) {
			t.Fatalf("unexpected reconciled candidate totals: %+v, expected %+v: %v", receipt.Reconciled, want, err)
		}
		return raw
	}
	expectReconciled(0, 0, 1, archivedTokens)
	// Only the quarantined fixture admin can arrange native observations.
	// This models post-handoff data without activating the guarded runtime.
	value.URL, value.Workflow.Name = "https://example.invalid/disposable-fixture", "Native presentation"
	var nativePayload []byte
	nativePayload, err = json.Marshal(value)
	if err != nil {
		t.Fatal("could not encode the disposable native observation")
	}
	native := bson.M{"_id": insightAliasFileSHA([]byte(target + "\x00" + original.RecordID)),
		"execution_key": insightAliasFileSHA([]byte(target + "\x00" + original.ExternalExecutionID)),
		"source_id":     target, "project_id": proposal.ProjectID, "user_id": int64(0),
		"finished_at_ns": value.FinishedAt.UnixNano(), "received_at_ns": proof.Receipt.CreatedAt.Add(time.Millisecond).UnixNano(),
		"payload": nativePayload, "content_hash": insightAliasFileSHA(nativePayload)}
	insert := func(row bson.M) {
		t.Helper()
		if _, err := executions.InsertOne(t.Context(), row); err != nil {
			t.Fatal("could not seed the disposable native execution")
		}
	}
	remove := func(id string) {
		t.Helper()
		if deleted, err := executions.DeleteOne(t.Context(), bson.M{"_id": id}); err != nil || deleted.DeletedCount != 1 {
			t.Fatal("could not remove the disposable native execution")
		}
	}
	insert(native)
	first := expect(1)
	if !bytes.Equal(first, expect(1)) {
		t.Fatal("read-only alias verification did not reproduce the receipt")
	}
	expectReconciled(1, 1, 1, archivedTokens)
	extra := value
	extra.ID, extra.ExternalExecutionID = "disposable-native-only-record", "disposable-native-only-execution"
	extra.FinishedAt = proof.Receipt.CreatedAt.Truncate(time.Millisecond)
	extra.StartedAt = extra.FinishedAt.Add(-time.Second)
	extra.ExecutionDurationMs = nil
	extra.Usage = []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 13, OutputTokens: 5, CostStatus: "unknown"}}
	extraPayload, err := json.Marshal(extra)
	if err != nil {
		t.Fatal(err)
	}
	extraID := insightAliasFileSHA([]byte(target + "\x00" + extra.ID))
	insert(bson.M{"_id": extraID, "execution_key": insightAliasFileSHA([]byte(target + "\x00" + extra.ExternalExecutionID)),
		"source_id": target, "project_id": proposal.ProjectID, "user_id": int64(0),
		"finished_at_ns": extra.FinishedAt.UnixNano(), "received_at_ns": native["received_at_ns"],
		"payload": extraPayload, "content_hash": insightAliasFileSHA(extraPayload)})
	reconciled := expectReconciled(2, 1, 2, archivedTokens+18)
	if !bytes.Equal(reconciled, expectReconciled(2, 1, 2, archivedTokens+18)) {
		t.Fatal("reconciliation did not reproduce the exact mixed-project receipt")
	}
	if mode == "approve" {
		exerciseMySQLMongoInsightAliasApproval(t, f, flags, authorized, reconciled, extraID, extra, credentialDigest)
		f.rejectWorker(t, "", runtimeURI, f.intent.Candidate.IdentitySHA256, handoffSHA, "worker", "lacks its exact Worker heartbeat privileges")
		t.Log("mongo_forward_insight_alias_approval=committed_and_independently_replayed")
	}
	if _, err := executions.UpdateOne(t.Context(), bson.M{"_id": extraID}, bson.M{"$set": bson.M{"project_id": "other-project"}}); err != nil {
		t.Fatal(err)
	}
	reject(f, reconciledFlags, "outside the exact project and source")
	remove(extraID)
	nativeID := native["_id"].(string)
	beforeNative, err := executions.FindOne(t.Context(), bson.M{"_id": nativeID}).Raw()
	if err != nil {
		t.Fatal("alias verification changed the disposable native observation")
	}
	set := func(updates bson.M) {
		t.Helper()
		if _, err := executions.UpdateOne(t.Context(), bson.M{"_id": nativeID}, bson.M{"$set": updates}); err != nil {
			t.Fatal("could not arrange a disposable execution conflict")
		}
	}
	set(bson.M{"execution_key": strings.Repeat("a", 64)})
	reject(f, flags, "old, one-sided or ambiguous native execution key")
	set(bson.M{"execution_key": native["execution_key"], "project_id": "other-project"})
	reject(f, flags, "outside the exact project and source")
	value.FinishedAt = value.FinishedAt.Add(-30 * 24 * time.Hour)
	value.StartedAt = value.FinishedAt.Add(-time.Minute)
	conflict, err := json.Marshal(value)
	if err != nil {
		t.Fatal("invalid disposable conflicting observation")
	}
	set(bson.M{"project_id": proposal.ProjectID, "payload": conflict, "content_hash": insightAliasFileSHA(conflict),
		"finished_at_ns": value.FinishedAt.UnixNano()})
	reject(f, flags, "conflicting archived and native execution facts")
	set(bson.M{"payload": nativePayload, "content_hash": native["content_hash"], "finished_at_ns": native["finished_at_ns"]})

	shadow := bson.M{"_id": original.RecordKey, "execution_key": original.ExecutionKey,
		"source_id": fixtureOriginalInsightSource, "project_id": proposal.ProjectID, "user_id": int64(0),
		"finished_at_ns": native["finished_at_ns"], "received_at_ns": native["received_at_ns"],
		"payload": payload, "content_hash": insightAliasFileSHA(payload)}
	insert(shadow)
	reject(f, flags, "old, one-sided or ambiguous native execution key")
	remove(original.RecordKey)
	leases := f.admin.Collection("execution_engine_instances")
	if _, err := leases.InsertOne(t.Context(), bson.M{"_id": "disposable-active-alias-lease", "role": "worker", "lease_until": time.Now().Add(time.Minute)}); err != nil {
		t.Fatal("could not seed the disposable lease")
	}
	reject(f, flags, "no live API or Worker")
	if _, err := leases.DeleteOne(t.Context(), bson.M{"_id": "disposable-active-alias-lease"}); err != nil {
		t.Fatal("could not remove the disposable lease")
	}
	if !bytes.Equal(first, expect(1)) {
		t.Fatal("the failed checks changed the supported alias result")
	}
	afterSource, sourceErr := sources.FindOne(t.Context(), bson.M{"_id": target}).Raw()
	afterNative, nativeErr := executions.FindOne(t.Context(), bson.M{"_id": nativeID}).Raw()
	if sourceErr != nil || nativeErr != nil || !bytes.Equal(beforeSource, afterSource) || !bytes.Equal(beforeNative, afterNative) {
		t.Fatal("alias verification changed source or execution storage")
	}
	f.assertExactDecision(t, migrationMongoHandoffVerify, authorized)
	t.Log("mongo_forward_insight_alias=verified_replayed_conflicts_refused")
	t.Log("mongo_forward_insight_reconciliation=complete_deduplicated_totals")
}
