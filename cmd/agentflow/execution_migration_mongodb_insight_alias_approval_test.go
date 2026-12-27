// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func exerciseMySQLMongoInsightAliasApproval(t *testing.T, f mysqlMongoHandoffFixture, flags []string,
	authorized, reconciliation []byte, nativeID string, native domain.InsightExecution, credentialDigest string,
) {
	const approvalID = "insight-alias-approval"
	must := func(ok bool, marker string) {
		t.Helper()
		if !ok {
			t.Fatalf("Insight alias approval fixture failed at %s", marker)
		}
	}
	qualify := func(flags []string) (executionmongo.MySQLMongoInsightAliasQualification, []byte) {
		t.Helper()
		args := append(append([]string{}, flags...), "-"+mongoInsightReconcileFlag, "-"+mongoInsightReconcileProofFlag)
		_, raw, err := f.decision(t, migrationMongoHandoffVerify, mongoMigrationInvalidFixtureSecret, f.intent, args...)
		var receipt executionmongo.MySQLMongoInsightAliasQualification
		must(err == nil && json.Unmarshal(raw, &receipt) == nil && receipt.Kind == "mysql-mongodb-insight-alias-qualification" &&
			receipt.Version == 1 && receipt.Stage == f.intent.Stage && receipt.VerifiedStageSHA256 == f.intent.VerifiedStageSHA256 &&
			len(receipt.NativeSnapshotSHA256) == 64 && !bytes.Contains(raw, []byte(credentialDigest)), "independent-qualification")
		var typedReconciliation bytes.Buffer
		must(writeExecutionMigrationReport(&typedReconciliation, "disposable candidate reconciliation", receipt.Reconciliation) == nil &&
			bytes.Equal(typedReconciliation.Bytes(), reconciliation), "qualifier-exact-candidate-reconciliation")
		return receipt, raw
	}
	qualification, qualified := qualify(flags)
	_, again := qualify(flags)
	must(bytes.Equal(qualified, again), "independent-qualification-replay")
	var handoff executionmongo.MySQLMongoHandoffReceipt
	must(json.Unmarshal(authorized, &handoff) == nil, "detached-handoff")
	approved := executionmongo.MySQLMongoInsightAliasOwnerApproval{
		Kind: "mysql-mongodb-insight-alias-owner-approval", Version: 1, OwnerUserID: myMongoFixtureUser,
		Handoff: handoff, HandoffSHA256: insightAliasFileSHA(authorized), Qualification: qualification, QualificationSHA256: insightAliasFileSHA(qualified),
	}
	files := func(args []string, approved executionmongo.MySQLMongoInsightAliasOwnerApproval) []string {
		t.Helper()
		var body bytes.Buffer
		must(writeExecutionMigrationReport(&body, "disposable owner approval", approved) == nil, "canonical-owner-approval")
		path, digest := insightProvisionFixtureFile(t, body.Bytes())
		return append(append([]string{}, args...), "-"+mongoInsightAliasApprovalFlag+"="+path, "-"+mongoInsightAliasApprovalSHAFlag+"="+digest)
	}
	request := files(flags, approved)
	run := func(fixture mysqlMongoHandoffFixture, action string, args []string) ([]byte, error) {
		t.Helper()
		_, raw, err := fixture.decision(t, action, fixture.client.source, fixture.intent, args...)
		return raw, err
	}
	reject := func(fixture mysqlMongoHandoffFixture, action string, args []string, marker string) {
		t.Helper()
		raw, err := run(fixture, action, args)
		if err == nil || len(raw) != 0 || !strings.Contains(err.Error(), marker) {
			t.Fatalf("Insight alias approval fixture did not safely refuse %s", marker)
		}
	}
	initial, err := f.journal.CountDocuments(t.Context(), bson.D{})
	must(err == nil, "initial-journal-count")
	reject(f, migrationMongoVerifyInsightAliasApproval, request, "approval was not committed")
	wrong := f
	wrongAccount := *f.client
	wrong.client = &wrongAccount
	wrongAccount.stager = f.client.reader
	reject(wrong, migrationMongoApproveInsightAliases, request, "exact dedicated operation login")
	wrongAccount.stager, wrongAccount.reader = f.client.stager, f.client.stager
	reject(wrong, migrationMongoVerifyInsightAliasApproval, request, "exact dedicated operation login")
	otherOwner := approved
	otherOwner.OwnerUserID++
	reject(f, migrationMongoApproveInsightAliases, files(flags, otherOwner), "approved owner and original source")
	f.unfreezeSource(t)
	reject(f, migrationMongoApproveInsightAliases, request, "requires MySQL super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET GLOBAL super_read_only = ON")
	reject(f, migrationMongoApproveInsightAliases, request, "requires persisted MySQL super_read_only")
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST super_read_only = ON")

	executions := f.admin.Collection("execution_insight_executions")
	setExecution := func(value domain.InsightExecution) {
		t.Helper()
		payload, err := json.Marshal(value)
		must(err == nil, "native-fixture-payload")
		_, err = executions.UpdateOne(t.Context(), bson.M{"_id": nativeID},
			bson.M{"$set": bson.M{"payload": payload, "content_hash": insightAliasFileSHA(payload)}})
		must(err == nil, "native-fixture-replace")
	}
	beforeNative, err := executions.FindOne(t.Context(), bson.M{"_id": nativeID}).Raw()
	must(err == nil, "native-evidence-before")
	changed := native
	changed.Workflow.ID = "changed-workflow-same-mixed-totals"
	setExecution(changed)
	changedQualification, _ := qualify(flags)
	must(changedQualification.NativeSnapshotSHA256 != qualification.NativeSnapshotSHA256, "same-metrics-different-snapshot")
	reject(f, migrationMongoApproveInsightAliases, request, "differs from its independently approved qualification")
	setExecution(native)

	fences := f.admin.Collection("execution_mysql_migration_runtime_fence_v1")
	reverseFence := bson.M{"_id": "reverse-source"}
	_, err = fences.InsertOne(t.Context(), reverseFence)
	must(err == nil, "reverse-fence-before-approval")
	reject(f, migrationMongoApproveInsightAliases, request, "closed by its reverse source fence")
	_, err = fences.DeleteOne(t.Context(), reverseFence)
	must(err == nil, "reverse-fence-fixture-cleanup")
	invalidRows := []struct {
		id, message string
	}{
		{"fixture-unexpected-proof-row", "incomplete or unexpected proof rows"},
		{approvalID, "invalid Insight alias approval metadata"},
	}
	for _, row := range invalidRows {
		_, err := f.journal.InsertOne(t.Context(), bson.M{"_id": row.id})
		must(err == nil, "invalid-journal-row-fixture")
		reject(f, migrationMongoApproveInsightAliases, request, row.message)
		_, err = f.journal.DeleteOne(t.Context(), bson.M{"_id": row.id})
		must(err == nil, "invalid-journal-row-fixture-cleanup")
	}
	count, err := f.journal.CountDocuments(t.Context(), bson.D{})
	must(err == nil && count == initial, "all-refusals-left-journal-unchanged")

	type response struct {
		worker int
		raw    []byte
		err    error
	}
	responses := make(chan response, 2)
	start := make(chan struct{})
	var results [2]response
	for worker := range results {
		go func() {
			<-start
			raw, err := run(f, migrationMongoApproveInsightAliases, request)
			responses <- response{worker: worker, raw: raw, err: err}
		}()
	}
	close(start)
	for range results {
		result := <-responses
		results[result.worker] = result
	}
	first, second := results[0], results[1]
	firstOutcome, secondOutcome := insightAliasApprovalFixtureOutcome(first.raw, first.err), insightAliasApprovalFixtureOutcome(second.raw, second.err)
	comparison := "unavailable"
	if firstOutcome == "receipt" && secondOutcome == "receipt" {
		comparison = "different"
		if bytes.Equal(first.raw, second.raw) {
			comparison = "exact"
		}
	}
	count, err = f.journal.CountDocuments(t.Context(), bson.D{})
	journal := "unavailable"
	if err == nil {
		switch count - initial {
		case 0:
			journal = "unchanged"
		case 1:
			journal = "one_added"
		default:
			journal = "unexpected"
		}
	}
	t.Logf("mongo_insight_alias_approval_concurrent worker1=%s worker2=%s receipt=%s journal=%s", firstOutcome, secondOutcome, comparison, journal)
	must(comparison == "exact" && journal == "one_added", "concurrent-one-shot-approval")
	var receipt executionmongo.MySQLMongoInsightAliasApprovalReceipt
	must(json.Unmarshal(first.raw, &receipt) == nil && receipt.Kind == "mysql-mongodb-insight-alias-approval" &&
		receipt.Status == "approved" && receipt.Intent == f.intent && !receipt.TargetWriteAuthorized &&
		receipt.QualificationSHA256 == approved.QualificationSHA256 && receipt.NativeSnapshotSHA256 == qualification.NativeSnapshotSHA256 &&
		receipt.HandoffSHA256 == approved.HandoffSHA256 && receipt.OwnerUserID == myMongoFixtureUser &&
		len(receipt.Pairs) == 1 && receipt.Pairs[0] == qualification.Reconciliation.Mappings[0].MySQLMongoInsightAliasPair &&
		!bytes.Contains(first.raw, []byte(credentialDigest)), "exact-unprivileged-approval-receipt")
	independent, err := run(f, migrationMongoVerifyInsightAliasApproval, request)
	must(err == nil && bytes.Equal(independent, first.raw), "independent-byte-exact-approval-readback")
	count, err = f.journal.CountDocuments(t.Context(), bson.D{})
	must(err == nil && count == initial+1, "one-additional-append-only-journal-record")
	record, err := f.journal.FindOne(t.Context(), bson.M{"_id": approvalID}).Raw()
	must(err == nil && !bytes.Contains(record, []byte(credentialDigest)) && !bytes.Contains(record, []byte(native.ID)), "credential-free-journal")

	// Reformat only the proposal. Its newly qualified snapshot still cannot
	// replace the previously committed exact approval.
	alternate := append([]string{}, flags...)
	for i, flag := range alternate {
		if path, found := strings.CutPrefix(flag, "-"+mongoInsightAliasProposalFlag+"="); found {
			original, err := os.ReadFile(path)
			must(err == nil, "prior-proposal-file")
			path, _ = insightProvisionFixtureFile(t, append([]byte(" "), original...))
			alternate[i] = "-" + mongoInsightAliasProposalFlag + "=" + path
		}
	}
	_, newQualification, err := f.decision(t, migrationMongoHandoffVerify, mongoMigrationInvalidFixtureSecret, f.intent,
		append(append([]string{}, alternate...), "-"+mongoInsightReconcileFlag, "-"+mongoInsightReconcileProofFlag)...)
	must(err == nil && !bytes.Equal(newQualification, qualified), "distinct-exact-proposal-qualification")
	different := approved
	must(json.Unmarshal(newQualification, &different.Qualification) == nil, "distinct-qualification-decode")
	different.QualificationSHA256 = insightAliasFileSHA(newQualification)
	reject(f, migrationMongoApproveInsightAliases, files(alternate, different), "different or invalid Insight alias approval")

	leases := f.admin.Collection("execution_engine_instances")
	lease := bson.M{"_id": "fixture-live-approval-worker", "role": "worker", "lease_until": time.Now().Add(time.Minute)}
	_, err = leases.InsertOne(t.Context(), lease)
	must(err == nil, "approval-live-lease-fixture")
	reject(f, migrationMongoVerifyInsightAliasApproval, request, "no live API or Worker")
	_, err = leases.DeleteOne(t.Context(), bson.M{"_id": lease["_id"]})
	must(err == nil, "approval-live-lease-fixture-cleanup")
	_, err = fences.InsertOne(t.Context(), reverseFence)
	must(err == nil, "reverse-fence-after-approval")
	reject(f, migrationMongoVerifyInsightAliasApproval, request, "closed by its reverse source fence")
	_, err = fences.DeleteOne(t.Context(), reverseFence)
	must(err == nil, "reverse-fence-approval-replay-cleanup")
	afterRecord, err := f.journal.FindOne(t.Context(), bson.M{"_id": approvalID}).Raw()
	must(err == nil && bytes.Equal(afterRecord, record), "exact-journal-row-remained-unchanged")
	afterNative, err := executions.FindOne(t.Context(), bson.M{"_id": nativeID}).Raw()
	must(err == nil && bytes.Equal(afterNative, beforeNative), "exact-native-execution-remained-unchanged")
}

func insightAliasApprovalFixtureOutcome(raw []byte, err error) string {
	if err == nil && len(raw) != 0 {
		return "receipt"
	}
	if err == nil {
		return "output"
	}
	for _, item := range []struct{ message, outcome string }{
		{"unexpected proof rows", "frozen_stage"},
		{"proof row count", "frozen_stage"},
		{"invalid Insight alias approval metadata", "approval_metadata"},
		{"approval differs from its handoff or frozen stage", "approval_scope"},
		{"different or invalid Insight alias approval", "approval_scope"},
		{"independently approved qualification", "qualification"},
		{"terminal decision lock", "source_lock"},
		{"global read lock", "source_lock"},
		{"super_read_only", "source_fence"},
		{"no live API or Worker", "candidate_fence"},
		{"reverse source fence", "candidate_fence"},
		{"reverse target binding", "candidate_fence"},
		{"candidate lease state", "candidate_fence"},
		{"dedicated operation login", "candidate_account"},
		{"outside its dedicated scope", "candidate_account"},
		{"exact journal insert privilege", "candidate_account"},
		{"candidate write failed", "journal_write"},
		{"database connection or request failed", "database_request"},
		{"context deadline exceeded", "timeout"},
		{"signal: killed", "timeout"},
		{"printed a", "output"},
		{"stdout must contain", "output"},
	} {
		if strings.Contains(err.Error(), item.message) {
			return item.outcome
		}
	}
	return mysqlMongoInsightSharedFixtureOutcome(err)
}
