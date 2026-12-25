// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

func verifyScyllaFrozenInsightReplayEvidence(t *testing.T, f mysqlScyllaHandoffFixture,
	coverage scylladb.MySQLScyllaFrozenInsightVerification, approved []byte,
) func(string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "approved-insight-coverage.json")
	if err := os.WriteFile(path, approved, 0o600); err != nil {
		t.Fatal(err)
	}
	hash := func(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
	approvalSHA := hash(approved)
	read := func(digest string, stage scylladb.MySQLScyllaProjectMigration) ([]byte, error) {
		return f.cli.run(t.Context(), migrationScyllaInsightEvidence, stage, f.cli.source,
			"-"+scyllaInsightCoverageFileFlag+"="+path, "-"+scyllaInsightCoverageSHAFlag+"="+digest)
	}
	reject := func(digest string, stage scylladb.MySQLScyllaProjectMigration, want string) {
		t.Helper()
		body, err := read(digest, stage)
		if len(body) != 0 || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("Insight evidence did not reject %q without exporting identities: %v", want, err)
		}
	}
	reject(strings.Repeat("0", 64), f.intent.Stage, "differs from the approved SHA-256")
	wrong := f.intent.Stage
	wrong.BatchID = "wrong-insight-evidence-batch"
	reject(approvalSHA, wrong, "exact archived stage")
	original, err := read(approvalSHA, f.intent.Stage)
	var evidence scylladb.MySQLScyllaFrozenInsightReplayEvidence
	if err != nil || json.Unmarshal(original, &evidence) != nil || evidence.Kind != "mysql-scylladb-frozen-insight-replay-evidence" ||
		evidence.Version != 1 || evidence.MySQLScyllaProjectMigration != f.intent.Stage || evidence.ApprovedCoverageSHA256 != approvalSHA ||
		evidence.Coverage != coverage.Coverage || evidence.TargetWriteAuthorized || len(evidence.Sources) != 2 || len(evidence.Executions) != 1 {
		t.Fatalf("Insight replay evidence differs from the approved coverage: %v", err)
	}
	if err := executionstorage.VerifyMySQLMongoFrozenInsightSourceRoster(f.intent.Stage.ProjectID, f.intent.Stage.SourceSHA256,
		evidence.Coverage, evidence.Sources); err != nil {
		t.Fatal(err)
	}
	if evidence.Sources[0].ID != fixtureOriginalInsightSource || evidence.Sources[1].ID != fixtureUnusedInsightSource {
		t.Fatal("Insight replay evidence omitted a used or unused source")
	}
	item := evidence.Executions[0]
	facts, err := hex.DecodeString(item.ReplayFactsSHA256)
	if err != nil || len(facts) != sha256.Size || item.SourceID != fixtureOriginalInsightSource ||
		item.RecordID != "handoff-record" || item.ExternalExecutionID != "handoff-execution" ||
		item.RecordKey != hash([]byte(item.SourceID+"\x00"+item.RecordID)) ||
		item.ExecutionKey != hash([]byte(item.SourceID+"\x00"+item.ExternalExecutionID)) {
		t.Fatal("Insight replay evidence changed the original source-bound execution keys or omitted the fact digest")
	}
	for _, field := range []string{"tokenHash", "tokenPrefix", "disposable-handoff-fixture", "inputTokens",
		"userMappings", "contentSha256", "workflow", "usage", "url"} {
		if bytes.Contains(original, []byte(field)) {
			t.Fatalf("Insight replay evidence exposed %q", field)
		}
	}
	return func(wantError string) {
		t.Helper()
		if wantError != "" {
			reject(approvalSHA, f.intent.Stage, wantError)
			return
		}
		body, err := read(approvalSHA, f.intent.Stage)
		if err != nil || !bytes.Equal(body, original) {
			t.Fatalf("Insight replay evidence changed after an exact restore: %v", err)
		}
	}
}
