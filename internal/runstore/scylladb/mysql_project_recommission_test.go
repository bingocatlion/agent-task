// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
)

func TestMySQLScyllaWorkerRecommissionRejectsUnsafeInputsBeforeRestore(t *testing.T) {
	candidate := MySQLScyllaCandidate{Administrator: ConnectionConfig{Username: "admin"}, Stager: "stager", Reader: "reader"}
	handoff := MySQLScyllaHandoffIntent{RuntimeRole: "former_worker"}
	restore := MySQLScyllaProjectRestoreIntent{Restorer: "restorer"}
	restore.Return.ScyllaAuditor = "auditor"
	reject := func(format int, role, digest string) {
		t.Helper()
		restore.Return.Stage.Source.Format = format
		plan, err := PlanMySQLScyllaWorkerRecommission(context.Background(), candidate, "", nil, nil, handoff, restore, role, digest)
		if err == nil || !strings.Contains(err.Error(), "Worker recommission") || plan != (MySQLScyllaWorkerRecommissionPlan{}) {
			t.Fatalf("format %d role %q digest %q reached restore verification or returned a plan: %v", format, role, digest, err)
		}
	}
	valid := strings.Repeat("a", 64)
	for _, format := range []int{0, 1, 2, 4} {
		reject(format, "worker_next", valid)
	}
	for _, role := range []string{"admin", "stager", "reader", "former_worker", "auditor", "restorer",
		"", "Worker", " worker", "worker\n", "worker-2", "1worker", strings.Repeat("w", 64)} {
		reject(3, role, valid)
	}
	for _, digest := range []string{"", valid[:63], strings.ToUpper(valid), valid + "\n", strings.Repeat("g", 64)} {
		reject(3, "worker_next", digest)
	}
}

func TestMySQLScyllaWorkerRecommissionBindsCanonicalVerifiedRestore(t *testing.T) {
	handoff := MySQLScyllaHandoffIntent{RuntimeRole: "former_worker", VerifiedStageSHA256: strings.Repeat("a", 64)}
	receipt := MySQLScyllaProjectRestoreReceipt{
		Kind: "scylladb-mysql-post-write-project-restored", Version: 1,
		RestoredAt: time.UnixMilli(1700000000000).UTC(), RestoreReleaseSHA256: strings.Repeat("b", 64),
		Restorer: "restorer", RestoredName: "Project <A>",
	}
	receipt.RestoreJournalID[0] = 1
	receipt.Binding.Source.Format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	receipt.Binding.VerifiedStageSHA256 = strings.Repeat("c", 64)
	receipt.Binding.VerifiedReconciliationSHA256 = strings.Repeat("d", 64)
	body, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(append(body, '\n')))
	plan, err := bindMySQLScyllaWorkerRecommission(handoff, receipt, "worker_next", digest)
	if err != nil || plan.Kind != "scylladb-mysql-worker-recommission-plan" || plan.Version != 1 ||
		plan.RestoreCatalogVersion != 27 || plan.Restore != receipt || plan.VerifiedRestoreSHA256 != digest ||
		plan.ForwardVerifiedStageSHA256 != handoff.VerifiedStageSHA256 || plan.RetiredWorkerRole != handoff.RuntimeRole ||
		plan.NextWorkerRole != "worker_next" || plan.RuntimeWriterAuthorized {
		t.Fatalf("unexpected read-only plan: %+v, %v", plan, err)
	}
	if replay, err := bindMySQLScyllaWorkerRecommission(handoff, receipt, "worker_next", digest); err != nil || replay != plan {
		t.Fatalf("replayed plan differs: %v", err)
	}
	reject := func(changed MySQLScyllaProjectRestoreReceipt, expected string) {
		t.Helper()
		if result, err := bindMySQLScyllaWorkerRecommission(handoff, changed, "worker_next", expected); err == nil ||
			result != (MySQLScyllaWorkerRecommissionPlan{}) {
			t.Fatal("accepted a different restore report")
		}
	}
	reject(receipt, fmt.Sprintf("%x", sha256.Sum256(body)))
	changed := receipt
	changed.RestoreJournalID[0]++
	reject(changed, digest)
	changed = receipt
	changed.Binding.VerifiedReconciliationSHA256 = strings.Repeat("e", 64)
	reject(changed, digest)
}
