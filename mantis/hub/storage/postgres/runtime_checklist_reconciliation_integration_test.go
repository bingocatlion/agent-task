//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func verifyPostgresChecklistImportReconciliation(t *testing.T, writer, peer *Schema, key storage.ProjectKey, owner string) {
	// given
	t.Helper()
	ctx := t.Context()
	const change = "fragmented-checklist"
	input := storage.RuntimePlanImport{ProjectKey: key, Change: change, Credential: owner, RequestID: "original-checklist"}
	for i := 1; i <= 48; i++ {
		title := fmt.Sprintf("Task %02d %s", i, strings.Repeat("detail ", 430))
		input.Entries = append(input.Entries, codec.Entry{Key: fmt.Sprintf("1.%d", i), Title: title, Fingerprint: credentialDigest(title)})
	}
	before := postgresPlanControlEventCount(t, peer, key, "plan_imported")
	result, err := writer.importRuntimePlanOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, input)
	assertPlanControlClaimFault(t, err, "COMMIT_UNKNOWN")
	if result != nil {
		t.Fatalf("a failed commit returned %d unconfirmed tasks", len(result))
	}
	assertPostgresPlanControlRows(t, peer, key, `SELECT count(*) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`, change, 0)
	var original, later []storage.RuntimeTask
	lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		var err error
		original, err = peer.ImportRuntimePlan(ctx, input)
		if err != nil || len(original) != len(input.Entries) {
			t.Fatalf("peer could not recover the first checklist: %d tasks (%v)", len(original), err)
		}
		next := input
		next.RequestID = "second-checklist"
		next.Entries = append(append([]codec.Entry(nil), input.Entries...), codec.Entry{Key: "1.49", Title: "New task", Fingerprint: credentialDigest("New task")})
		later, err = peer.ImportRuntimePlan(ctx, next)
		if err != nil || len(later) != len(original)+1 || later[0].ID != original[0].ID {
			t.Fatalf("later import changed the original task identities: %d tasks (%v)", len(later), err)
		}
	}}

	// when
	recovered, err := writer.importRuntimePlanOn(ctx, lost, input)

	// then
	if err != nil || !reflect.DeepEqual(recovered, original) {
		t.Fatalf("lost checklist reply did not restore the original response: %d tasks (%v)", len(recovered), err)
	}
	release := holdProjectDuringLeaseReadback(t, peer, key)
	defer release()
	replayCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replayed, err := writer.ImportRuntimePlan(replayCtx, input)
	if err != nil || !reflect.DeepEqual(replayed, original) {
		t.Fatalf("checklist receipt was blocked by the project writer: %d tasks (%v)", len(replayed), err)
	}
	changed := input
	changed.Goal = "Changed goal"
	_, err = writer.ImportRuntimePlan(replayCtx, changed)
	assertPlanControlClaimFault(t, err, "CONFLICT")
	release()
	var version, count, parts int
	err = peer.pool.QueryRow(ctx, `SELECT import_version,
		(SELECT count(*) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3),
		(SELECT count(*) FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2 AND request_id=$4
			AND kind LIKE 'checklist-import-part:%')
		FROM mantis.plans WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`, key.Tenant, key.Project, change, input.RequestID).
		Scan(&version, &count, &parts)
	if err != nil || version != 2 || count != len(later) || parts < 2 {
		t.Fatalf("unexpected current plan or receipt: version=%d tasks=%d parts=%d (%v)", version, count, parts, err)
	}
	if after := postgresPlanControlEventCount(t, peer, key, "plan_imported"); after != before+2 {
		t.Fatalf("expected two import events, got %d", after-before)
	}
	t.Log("PostgreSQL recovered every original checklist fragment after a peer appended another task")
}
