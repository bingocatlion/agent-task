// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestScyllaExecutionPackedFixedAdmissionCatalogRF3(t *testing.T) {
	_, session, keyspace := testScyllaCatalogWithReplication(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()

	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	if report, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace); err == nil || !strings.Contains(err.Error(), "handoff catalog predecessor") || !reflect.DeepEqual(report, base) {
		t.Fatalf("packed catalog accepted a different lineage: audit=%+v, err=%v", report, err)
	}
	installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	before, err := ApplyRunFamilyExecutionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, before, before.TargetVersion, err)
	if !isRunFamilyHandoffRelease(before.History[len(before.History)-1]) {
		t.Fatal("expected the sealed family handoff catalog before the queue upgrade")
	}

	const runner = "packed-catalog-existing-runner"
	id := fixedAdmissionTestRun(t, "packed-catalog-existing-ticket")
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := queue.Enqueue(ctx, runner, id, fixedAdmissionTestOperation(t))
	if err != nil {
		t.Fatal(err)
	}
	held, err := queue.Reserve(ctx, queued, 1, fixedAdmissionTestOperation(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.AckPending(ctx, held); err != nil {
		t.Fatal(err)
	}
	originalHead, err := queue.readHead(ctx, runner)
	if err != nil || originalHead.occupied != 1 || originalHead.sequence != held.Sequence {
		t.Fatalf("legacy fixture lacks a persisted held ticket: head=%+v, err=%v", originalHead, err)
	}

	instances, err := OpenEngineInstancesRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const instanceID = "packed-catalog-live-worker"
	if err := instances.HeartbeatInstance(ctx, runstore.Instance{InstanceID: instanceID, Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace); err == nil || !strings.Contains(err.Error(), "registered worker is still active") {
		t.Fatalf("catalog upgrade ran with a registered Worker: %v", err)
	}
	unchanged, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !reflect.DeepEqual(unchanged, before) {
		t.Fatalf("refused upgrade changed the catalog ledger: audit=%+v err=%v", unchanged, err)
	}
	if err := instances.DeleteEngineInstance(instanceID); err != nil {
		t.Fatal(err)
	}

	installed, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, before.Version+1, err)
	last := installed.History[before.Version]
	if !slices.Equal(installed.History[:before.Version], before.History) || !isPackedFixedAdmissionCatalogRelease(last) || last.BatchID == "" {
		t.Fatalf("packed catalog changed predecessor history or lacked its own audit: release=%+v", last)
	}
	observed, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !reflect.DeepEqual(observed, installed) {
		t.Fatalf("packed catalog was not recognized on startup: audit=%+v err=%v", observed, err)
	}
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || !runs.familyHandoff || !runs.nativeMRTracker || runs.workflowReferences == nil {
		t.Fatalf("packed schema discarded existing run family or workflow capabilities: %v", err)
	}
	current, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if head, err := current.readHead(ctx, runner); err != nil || head != originalHead {
		t.Fatalf("schema upgrade rewrote the Runner head: head=%+v err=%v", head, err)
	}
	if ticket, found, err := current.ReadTicket(ctx, runner, id); err != nil || !found || ticket != held {
		t.Fatalf("schema upgrade altered the legacy held ticket: found=%t err=%v", found, err)
	}
	if ticket, found, err := current.ReadOperation(ctx, runner, queued.OperationID); err != nil || !found || ticket != queued {
		t.Fatalf("schema upgrade altered the original enqueue receipt: found=%t err=%v", found, err)
	}
	if replay, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace); err != nil || !reflect.DeepEqual(replay, installed) {
		t.Fatalf("packed upgrade did not replay the exact release ledger: audit=%+v err=%v", replay, err)
	}
	if replay, err := ApplyRunFamilyExecutionCatalog(ctx, session, keyspace); err != nil || !reflect.DeepEqual(replay, installed) {
		t.Fatalf("family upgrade did not recognize the packed successor: audit=%+v err=%v", replay, err)
	}
	t.Log("scylla-packed-catalog predecessor_audit=true live_worker_refused=true original_head_and_ticket_preserved=true family_capability_preserved=true upgrade_replayed=true")
}
