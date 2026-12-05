// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRunnerOutboxRecoversCommittedClaimAndRelease(t *testing.T) {
	db, writer, project, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, project)
	ref := reserveOutboxWorkFixture(t, writer, project, binding, "outbox-reconcile")

	db.failBeforeCAS = true
	first, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if !errors.Is(err, ErrCommitUnknown) || first.ClaimID != "" {
		t.Fatalf("an unconfirmed claim returned an executable lease: %v", err)
	}
	if due, err := peer.PendingRunnerDispatches(ctx, project.Tenant, binding.BaseURL); err != nil || len(due) != 1 || due[0] != ref {
		t.Fatalf("receipt lookup reserved previously pending work: %+v (%v)", due, err)
	}

	db.loseCASReply = true
	first, err = writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || first.ClaimID == "" || !first.CanAdvance {
		t.Fatalf("original call could not prove the committed outbox claim: %v", err)
	}
	if other, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref); err != nil || other.ClaimID != "" || !other.Dispatch.Reconciling {
		t.Fatalf("a competing worker acquired the same outbox slot: %v", err)
	}
	db.failBeforeCAS = true
	if err := writer.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("release without a commit returned a definitive result: %v", err)
	}
	if start, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, first.ClaimID); err != nil || !start {
		t.Fatalf("unconfirmed release removed the original authority: %t (%v)", start, err)
	}
	db.loseCASReply = true
	if err := writer.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); err != nil {
		t.Fatalf("original call could not prove the committed outbox release: %v", err)
	}
	second, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || second.ClaimID == "" || second.ClaimID == first.ClaimID || second.Dispatch.Key != first.Dispatch.Key {
		t.Fatalf("next worker did not acquire the same dispatch under a new claim: %v", err)
	}
	if err := writer.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); err != nil {
		t.Fatal(err)
	}
	if start, err := peer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, second.ClaimID); err != nil || !start {
		t.Fatalf("late release disturbed the replacement claim: %t (%v)", start, err)
	}
}

// reserveOutboxWorkFixture creates pending dispatch work without an execution platform.
func reserveOutboxWorkFixture(t *testing.T, store *TenantStore, project storage.ProjectKey, binding storage.DispatchBinding, request string) storage.RunnerDispatchRef {
	t.Helper()
	ctx := t.Context()
	rows, err := store.CreateRuntimeTasks(ctx, taskBatch(project, testAgentBearer, request))
	if err != nil || len(rows) != 1 {
		t.Fatalf("could not create the outbox task: %v", err)
	}
	ref := storage.RunnerDispatchRef{ProjectKey: project, RequestID: request}
	reservation := storage.RunnerDispatchReservation{TaskClaimCommand: storage.TaskClaimCommand{ProjectKey: project, TaskID: rows[0].ID,
		Credential: testAgentBearer, RequestID: ref.RequestID}, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject,
		WorkflowID: binding.WorkflowID, BindingID: binding.ID, BindingVersion: binding.Version}
	if dispatch, err := store.ReserveRunnerDispatch(ctx, reservation); err != nil || dispatch == nil || !dispatch.Start {
		t.Fatalf("could not reserve pending Runner work: %v", err)
	}
	return ref
}
