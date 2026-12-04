// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaAutomaticRunnerFencesStalePolicyAndKeepsReconciliation(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	first, second := &TenantStore{db: db}, &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, first)
	binding, input := createScyllaRunnerPolicyFixture(t, first, key)
	if _, err := first.ReadRunnerAutoPolicy(ctx, key, testAgentBearer); err == nil {
		t.Fatal("worker read the Owner's scheduling policy")
	} else {
		assertRuntimeFault(t, err, "FORBIDDEN")
	}
	for _, request := range []string{"first-task", "second-task"} {
		if _, err := first.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, request)); err != nil {
			t.Fatal(err)
		}
	}
	jobs, err := first.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic work: %+v, %v", jobs, err)
	}
	if _, err := first.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	if later, err := second.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, key.Project); err != nil || len(later) != 0 {
		t.Fatalf("project cursor repeated the job: %+v, %v", later, err)
	}
	type reservation struct {
		ref storage.RunnerDispatchRef
		err error
	}
	start := make(chan struct{})
	results := make(chan reservation, 2)
	for _, store := range []*TenantStore{first, second} {
		go func() {
			<-start
			ref, err := store.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
			results <- reservation{ref, err}
		}()
	}
	close(start)
	var ref storage.RunnerDispatchRef
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.ref.RequestID != "" {
			if ref.RequestID != "" {
				t.Fatal("two schedulers reserved work in one project")
			}
			ref = result.ref
		}
	}
	if ref.RequestID == "" {
		t.Fatal("no scheduler reserved the task")
	}
	work, err := first.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	if err != nil || work.ClaimID == "" || !work.Dispatch.Automatic {
		t.Fatalf("claim automatic outbox: %+v, %v", work, err)
	}
	if allowed, err := first.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || !allowed {
		t.Fatalf("active policy denied start: %t, %v", allowed, err)
	}
	if _, err := second.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, storage.AutoDispatchPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := second.PutRunnerAutoPolicy(ctx, key, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	if allowed, err := first.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID); err != nil || allowed {
		t.Fatalf("old policy generation allowed a new start: %t, %v", allowed, err)
	}
	_, err = first.ResumeRunnerDispatch(ctx, ref, testAgentBearer)
	assertRuntimeFault(t, err, "NOT_FOUND")
	// An already-running platform execution can still settle after the policy changes.
	terminal, err := first.ObserveRunnerDispatch(ctx, ref, work.ClaimID, storage.RunnerObservation{
		RunID: "existing-run", Status: "succeeded", Evidence: "verified Runner response",
	})
	if err != nil || terminal.Status != "succeeded" || terminal.ReleasePending {
		t.Fatalf("changed policy blocked reconciliation: %+v, %v", terminal, err)
	}
	if next, err := second.ReserveAutomaticRunnerDispatch(ctx, jobs[0]); err != nil || next.RequestID != "" {
		t.Fatalf("stale discovery reserved another task: %+v, %v", next, err)
	}
	jobs, err = second.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("latest policy cannot discover next task: %+v, %v", jobs, err)
	}
	if next, err := second.ReserveAutomaticRunnerDispatch(ctx, jobs[0]); err != nil || next.RequestID == "" || next == ref {
		t.Fatalf("settled task still holds the project: %+v, %v", next, err)
	}
}

func TestScyllaAutomaticRunnerRecoversReservationAfterStageCleanupConflict(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, writer)
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, key)
	if _, err := writer.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "cleanup-conflict")); err != nil {
		t.Fatal(err)
	}
	jobs, err := writer.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic work: %+v, %v", jobs, err)
	}
	// The head publishes successfully. Competing protection updates exhaust the
	// retry budget for removing its now-published stage.
	db.beforeCAS = func() {
		db.beforeCAS = nil
		db.rejectCAS = runtimeCASAttempts
	}
	ref, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0])
	if err != nil || !validRunnerRef(ref) {
		t.Fatalf("recover the original automatic reservation: %+v, %v", ref, err)
	}
	listed, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL)
	if err != nil || len(listed) != 1 || listed[0] != ref {
		t.Fatalf("peer did not see exactly the recovered outbox entry: %+v, %v", listed, err)
	}
	if duplicate, err := peer.ReserveAutomaticRunnerDispatch(ctx, jobs[0]); err != nil || duplicate.RequestID != "" {
		t.Fatalf("retry reserved an additional Runner dispatch: %+v, %v", duplicate, err)
	}
	stages, err := peer.ListTenantPublicationStages(ctx, key.Tenant)
	if err != nil || len(stages) != 1 || stages[0].Publication == nil {
		t.Fatalf("expected the exact publication witness for recovery: %+v, %v", stages, err)
	}
	recovered, err := peer.RecoverTenantPublication(ctx, stages[0].Pin)
	if err != nil || recovered.Outcome != publicationPublished {
		t.Fatalf("recovery did not retire the published stage: %+v, %v", recovered, err)
	}
}

func TestScyllaAutomaticRunnerKeepsUnknownReservationWithoutReceipt(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer, peer := &TenantStore{db: db}, &TenantStore{db: db}
	key, _ := setupRuntimeFixture(t, writer)
	binding, _ := createScyllaRunnerPolicyFixture(t, writer, key)
	if _, err := writer.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "unpublished")); err != nil {
		t.Fatal(err)
	}
	jobs, err := writer.AutomaticRunnerWork(ctx, key.Tenant, binding.BaseURL, "")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("discover automatic work: %+v, %v", jobs, err)
	}
	db.failBeforeCAS = true
	if ref, err := writer.ReserveAutomaticRunnerDispatch(ctx, jobs[0]); ref.RequestID != "" || !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("returned a reservation without a durable receipt: %+v, %v", ref, err)
	}
	if listed, err := peer.PendingRunnerDispatches(ctx, key.Tenant, binding.BaseURL); err != nil || len(listed) != 0 {
		t.Fatalf("unconfirmed reservation leaked into the outbox: %+v, %v", listed, err)
	}
	if ref, err := peer.ReserveAutomaticRunnerDispatch(ctx, jobs[0]); err != nil || !validRunnerRef(ref) {
		t.Fatalf("peer could not reserve the unclaimed task: %+v, %v", ref, err)
	}
}

func TestScyllaAutomaticRunnerDisablesOnProjectAndAgentRevocation(t *testing.T) {
	ctx := t.Context()
	first := &TenantStore{db: newProtectionTestBackend()}
	primary, secondary := setupRuntimeFixture(t, first)
	binding, _ := createScyllaRunnerPolicyFixture(t, first, primary)
	access := storage.RuntimeCredentialChange{Tenant: secondary.Tenant, Project: secondary.Project, AgentID: "agent",
		OwnerCredential: testOwnerBearer}
	grant, err := first.PutRuntimeProjectGrant(ctx, access, storage.AgentProjectGrant{Scope: "write", Enabled: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	access.Lifetime, access.NewCredential, access.Channel = time.Hour, "runner-secondary-mcp", storage.CredentialChannelMCP
	if _, err := first.IssueRuntimeCredential(ctx, access); err != nil {
		t.Fatal(err)
	}
	target := storage.DispatchBinding{Project: secondary.Project, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject,
		WorkflowID: binding.WorkflowID, RunnerID: binding.RunnerID, Enabled: true}
	target, err = first.PutRunnerBinding(ctx, secondary, testOwnerBearer, target)
	if err != nil {
		t.Fatal(err)
	}
	input := storage.AutoDispatchPolicy{Project: secondary.Project, BindingID: target.ID, AgentID: "agent", Enabled: true}
	_, err = first.PutRunnerAutoPolicy(ctx, secondary, testOwnerBearer, input)
	assertRuntimeFault(t, err, "FORBIDDEN")
	access.NewCredential, access.Channel = "runner-secondary-rest", storage.CredentialChannelREST
	if _, err := first.IssueRuntimeCredential(ctx, access); err != nil {
		t.Fatal(err)
	}
	if _, err := first.PutRunnerAutoPolicy(ctx, secondary, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	revoked, err := first.PutRuntimeProjectGrant(ctx, access, storage.AgentProjectGrant{}, grant.Version)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := first.ReadRunnerAutoPolicy(ctx, secondary, testOwnerBearer); err != nil || got.Enabled {
		t.Fatalf("project grant revocation left the policy enabled: %+v, %v", got, err)
	}
	if _, err := first.PutRuntimeProjectGrant(ctx, access, storage.AgentProjectGrant{Scope: "write", Enabled: true}, revoked.Version); err != nil {
		t.Fatal(err)
	}
	_, err = first.PutRunnerAutoPolicy(ctx, secondary, testOwnerBearer, input)
	assertRuntimeFault(t, err, "FORBIDDEN")
	access.NewCredential = "runner-secondary-rotated"
	if _, err := first.IssueRuntimeCredential(ctx, access); err != nil {
		t.Fatal(err)
	}
	if _, err := first.PutRunnerAutoPolicy(ctx, secondary, testOwnerBearer, input); err != nil {
		t.Fatal(err)
	}
	if err := first.RevokeRuntimeAgent(ctx, primary.Tenant, testOwnerBearer, "agent"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []storage.ProjectKey{primary, secondary} {
		if got, err := first.ReadRunnerAutoPolicy(ctx, key, testOwnerBearer); err != nil || got.Enabled {
			t.Fatalf("identity revocation left %s enabled: %+v, %v", key.Project, got, err)
		}
	}
	if jobs, err := first.AutomaticRunnerWork(ctx, primary.Tenant, binding.BaseURL, ""); err != nil || len(jobs) != 0 {
		t.Fatalf("revoked projects remained in the platform directory: %+v, %v", jobs, err)
	}
}

func createScyllaRunnerPolicyFixture(t *testing.T, store *TenantStore, key storage.ProjectKey) (storage.DispatchBinding, storage.AutoDispatchPolicy) {
	t.Helper()
	target, err := store.PutRunnerBinding(t.Context(), key, testOwnerBearer, storage.DispatchBinding{
		Project: key.Project, BaseURL: "http://127.0.0.1:7412", PlatformProject: "platform", WorkflowID: "workflow", RunnerID: "runner", Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	policy := storage.AutoDispatchPolicy{Project: key.Project, BindingID: target.ID, AgentID: "agent", Enabled: true}
	if _, err := store.PutRunnerAutoPolicy(t.Context(), key, testOwnerBearer, policy); err != nil {
		t.Fatal(err)
	}
	return target, policy
}
