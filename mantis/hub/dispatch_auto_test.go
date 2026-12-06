// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestAutoDispatchPolicy_DisabledByDefault_AndOnlyOwnerCanEnable(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	binding := f.bind(t, "runner-one", true)
	actor, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	const policy = "/projects/demo/dispatch-auto"
	var got struct {
		Project string `json:"project"`
		Enabled bool   `json:"enabled"`
	}
	// when
	f.request(t, "GET", policy, dispatchOwner, nil, http.StatusOK, &got)
	// then
	if got.Project != "demo" || got.Enabled {
		t.Fatalf("a new project should be manual: %+v", got)
	}
	input := map[string]any{"project": "demo", "binding_id": binding.ID, "agent_id": actor.ID, "enabled": true}
	f.request(t, "POST", "/dispatches/auto-policy", f.token, input, http.StatusForbidden, nil)
	f.request(t, "POST", "/dispatches/auto-policy", dispatchOwner, input, http.StatusOK, &got)
	if !got.Enabled {
		t.Fatalf("Owner could not enable the configured project: %+v", got)
	}
}

func TestAutomaticDispatch_OwnerStopRejectsAnAlreadyScannedProject(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	ctx := t.Context()
	binding := f.bind(t, "runner-one", true)
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	agent, err := f.store.Authenticate(ctx, f.token, dispatchOwner)
	requireNoError(t, err)
	policy := hub.AutoDispatchPolicy{Project: "demo", BindingID: binding.ID, AgentID: agent.ID, Enabled: true}
	_, err = f.store.PutAutoDispatchPolicy(ctx, owner, policy)
	requireNoError(t, err)
	jobs, err := f.store.AutomaticDispatchWork(ctx)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("expected one candidate, got %+v (%v)", jobs, err)
	}
	_, err = f.store.PutAutoDispatchPolicy(ctx, owner, hub.AutoDispatchPolicy{Project: "demo"})
	requireNoError(t, err)

	// when
	reserved, err := f.store.ReserveAutomaticDispatch(ctx, jobs[0])
	// then
	if err != nil || reserved != nil {
		t.Fatalf("stale scan after disabling acquired a task: %+v (%v)", reserved, err)
	}
	tasks, err := f.store.ListTasks(ctx, owner, "demo")
	if err != nil || len(tasks) != 1 || tasks[0].Status != "todo" || tasks[0].Attempt != 0 {
		t.Fatalf("disabling altered queued work: %+v (%v)", tasks, err)
	}
}

func TestAutomaticDispatch_OneProjectReservation_WhenTwoScansRace(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	ctx := t.Context()
	binding := f.bind(t, "runner-one", true)
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	agent, err := f.store.Authenticate(ctx, f.token, dispatchOwner)
	requireNoError(t, err)
	_, err = f.store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "extra", Entries: []hub.ImportEntry{
		{Key: "two", Title: "Second project task", Fingerprint: strings.Repeat("b", 64)},
	}})
	requireNoError(t, err)
	_, err = f.store.PutAutoDispatchPolicy(ctx, owner, hub.AutoDispatchPolicy{Project: "demo", BindingID: binding.ID, AgentID: agent.ID, Enabled: true})
	requireNoError(t, err)
	a, err := f.store.AutomaticDispatchWork(ctx)
	requireNoError(t, err)
	b, err := f.store.AutomaticDispatchWork(ctx)
	if err != nil || len(a) != 1 || len(b) != 1 || a[0].Input.RequestID == b[0].Input.RequestID {
		t.Fatalf("independent scans did not see two distinct requests: %+v, %+v (%v)", a, b, err)
	}
	type outcome struct {
		dispatch *hub.Dispatch
		err      error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	// when
	for _, job := range []hub.AutomaticDispatchWork{a[0], b[0]} {
		go func() {
			<-start
			d, err := f.store.ReserveAutomaticDispatch(ctx, job)
			results <- outcome{d, err}
		}()
	}
	close(start)
	// then
	count := 0
	for range 2 {
		result := <-results
		requireNoError(t, result.err)
		if result.dispatch != nil {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected one current automatic dispatch, got %d", count)
	}
	jobs, err := f.store.AutomaticDispatchWork(ctx)
	if err != nil || len(jobs) != 1 || !jobs[0].Recovery {
		t.Fatalf("the next scan did not find the durable request: %+v (%v)", jobs, err)
	}
}

func TestAutomaticDispatch_ReenablingDoesNotReviveOlderJobsOrReservations(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	binding := f.bind(t, "runner-one", true)
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	agent, err := f.store.Authenticate(ctx, f.token, dispatchOwner)
	requireNoError(t, err)
	policy := hub.AutoDispatchPolicy{Project: "demo", BindingID: binding.ID, AgentID: agent.ID, Enabled: true}
	_, err = f.store.PutAutoDispatchPolicy(ctx, owner, policy)
	requireNoError(t, err)
	scan := func() hub.AutomaticDispatchWork {
		t.Helper()
		jobs, err := f.store.AutomaticDispatchWork(ctx)
		requireNoError(t, err)
		if len(jobs) != 1 || jobs[0].Recovery {
			t.Fatalf("expected one pending task from the active policy: %+v", jobs)
		}
		return jobs[0]
	}
	reenable := func() {
		t.Helper()
		_, err := f.store.PutAutoDispatchPolicy(ctx, owner, hub.AutoDispatchPolicy{Project: policy.Project})
		requireNoError(t, err)
		_, err = f.store.PutAutoDispatchPolicy(ctx, owner, policy)
		requireNoError(t, err)
	}
	stale := scan()
	reenable()
	if reserved, err := f.store.ReserveAutomaticDispatch(ctx, stale); err != nil || reserved != nil {
		t.Fatalf("reenabling the same binding revived an older scan: %+v (%v)", reserved, err)
	}
	fresh := scan()
	reserved, err := f.store.ReserveAutomaticDispatch(ctx, fresh)
	requireNoError(t, err)
	if reserved == nil || !reserved.Automatic {
		t.Fatalf("the current policy could not reserve the original task: %+v", reserved)
	}
	ref := hub.RunnerDispatchRef{Project: fresh.Input.Project, RequestID: fresh.Input.RequestID}
	work, err := f.store.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	requireNoError(t, err)
	allowed, err := f.store.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	requireNoError(t, err)
	if work.ClaimID == "" || !allowed {
		t.Fatal("the original worker could not start while its policy was current")
	}
	reenable()
	allowed, err = f.store.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	requireNoError(t, err)
	if allowed {
		t.Fatal("reenabling the same binding revived the older reservation")
	}
	observed, err := f.store.ObserveRunnerDispatch(ctx, ref, work.ClaimID, hub.DispatchUpdate{RunID: "original-run", Status: "running"})
	requireNoError(t, err)
	if observed.RunID != "original-run" || observed.Key != reserved.Key {
		t.Fatalf("the worker could not reconcile a run created before policy replacement: %+v", observed)
	}
}
