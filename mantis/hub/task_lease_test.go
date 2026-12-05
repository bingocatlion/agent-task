package hub_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

// TestNextTask_FiltersAllLabelsBeforePriority exercises the actual MCP schema
// and ensures a high-priority or human-only item cannot bypass the filter.
func TestNextTask_FiltersAllLabelsBeforePriority(t *testing.T) {
	f := newDispatchFixture(t)
	var batch createdBatch
	f.request(t, http.MethodPost, "/tasks/create-batch", dispatchOwner, map[string]any{
		"project": "demo", "request_id": "label-batch",
		"tasks": []map[string]any{
			{"ref": "ui", "title": "Wrong label", "labels": []string{"ui"}, "priority": 90},
			{"ref": "only-one", "title": "Missing a label", "labels": []string{"backend"}, "priority": 80},
			{"ref": "human", "title": "Human queue", "labels": []string{"backend", "urgent"}, "priority": 70, "human_only": true},
			{"ref": "right", "title": "Eligible", "labels": []string{"backend", "urgent"}, "priority": 60},
			{"ref": "tail", "title": "Later eligible", "labels": []string{"backend", "urgent"}, "priority": 50},
		},
	}, http.StatusOK, &batch)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	selected := exercise[*hub.Claim](t, worker, "next_task", map[string]any{"project": "demo", "labels": []string{"urgent", "backend"}})
	if selected == nil {
		t.Fatal("no eligible matching task returned")
	}
	if selected.ID != batch.Tasks[3].Task.ID || selected.Attempt != 1 || selected.LeaseGeneration != 1 {
		t.Fatalf("wrong candidate or initial lease generation: id=%s attempt=%d generation=%d", selected.ID, selected.Attempt, selected.LeaseGeneration)
	}
	_, err := call[*hub.Claim](t.Context(), worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: batch.Tasks[2].Task.ID})
	if code := hub.PublicFault(err).Code; code != "NOT_CLAIMABLE" {
		t.Fatalf("human-only manual claim returned %s", code)
	}
}

// TestTaskLease_ProgressRenewsAndRejectsExpiredHolder proves explicit and
// implicit lease renewal use the same clock and credentials.
func TestTaskLease_ProgressRenewsAndRejectsExpiredHolder(t *testing.T) {
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	claim := exercise[*hub.Claim](t, worker, "next_task", hub.ClaimInput{Project: "demo"})
	if claim == nil || claim.LeaseUntil == nil {
		t.Fatal("no running fixture task")
	}
	args := map[string]any{
		"project": "demo", "task_id": claim.ID, "claim_token": claim.Token, "lease_generation": 1,
		"progress": "Initial proof", "model": "test-model",
	}
	now := time.UnixMilli(f.now.Add(time.Minute.Milliseconds())).UTC()
	beat := exercise[hub.TaskDetail](t, worker, "heartbeat", args)
	if beat.LeaseUntil == nil || !beat.LeaseUntil.Equal(now.Add(hub.DefaultLease)) || len(beat.Notes) != 1 || beat.Notes[0].Body != "Initial proof" {
		t.Fatalf("heartbeat did not commit lease and progress together: expiry=%v notes=%d", beat.LeaseUntil, len(beat.Notes))
	}
	f.now.Add(time.Minute.Milliseconds())
	args["progress"] = "Throttled progress"
	beat = exercise[hub.TaskDetail](t, worker, "heartbeat", args)
	if len(beat.Notes) != 1 {
		t.Fatal("progress heartbeat was not throttled")
	}

	delete(args, "progress")
	delete(args, "model")
	args["kind"] = "progress"
	args["body"] = "Handoff evidence"
	now = time.UnixMilli(f.now.Add((26 * time.Minute).Milliseconds())).UTC()
	updated := exercise[hub.TaskDetail](t, worker, "add_note", args)
	if updated.LeaseUntil == nil || !updated.LeaseUntil.Equal(now.Add(hub.DefaultLease)) ||
		len(updated.Notes) != 2 || updated.Notes[1].Body != "Handoff evidence" {
		t.Fatal("progress note did not commit its implicit renewal")
	}
	args["lease_generation"] = 7
	_, err := call[hub.TaskDetail](t.Context(), worker, "add_note", args)
	if code := hub.PublicFault(err).Code; code != "LEASE_LOST" {
		t.Fatalf("incorrect lease generation returned %s", code)
	}
	args["lease_generation"] = 1
	f.now.Add(hub.DefaultLease.Milliseconds())
	_, err = call[hub.TaskDetail](t.Context(), worker, "add_note", args)
	if code := hub.PublicFault(err).Code; code != "LEASE_LOST" {
		t.Fatalf("expired holder returned %s", code)
	}
	reclaim := exercise[*hub.Claim](t, worker, "next_task", hub.ClaimInput{Project: "demo"})
	if reclaim == nil || reclaim.Attempt != 2 || reclaim.Token == claim.Token {
		t.Fatal("expired task was not reclaimed as a distinct lease")
	}
	_, err = call[hub.TaskDetail](t.Context(), worker, "add_note", args)
	if code := hub.PublicFault(err).Code; code != "LEASE_LOST" {
		t.Fatalf("superseded lease returned %s", code)
	}
}

// TestTaskResume_RotatesOnlyItsLeaseGeneration verifies restart recovery,
// one-time exchange, replay and an old process's write fence.
func TestTaskResume_RotatesOnlyItsLeaseGeneration(t *testing.T) {
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	original := exercise[*hub.Claim](t, worker, "next_task", hub.ClaimInput{Project: "demo"})
	if original == nil {
		t.Fatal("no original claim")
	}
	exercise[hub.TaskDetail](t, worker, "save_snapshot", hub.SnapshotInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: original.ID, ClaimToken: original.Token, LeaseGeneration: original.LeaseGeneration},
		Snapshot:   hub.Snapshot{NextStep: "Continue application review", Branch: "work-in-progress"},
	})
	f.request(t, http.MethodPost, "/rules", dispatchOwner, hub.RuleInput{Slug: "team", Body: "Review the task context."}, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/rules/bind", dispatchOwner, hub.RuleBinding{Project: "demo", Slug: "team"}, http.StatusOK, nil)
	var who struct {
		ID           string `json:"agent_id"`
		ActiveClaims []struct {
			TaskID     string `json:"task_id"`
			Generation int64  `json:"lease_generation"`
		} `json:"active_claims"`
		RuleVersions []hub.RuleVersionReference `json:"rule_versions"`
	}
	f.request(t, http.MethodGet, "/whoami", f.token, nil, http.StatusOK, &who)
	if who.ID != original.ClaimedBy || len(who.ActiveClaims) != 1 || who.ActiveClaims[0].TaskID != original.ID ||
		who.ActiveClaims[0].Generation != original.LeaseGeneration ||
		len(who.RuleVersions) != 1 || who.RuleVersions[0].Slug != "team" || who.RuleVersions[0].Version != 1 {
		t.Fatal("identity did not show the Agent's current lease")
	}
	var wire map[string]any
	f.request(t, http.MethodGet, "/whoami", f.token, nil, http.StatusOK, &wire)
	public, err := json.Marshal(wire)
	requireNoError(t, err)
	if bytes.Contains(public, []byte(original.Token)) || bytes.Contains(public, []byte("claim_token")) {
		t.Fatal("identity included a lease credential")
	}
	prepare := map[string]any{"project": "demo", "task_id": original.ID, "lease_generation": original.LeaseGeneration,
		"request_id": "prepare-worker-recovery"}
	ticket := exercise[hub.ResumeCredential](t, worker, "prepare_resume", prepare)
	var retried hub.ResumeCredential
	f.request(t, http.MethodPost, "/tasks/resume/prepare", f.token, prepare, http.StatusOK, &retried)
	if retried.RecoveryToken != ticket.RecoveryToken || !retried.ExpiresAt.Equal(ticket.ExpiresAt) {
		t.Fatal("REST retry did not recover the MCP ticket and expiry")
	}
	if ticket.RecoveryToken == "" {
		t.Fatal("missing recovery credential")
	}
	in := map[string]any{"project": "demo", "task_id": original.ID, "recovery_token": ticket.RecoveryToken}
	var other hub.IssuedAgent
	f.request(t, http.MethodPost, "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Another Agent", Scope: "write"}, http.StatusOK, &other)
	f.request(t, http.MethodPost, "/tasks/resume/prepare", other.Token, prepare, http.StatusConflict, nil)
	f.request(t, http.MethodPost, "/tasks/resume", other.Token, in, http.StatusConflict, nil)
	worker = connect(t, server.URL, f.token)
	resumed := exercise[*hub.Claim](t, worker, "resume_task", in)
	if resumed.ID != original.ID || resumed.Attempt != original.Attempt ||
		resumed.LeaseGeneration != original.LeaseGeneration+1 || resumed.Token == original.Token {
		t.Fatal("resume failed to rotate only the lease generation")
	}
	if resumed.Snapshot == nil || resumed.Snapshot.Branch != "work-in-progress" ||
		resumed.WorkspaceRevisionStatus != "needs_confirmation" {
		t.Fatal("resume did not retain Git context and mark it for confirmation")
	}
	retry := exercise[*hub.Claim](t, worker, "resume_task", in)
	if retry.Token != resumed.Token || retry.LeaseGeneration != resumed.LeaseGeneration {
		t.Fatal("same recovery exchange changed its committed lease")
	}
	_, err = call[hub.TaskDetail](t.Context(), worker, "heartbeat", hub.LeaseInput{
		Project: "demo", TaskID: original.ID, ClaimToken: original.Token, LeaseGeneration: original.LeaseGeneration,
	})
	if code := hub.PublicFault(err).Code; code != "LEASE_LOST" {
		t.Fatalf("obsolete process heartbeat returned %s", code)
	}
	h := exercise[hub.TaskDetail](t, worker, "heartbeat", hub.LeaseInput{
		Project: "demo", TaskID: resumed.ID, ClaimToken: resumed.Token, LeaseGeneration: resumed.LeaseGeneration,
	})
	if h.LeaseUntil == nil || h.LeaseGeneration != resumed.LeaseGeneration {
		t.Fatal("resumed process could not renew its lease")
	}
	f.now.Add((2 * time.Minute).Milliseconds())
	_, err = call[*hub.Claim](t.Context(), worker, "resume_task", in)
	if code := hub.PublicFault(err).Code; code != "LEASE_LOST" {
		t.Fatalf("expired recovery credential returned %s", code)
	}
}

// TestTaskRelease_FencesOwnerAndCannotReplayAgainstSuccessor proves an
// authorized release and replay remain scoped to the inspected lease.
func TestTaskRelease_FencesOwnerAndCannotReplayAgainstSuccessor(t *testing.T) {
	f := newDispatchFixture(t)
	var claim hub.Claim
	f.request(t, http.MethodPost, "/tasks/next", f.token, hub.ClaimInput{Project: "demo"}, http.StatusOK, &claim)
	args := map[string]any{
		"project": "demo", "task_id": claim.ID, "lease_generation": claim.LeaseGeneration,
		"expected_version": claim.Version - 1, "request_id": "release-once", "reason": "Switch machine",
	}
	var refused hub.Fault
	f.request(t, http.MethodPost, "/tasks/release", dispatchOwner, args, http.StatusConflict, &refused)
	if refused.Code != "VERSION_CONFLICT" {
		t.Fatalf("stale operator version returned %s", refused.Code)
	}
	args["expected_version"] = claim.Version
	var released hub.TaskDetail
	f.request(t, http.MethodPost, "/tasks/release", dispatchOwner, args, http.StatusOK, &released)
	if released.Status != "todo" || released.ClaimedBy != "" || len(released.Notes) != 1 {
		t.Fatal("operator release did not atomically restore the queue and record the reason")
	}

	var next hub.Claim
	f.request(t, http.MethodPost, "/tasks/next", f.token, hub.ClaimInput{Project: "demo"}, http.StatusOK, &next)
	if next.Attempt != claim.Attempt+1 || next.LeaseGeneration != claim.LeaseGeneration+1 {
		t.Fatal("successor did not acquire a new lease")
	}
	f.request(t, http.MethodPost, "/tasks/release", dispatchOwner, args, http.StatusOK, &released)
	f.request(t, http.MethodPost, "/tasks/heartbeat", f.token, hub.LeaseInput{
		Project: "demo", TaskID: next.ID, ClaimToken: next.Token, LeaseGeneration: next.LeaseGeneration,
	}, http.StatusOK, nil)

	args["request_id"] = "worker-release"
	args["expected_version"] = next.Version
	args["lease_generation"] = next.LeaseGeneration
	args["claim_token"] = next.Token
	f.request(t, http.MethodPost, "/tasks/release", f.token, args, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/tasks/heartbeat", f.token, hub.LeaseInput{
		Project: "demo", TaskID: next.ID, ClaimToken: next.Token, LeaseGeneration: next.LeaseGeneration,
	}, http.StatusConflict, nil)
}

// TestTaskResume_KeepsAcknowledgedRunnerAttempt checks that a resumed Agent
// cannot prematurely hand off or release a task whose external run is active.
func TestTaskResume_KeepsAcknowledgedRunnerAttempt(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	reservation := dispatchRequest("keep-run")
	var d hub.Dispatch
	f.request(t, http.MethodPost, "/dispatches/reserve", f.token, reservation, http.StatusOK, &d)
	platform := hub.DispatchUpdate{Project: "demo", RequestID: "keep-run", RunID: "run-original", Status: "running"}
	f.request(t, http.MethodPost, "/dispatches/update", f.token, platform, http.StatusOK, nil)
	var original hub.TaskDetail
	f.request(t, http.MethodGet, "/projects/demo/tasks/"+d.TaskID, f.token, nil, http.StatusOK, &original)
	var ticket hub.ResumeCredential
	f.request(t, http.MethodPost, "/tasks/resume/prepare", f.token, hub.PrepareResumeInput{
		Project: "demo", TaskID: d.TaskID, LeaseGeneration: original.LeaseGeneration,
	}, http.StatusOK, &ticket)
	var resumed hub.Claim
	f.request(t, http.MethodPost, "/tasks/resume", f.token, hub.ResumeTaskInput{
		Project: "demo", TaskID: d.TaskID, RecoveryToken: ticket.RecoveryToken,
	}, http.StatusOK, &resumed)
	if resumed.Attempt != d.Attempt || resumed.LeaseGeneration != original.LeaseGeneration+1 {
		t.Fatal("Runner attempt changed during recovery")
	}
	f.request(t, http.MethodPost, "/tasks/release", dispatchOwner, hub.ReleaseTaskInput{
		Project: "demo", TaskID: d.TaskID, ExpectedVersion: resumed.Version, LeaseGeneration: resumed.LeaseGeneration,
		RequestID: "force-running", Reason: "Try release during the run",
	}, http.StatusConflict, nil)

	f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: d.TaskID, ClaimToken: resumed.Token, LeaseGeneration: resumed.LeaseGeneration},
		ToStatus:   "review", RequestID: "handoff-running", Note: "Agent cannot close a separate active Runner",
	}, http.StatusConflict, nil)

	var same hub.Dispatch
	f.request(t, http.MethodPost, "/dispatches/reserve", f.token, reservation, http.StatusOK, &same)
	if same.RunID != platform.RunID || same.Attempt != d.Attempt || same.Key != d.Key || same.Start {
		t.Fatal("authorized recovery did not preserve the original dispatch coordinates")
	}
	platform.Status, platform.Result = "succeeded", "Runner completed after resume"
	f.request(t, http.MethodPost, "/dispatches/update", f.token, platform, http.StatusOK, nil)
	var task hub.TaskDetail
	f.request(t, http.MethodGet, "/projects/demo/tasks/"+d.TaskID, f.token, nil, http.StatusOK, &task)
	if task.Status != "review" || task.Attempt != d.Attempt || task.LeaseGeneration != resumed.LeaseGeneration || len(task.Notes) != 1 {
		t.Fatal("Runner did not finish the preserved task and generation")
	}
}
