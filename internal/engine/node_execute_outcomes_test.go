// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestLoopGateExhaustionPreservesEvidenceForApproval(t *testing.T) {
	t.Parallel()
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)

	const (
		reviewID    = "review"
		deliverID   = "deliver"
		evidence    = "review-evidence"
		feedback    = "Use the last gate failure to correct the review."
		omittedHead = "discarded-gate-head"
		retainedEnd = "retained-gate-tail"
	)
	agent := domain.AgentDefinition{
		ID: "bounded-loop-reviewer", Name: "Reviewer", ExecutorID: "mock",
		Loop: domain.AgentLoopPolicy{
			Enabled: true, MaxIterations: 2, ExitCondition: "all_gates_pass", OnExhausted: "human",
			FeedbackPrompt: feedback + "\n{{feedback}}",
		},
		// The gate builds a report while probing, then supplies a long
		// diagnostic whose last line is the part the reviewer needs.
		Verification: []domain.VerificationGate{{
			ID: "probe", Name: "Release probe", Mode: "command", Required: true, OnFailure: "loop",
			ExecutionScope: domain.ExecutionScopeRun,
			Commands: []string{
				`printf 'probe failed\n' >> review-evidence.txt
printf 'discarded%s\n%02100d\nretained%s\n' '-gate-head' 0 '-gate-tail'
exit 1`,
			},
		}},
		ArtifactOutputs: []domain.ArtifactContract{{Name: evidence, Path: "review-evidence.txt", MediaType: "text/plain"}},
	}
	if err := store.PutAgent(agent); err != nil {
		t.Fatal(err)
	}
	wf := domain.WorkflowDefinition{
		ID: "bounded-loop-review", Name: "Bounded loop review", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: reviewID, Name: "Review", Type: "agent", AgentID: agent.ID, ExecutorID: "mock", MaxAttempts: 1},
			{ID: deliverID, Name: "Deliver", Type: "script", ScriptLanguage: "shell", Script: "printf delivered", MaxAttempts: 1},
		},
		Edges: []domain.WorkflowEdge{{ID: "deliver-after-review", Source: reviewID, Target: deliverID, When: "success"}},
	}
	if err := store.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	e := New(store, runtime.NewManager(t.TempDir()))
	run, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, store, run.ID, "waiting")
	waitRun(t, store, run.ID, 30*time.Second, func(r domain.Run) bool {
		return r.OwnerInstanceID == "" && !e.isRunSchedulerActive(r.ID)
	})
	parked, ok := store.Run(run.ID)
	if !ok {
		t.Fatal("waiting run could not be read")
	}
	review, delivery := parked.Nodes[reviewID], parked.Nodes[deliverID]
	if review == nil || review.Status != "waiting_approval" || review.Attempt != 1 || review.FinishedAt.IsZero() {
		t.Fatalf("review after self-correction = %+v", review)
	}
	if delivery == nil || delivery.Status != "pending" || delivery.Attempt != 0 {
		t.Fatalf("delivery before approval = %+v", delivery)
	}
	if !strings.Contains(review.Error, "Release probe") || !strings.Contains(review.Error, retainedEnd) || strings.Contains(review.Error, omittedHead) {
		t.Fatalf("review error should contain the gate name and bounded output tail: %q", review.Error)
	}
	if !strings.Contains(review.Output, feedback) || !strings.Contains(review.Output, retainedEnd) || strings.Contains(review.Output, omittedHead) {
		t.Fatalf("self-correction prompt should carry the bounded failure detail: %q", review.Output)
	}
	exhausted := 0
	for _, event := range parked.Events {
		if event.NodeID == reviewID && event.Type == "agent.loop.exhausted" {
			exhausted++
			if !strings.Contains(event.Message, retainedEnd) {
				t.Fatalf("operator event lost the gate diagnostic: %q", event.Message)
			}
		}
	}
	if exhausted != 1 {
		t.Fatalf("self-correction exhaustion events = %d, want 1", exhausted)
	}
	artifacts := map[string]domain.Artifact{}
	for _, artifact := range parked.Artifacts {
		if artifact.NodeID == reviewID {
			artifacts[artifact.Name] = artifact
		}
	}
	report := artifacts[evidence]
	if report.Attempt != 1 || report.Content != strings.Repeat("probe failed\n", 2) {
		t.Fatalf("archived gate report = %+v, want evidence from two probes in attempt 1", report)
	}
	retro := artifacts["loop-retro"]
	if retro.Attempt != 1 || !strings.Contains(retro.Content, "自修正轮次：2") || !strings.Contains(retro.Content, retainedEnd) || strings.Contains(retro.Content, omittedHead) {
		t.Fatalf("archived loop retrospective = %+v", retro)
	}

	if err := e.ApproveAs(run.ID, reviewID, "Accepted the probe evidence", 42, "release-reviewer",
		NodeExpectation{NodeID: reviewID, Status: "waiting_approval", Attempt: 1}); err != nil {
		t.Fatal(err)
	}
	completed := waitForWorkspaceCleanup(t, store, run.ID)
	if completed.Status != "succeeded" {
		t.Fatalf("approved run status = %s, want succeeded", completed.Status)
	}
	review, delivery = completed.Nodes[reviewID], completed.Nodes[deliverID]
	if review == nil || review.Status != "succeeded" || review.Attempt != 1 || review.Approval == nil || review.Approval.UserID != 42 || review.Approval.Attempt != 1 {
		t.Fatalf("approved review = %+v", review)
	}
	if delivery == nil || delivery.Status != "succeeded" || delivery.Attempt != 1 || strings.TrimSpace(delivery.Output) != "delivered" {
		t.Fatalf("delivery after approval = %+v", delivery)
	}
}

func TestNonFrontendRunSkipsPreviewAndKeepsDelivery(t *testing.T) {
	t.Parallel()
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	wf := domain.WorkflowDefinition{
		ID: "backend-with-preview", Name: "Backend with preview", SandboxProfileID: repo.TestNativeSandboxID,
		Preview: &domain.PreviewContract{Enabled: true, Kind: domain.PreviewKindStatic, ExecutorID: "mock", SourcePath: "dist"},
		Nodes: []domain.WorkflowNode{{
			ID: "deliver", Name: "Deliver report", Type: "script", ScriptLanguage: "shell",
			Script:          "printf 'backend ready\n' > backend-report.txt",
			ArtifactOutputs: []domain.ArtifactContract{{Name: "backend-report", Path: "backend-report.txt", MediaType: "text/plain", Required: true}},
			MaxAttempts:     1,
		}},
	}
	if err := store.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	e := New(store, runtime.NewManager(t.TempDir()))
	enablePreview(t, e, store)
	run, err := e.Start(wf.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	cleaned := waitForWorkspaceCleanup(t, store, run.ID)
	if cleaned.Status != "succeeded" {
		t.Fatalf("business run status = %s, want succeeded", cleaned.Status)
	}
	build := cleaned.Nodes[domain.PreviewBuildNodeID]
	if build == nil || build.Status != "succeeded" || build.GateResult != nil || !strings.Contains(build.Output, "工作区没有可构建的前端工程") {
		t.Fatalf("non-frontend preview build = %+v", build)
	}
	p, ok := store.PreviewByRun(run.ID)
	if !ok || p.Status != domain.PreviewSkipped || p.StorageKey != "" || !strings.Contains(p.ErrorText, "未发现 Vite/webpack/Next") {
		t.Fatalf("non-frontend preview record = %+v, found %v", p, ok)
	}
	for _, artifact := range cleaned.Artifacts {
		if artifact.NodeID == "deliver" && artifact.Name == "backend-report" && artifact.Content == "backend ready\n" {
			return
		}
	}
	t.Fatalf("business report did not survive the skipped preview: %+v", cleaned.Artifacts)
}
