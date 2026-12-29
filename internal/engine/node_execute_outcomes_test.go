// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"os"
	"path/filepath"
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

func TestNativeTurnLimitWaitsForOperatorDecision(t *testing.T) {
	// Run an actual native CLI process with deterministic protocol frames.
	// No paid model, API credentials or network access is needed.
	root := t.TempDir()
	cli := filepath.Join(root, "claude")
	if err := os.WriteFile(cli, []byte(`#!/bin/sh
set -eu
if [ "${1:-}" = --version ]; then
	printf '%s\n' '2.1.0 (Claude Code)'
	exit 0
fi
printf '%s\n' '{"type":"system","subtype":"init","session_id":"turn-limit-fixture"}'
if grep -Fq 'continue after checking evidence' human-context.md 2>/dev/null; then
	printf '%s\n' 'review finished' > report.txt
	AGENTFLOW_GATE_RESULT_PATH=.agentflow/gate-results/review/attempt-2.json \
		.agentflow/config/turn-limit-agent/gate-mcp >/dev/null <<'MANTIS_GATE'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"submit_gate_result","arguments":{"decision":"pass","reason":"review finished"}}}
MANTIS_GATE
	printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"review finished"}'
else
	printf '%s\n' 'partial review' > report.txt
	printf '%s\n' '{"type":"result","subtype":"error_max_turns","is_error":true,"result":"maximum turns exhausted"}'
fi
`), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_MANAGED_CLI_ROOT", root)
	t.Setenv("AGENTFLOW_CLAUDE_BIN", cli)

	for _, action := range []string{"retry", "decline"} {
		t.Run(action, func(t *testing.T) {
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			const agentID = "turn-limit-agent"
			const ownerID = 91
			if err := store.PutUser(domain.User{ID: ownerID, LoginName: "turn-limit-operator", ClaudeCodeAPIKey: "fixture-only"}); err != nil {
				t.Fatal(err)
			}
			if err := store.PutAgent(domain.AgentDefinition{ID: agentID, Name: "Turn limit reviewer", ExecutorID: "claude"}); err != nil {
				t.Fatal(err)
			}
			workflow := domain.WorkflowDefinition{
				ID: "turn-limit-workflow", Name: "Turn limit workflow", SandboxProfileID: repo.TestNativeSandboxID,
				Nodes: []domain.WorkflowNode{
					{ID: "review", Type: "agent", AgentID: agentID, ExecutorID: "claude", MaxAttempts: 3,
						ArtifactOutputs: []domain.ArtifactContract{{Name: "review", Path: "report.txt", MediaType: "text/plain"}}},
					{ID: "deliver", Type: "script", Script: "printf delivered"},
				},
				Edges: []domain.WorkflowEdge{{Source: "review", Target: "deliver", When: "success"}},
			}
			if err := store.PutWorkflow(workflow); err != nil {
				t.Fatal(err)
			}
			e := New(store, runtime.NewManager(t.TempDir()))
			run, err := e.StartWithExecutionContext(workflow.ID, "review", domain.RepositoryContext{},
				domain.TelemetryContext{ResponsibleUserID: ownerID, ExecutionMode: domain.ExecutionModeCloud})
			if err != nil {
				t.Fatal(err)
			}
			parked := waitRun(t, store, run.ID, 15*time.Second, func(r domain.Run) bool {
				return (r.Status == "waiting" || domain.TerminalRunStatus(r.Status)) && r.OwnerInstanceID == "" && !e.isRunSchedulerActive(r.ID)
			})
			if parked.Status != "waiting" || parked.Nodes["review"].Status != "waiting_approval" ||
				parked.Nodes["review"].Attempt != 1 || parked.Nodes["deliver"].Attempt != 0 ||
				parked.OwnerInstanceID != "" {
				t.Fatalf("turn budget should park attempt 1 and preserve downstream work: status=%s review=%+v deliver=%+v",
					parked.Status, parked.Nodes["review"], parked.Nodes["deliver"])
			}
			exhausted, archived := 0, false
			for _, event := range parked.Events {
				if event.NodeID == "review" && event.Type == "agent.turns.exhausted" {
					exhausted++
				}
			}
			for _, artifact := range parked.Artifacts {
				if artifact.NodeID == "review" && artifact.Name == "review" && artifact.Attempt == 1 {
					archived = strings.TrimSpace(artifact.Content) == "partial review"
				}
			}
			if exhausted != 1 || !archived {
				t.Fatalf("turn budget should retain evidence: events=%d partial report=%t", exhausted, archived)
			}
			expected := NodeExpectation{NodeID: "review", Status: "waiting_approval", Attempt: 1}
			if action == "decline" {
				if err := e.DeclineRetry(run.ID, "review", expected); err != nil {
					t.Fatal(err)
				}
				closed, _ := store.RunState(run.ID)
				if closed.Status != "failed" || closed.Nodes["review"].Attempt != 1 ||
					closed.Nodes["deliver"].Status != "pending" || !strings.Contains(closed.Nodes["review"].Error, "max turns") {
					t.Fatalf("declining changed the original outcome or executed downstream: status=%s review=%+v deliver=%+v",
						closed.Status, closed.Nodes["review"], closed.Nodes["deliver"])
				}
				return
			}
			if err := e.Retry(run.ID, "review", "", "continue after checking evidence", expected); err != nil {
				t.Fatal(err)
			}
			finished := waitRun(t, store, run.ID, 15*time.Second, func(r domain.Run) bool {
				return (r.Status == "waiting" || domain.TerminalRunStatus(r.Status)) && r.OwnerInstanceID == "" && !e.isRunSchedulerActive(r.ID)
			})
			if finished.Status != "succeeded" || finished.Nodes["review"].Attempt != 2 ||
				finished.Nodes["review"].GateResult == nil || finished.Nodes["review"].GateResult.Decision != "pass" ||
				finished.Nodes["deliver"].Attempt != 1 || strings.TrimSpace(finished.Nodes["deliver"].Output) != "delivered" {
				t.Fatalf("operator retry did not complete exactly once: status=%s review=%+v deliver=%+v",
					finished.Status, finished.Nodes["review"], finished.Nodes["deliver"])
			}
			if err := e.DeclineRetry(run.ID, "review", expected); err == nil {
				t.Fatal("stale decision for attempt 1 changed the completed run")
			}
		})
	}
}

func TestNativeCLISessionRecoveryUsesProcessOutcome(t *testing.T) {
	const script = `#!/bin/sh
set -eu
if [ "${1:-}" = --version ]; then
	printf '%s\n' '2.1.0 (Claude Code)'
	exit 0
fi
resume=''
while [ "$#" -gt 0 ]; do
	if [ "$1" = --resume ]; then
		resume="$2"
		break
	fi
	shift
done
mode=__MODE__
if [ -n "$resume" ]; then
	test "$resume" = original-session
	printf '%s\n' 'resume:original-session' >> invocations.txt
	printf '%s\n' '{"type":"error","message":"No conversation found with that session ID"}'
	exit 0
fi
if [ "$mode" = recovery ] && [ ! -f invocations.txt ]; then
	printf '%s\n' fresh:original-session >> invocations.txt
	printf '%s\n' '{"type":"system","subtype":"init","session_id":"original-session"}'
	printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"initial review"}'
	exit 0
fi
printf '%s\n' fresh:verified-session >> invocations.txt
if [ "$mode" = missing_gate_without_session ]; then
	printf '%s\n' '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"partial review only"}]}}'
	exit 0
fi
printf '%s\n' '{"type":"system","subtype":"init","session_id":"verified-session"}'
AGENTFLOW_GATE_RESULT_PATH=.agentflow/gate-results/review/attempt-1.json \
	.agentflow/config/session-outcome-agent/gate-mcp >/dev/null <<'MANTIS_GATE'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"submit_gate_result","arguments":{"decision":"pass","reason":"verified review"}}}
MANTIS_GATE
case "$mode" in
	partial_output_crash|partial_output_clean_exit)
		printf '%s\n' '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"partial review only"}]}}'
		if [ "$mode" = partial_output_crash ]; then
			exit 23
		fi
		exit 0
		;;
esac
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"The review explains why no conversation found appears in the logs."}'
`
	for _, tc := range []struct {
		name       string
		trace      string
		drops      int
		wantStatus string
		errorText  string
	}{
		{name: "successful_text", trace: "fresh:verified-session\n", wantStatus: "succeeded"},
		{name: "recovery", trace: "fresh:original-session\nresume:original-session\nfresh:verified-session\n", drops: 1, wantStatus: "succeeded"},
		{name: "partial_output_crash", trace: "fresh:verified-session\n", wantStatus: "failed", errorText: "exit status 23"},
		{name: "partial_output_clean_exit", trace: "fresh:verified-session\n", wantStatus: "succeeded"},
		{name: "missing_gate_without_session", trace: "fresh:verified-session\n", wantStatus: "waiting", errorText: "没有返回可恢复的 CLI session ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			cli := filepath.Join(root, "claude")
			if err := os.WriteFile(cli, []byte(strings.Replace(script, "__MODE__", tc.name, 1)), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("AGENTFLOW_MANAGED_CLI_ROOT", root)
			t.Setenv("AGENTFLOW_CLAUDE_BIN", cli)
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			const ownerID = 91
			const agentID = "session-outcome-agent"
			if err := store.PutUser(domain.User{ID: ownerID, LoginName: "session-reviewer", ClaudeCodeAPIKey: "fixture-only"}); err != nil {
				t.Fatal(err)
			}
			if err := store.PutAgent(domain.AgentDefinition{ID: agentID, Name: "Review", ExecutorID: "claude"}); err != nil {
				t.Fatal(err)
			}
			workflow := domain.WorkflowDefinition{ID: "native-session-outcome", Name: "Session outcome", SandboxProfileID: repo.TestNativeSandboxID,
				Nodes: []domain.WorkflowNode{
					{ID: "review", Type: "agent", AgentID: agentID, ExecutorID: "claude", MaxAttempts: 1,
						ArtifactOutputs: []domain.ArtifactContract{{Name: "invocations", Path: "invocations.txt", MediaType: "text/plain", Required: true}}},
					{ID: "deliver", Type: "script", Script: "printf delivered"},
				}, Edges: []domain.WorkflowEdge{{Source: "review", Target: "deliver", When: "success"}}}
			if err := store.PutWorkflow(workflow); err != nil {
				t.Fatal(err)
			}
			e := New(store, runtime.NewManager(t.TempDir()))
			run, err := e.StartWithExecutionContext(workflow.ID, "review", domain.RepositoryContext{},
				domain.TelemetryContext{ResponsibleUserID: ownerID, ExecutionMode: domain.ExecutionModeCloud})
			if err != nil {
				t.Fatal(err)
			}
			finished := waitRun(t, store, run.ID, 15*time.Second, func(r domain.Run) bool {
				return (r.Status == "waiting" || domain.TerminalRunStatus(r.Status)) && r.OwnerInstanceID == "" && !e.isRunSchedulerActive(r.ID)
			})
			review, deliver := finished.Nodes["review"], finished.Nodes["deliver"]
			if finished.ID != run.ID || finished.Status != tc.wantStatus || review == nil || review.Attempt != 1 || deliver == nil {
				t.Fatalf("run status = %s, want %s; review=%+v deliver=%+v", finished.Status, tc.wantStatus, review, deliver)
			}
			if tc.wantStatus == "succeeded" {
				if review.GateResult == nil || review.GateResult.Decision != "pass" || review.SessionID != "verified-session" ||
					deliver.Attempt != 1 || strings.TrimSpace(deliver.Output) != "delivered" {
					t.Fatalf("completed run lost its gate decision or delivery: review=%+v deliver=%+v", review, deliver)
				}
			} else {
				wantNode := "failed"
				if tc.wantStatus == "waiting" {
					wantNode = "waiting_approval"
				}
				if review.Status != wantNode || review.GateResult != nil || deliver.Attempt != 0 || !strings.Contains(review.Error, tc.errorText) {
					t.Fatalf("unfinished review authorized delivery or lost its diagnostic: review=%+v deliver=%+v", review, deliver)
				}
			}
			drops := 0
			for _, event := range finished.Events {
				if event.NodeID == "review" && event.Type == "agent.session.dropped" {
					drops++
				}
			}
			var trace string
			for _, artifact := range finished.Artifacts {
				if artifact.NodeID == "review" && artifact.Name == "invocations" && artifact.Attempt == 1 {
					trace = artifact.Content
				}
			}
			if drops != tc.drops || trace != tc.trace {
				t.Fatalf("CLI recovery attempts: drops=%d, trace=%q, want %d, %q", drops, trace, tc.drops, tc.trace)
			}
		})
	}
}
