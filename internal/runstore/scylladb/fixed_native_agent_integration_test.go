// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
)

func TestScyllaExecutionNativeAgentAuthorityAndImmutableReceipt(t *testing.T) {
	setRuntime := func(f coordinatorFixture, version, status string) {
		t.Helper()
		now := time.Now().UTC()
		runtimes := []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}, {Provider: "codex", Status: status}}
		if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, f.hash, runtimes, version, true, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	const agentNode, artifact = "review", "review.txt"
	f := testNativeWorkflowFixture(t, "native-agent-authority", nil, "", false, func(f coordinatorFixture, run *domain.Run) {
		run.ExecutionContext.ResponsibleUserID = f.owner
		root := run.WorkflowSnapshot.Nodes[0].ID
		run.WorkflowSnapshot.Nodes = append(run.WorkflowSnapshot.Nodes, domain.WorkflowNode{ID: agentNode, Type: "agent", AgentID: "reviewer",
			ArtifactOutputs: []domain.ArtifactContract{{Path: artifact, Name: "review", Required: true}}})
		run.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{Source: root, Target: agentNode}}
		run.Nodes[agentNode] = &domain.NodeRun{NodeID: agentNode, Status: "pending"}
		if err := FreezeNativeAgentRoles(run, func(id string) (domain.AgentDefinition, bool) {
			return domain.AgentDefinition{ID: id, Version: 1, ProjectID: coordinatorProject, ExecutorID: "codex", Prompt: "Frozen review instructions."}, true
		}); err != nil {
			t.Fatal(err)
		}
		setRuntime(f, domain.RunnerVersionBoundScriptChain, domain.RuntimeStatusOnline)
	})
	runs := f.first.runs
	first, err := runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.PutRunnerTask(first.Task); !errors.Is(err, errNativeTaskNotEligible) {
		t.Fatalf("Runner without Agent capability published the first stage: %v", err)
	}
	setRuntime(f.coordinatorFixture, domain.RunnerVersionBoundAgentContinuation, domain.RuntimeStatusOnline)
	running, _, identity := finishApprovalScript(t, f)
	if running.Status != "running" || running.Nodes[agentNode].Provider != "codex" {
		t.Fatal("Shell receipt did not prepare an Agent continuation")
	}
	foreign := running
	foreign.ExecutionContext.ResponsibleUserID = f.actor
	if err := f.peerTasks.AuthorizeNativeAgentRunner(f.ctx, foreign); !errors.Is(err, errNativeTaskNotEligible) {
		t.Fatalf("project member gained access to the Runner owner's Codex login: %v", err)
	}
	intent, found, err := f.peer.runs.ReadFixedNativeScript(f.ctx, running.ID)
	if err != nil || !found || intent.Task.Provider != "codex" || intent.Task.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("successor did not recover exact task bytes: %v", err)
	}
	changed := intent.Task
	changed.Prompt += " changed"
	if err := f.peerTasks.PutRunnerTask(changed); !errors.Is(err, errNativeTaskNotEligible) {
		t.Fatalf("changed Agent prompt was accepted for publication: %v", err)
	}
	if err := f.peerTasks.PutRunnerTask(intent.Task); err != nil {
		t.Fatal(err)
	}
	if available, err := f.firstTasks.RunnerTaskAvailable(coordinatorRunner, []string{"terminal"}, true); err != nil || available {
		t.Fatalf("terminal poll could see an Agent task: %t %v", available, err)
	}
	claimed, found, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, []string{"codex"}, time.Now(), time.Minute, true)
	if err != nil || !found || claimed.ID != intent.Task.ID || claimed.Invocation.Agent.Prompt != "Frozen review instructions." ||
		claimed.Invocation.CredentialSource != domain.RuntimeAuthLocal || len(claimed.Invocation.Repositories) != 0 {
		t.Fatalf("Agent task lost frozen role or credential scope: %v", err)
	}
	if err := f.peerTasks.AuthorizeNativeAgentOutput(f.ctx, claimed.ID, claimed.RunnerID, claimed.Attempt); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("lease without Start authorized an upload: %v", err)
	}
	setRuntime(f.coordinatorFixture, domain.RunnerVersionBoundAgentContinuation, domain.RuntimeStatusOffline)
	if err := f.peerTasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("Runner provider downgrade authorized Start: %v", err)
	}
	setRuntime(f.coordinatorFixture, domain.RunnerVersionBoundAgentContinuation, domain.RuntimeStatusOnline)
	if err := f.peerTasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.AuthorizeNativeAgentOutput(f.ctx, claimed.ID, claimed.RunnerID, claimed.Attempt); err != nil {
		t.Fatal(err)
	}
	command, found, err := f.peer.runs.readFixedRunCommand(f.ctx, running.ID)
	if err != nil || !found {
		t.Fatalf("could not load the native expiry authority: %v", err)
	}
	row, err := f.peerTasks.readTask(f.ctx, claimed.ID, true)
	if err != nil || !boundedNativeTaskMatches(command, row) {
		t.Fatalf("bounded recovery did not recognize the native Agent lease: %v", err)
	}
	row.provider = "terminal"
	if boundedNativeTaskMatches(command, row) {
		t.Fatal("bounded recovery accepted conflicting provider metadata")
	}
	blob, err := f.peerBlobs.SaveArtifactBlob(f.ctx, claimed.RunID, domain.RunnerOutputBlobID(claimed.ID, artifact, claimed.Attempt), strings.NewReader("review result"))
	if err != nil {
		t.Fatal(err)
	}
	outputs := &domain.RunnerTaskOutputs{WorkspaceIdentity: strings.Repeat("a", 64), FileBlobs: map[string]domain.ArtifactBlob{artifact: blob}}
	exit := 0
	complete := func(result string) error {
		return f.peerTasks.CompleteRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, domain.RunnerTaskSuccess,
			&exit, result, "", nil, outputs, time.Now())
	}
	if err := complete("review completed"); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("substituted workspace identity completed the task: %v", err)
	}
	outputs.WorkspaceIdentity = identity
	if err := complete("review completed"); err != nil {
		t.Fatal(err)
	}
	if err := complete("review completed"); err != nil {
		t.Fatalf("exact receipt replay failed: %v", err)
	}
	if err := complete("altered receipt"); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("altered receipt replay was accepted: %v", err)
	}
	completed, err := f.peer.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.peerTasks, f.peerBlobs)
	if err != nil || completed.Status != "succeeded" || len(completed.Artifacts) != 2 || completed.Artifacts[1].SHA256 != blob.SHA256 {
		t.Fatalf("Agent receipt did not settle with original artifact: %v", err)
	}
	cleanup, err := f.first.PrepareNativeWorkspaceCleanup(f.ctx, completed.ID, f.firstTasks)
	if err != nil || cleanup.ExpectedWorkspaceIdentity != identity {
		t.Fatalf("cleanup was not authorized for the original workspace: %v", err)
	}
}
