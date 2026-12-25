// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

type replaySnapshotFixture struct {
	*repo.RunsRepo
	unavailableID string
}

func (r *replaySnapshotFixture) ReadRunSnapshot(id string) (domain.Run, error) {
	if id == r.unavailableID {
		return domain.Run{}, errors.New("snapshot storage unavailable")
	}
	return r.RunsRepo.ReadRunSnapshot(id)
}

func TestEvolutionReplayPlanAndMonitorUseSelectedStorage(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	exerciseEvolutionReplayPlanAndMonitor(t, selected)
}

func exerciseEvolutionReplayPlanAndMonitor(t *testing.T, selected *repo.Store) {
	// Keep the individual assertion locations in hosted failure receipts.
	env := newEvoTestEnv(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID, proposalID = "evo-p", "evp-selected-lifecycle"
	project, _ := env.store.Project(projectID)
	must(selected.PutProject(project))
	executor, executorFound := env.store.Executor("mock")
	sandbox, sandboxFound := env.store.Sandbox(env.wf.SandboxProfileID)
	if !executorFound || !sandboxFound {
		t.Fatal("missing built-in replay executor or sandbox")
	}
	sandbox.ID = "selected-replay-native"
	wf := env.wf
	wf.SandboxProfileID = sandbox.ID
	must(selected.PutExecutor(executor))
	must(selected.PutSandbox(sandbox))
	must(selected.PutAgent(env.agent))
	must(selected.PutWorkflow(wf))
	worker := engine.NewWithExecutionRuntime(env.store, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		engine.ExecutionConfiguration{Projects: selected.ProjectsRepo},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo, Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		must(worker.Drain(ctx))
	})
	reads := &replaySnapshotFixture{RunsRepo: selected.RunsRepo}
	d := &deps{repo: env.store, engine: worker}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: reads, Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	asset, ok := h.loadAsset(domain.EvoAssetAgent, env.agent.ID)
	if !ok {
		t.Fatal("missing proposal asset")
	}
	const sourceID, regressionID = "selected-replay-source", "selected-regression-sample"
	source := env.seedRun(t, sourceID, "succeeded", "succeeded", "")
	source.Status, source.Input = "failed", "selected failing input"
	source.Nodes["code"].Status = "failed"
	must(selected.PutRun(source))
	regression := source
	regression.ID, regression.Status = regressionID, "succeeded"
	regression.Nodes = map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}}
	must(selected.PutRun(regression))
	foreign := source
	foreign.ID, foreign.ExecutionContext.ProjectID = "selected-foreign-run", "foreign-project"
	must(selected.PutRun(foreign))

	now := time.Now().UTC()
	p := domain.EvoProposal{ID: proposalID, ProjectID: projectID, AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID,
		Status: domain.EvoProposalValidating, ExpectedReplays: 1, CreatedAt: now, UpdatedAt: now}
	must(env.store.PutEvoProposal(p))
	finding := domain.EvoFinding{SampleRunIDs: []string{sourceID, foreign.ID}}
	reads.unavailableID = sourceID
	if plans, err := h.planReplays(p, finding, asset); !errors.Is(err, errEvolutionRunStorageUnavailable) || len(plans) != 0 {
		t.Fatalf("plan during selected snapshot outage: plans=%+v err=%v", plans, err)
	}
	reads.unavailableID = ""
	plans, err := h.planReplays(p, finding, asset)
	must(err)
	if len(plans) != 2 || plans[0].Run.ID != sourceID || plans[0].Run.Input != source.Input ||
		plans[0].Group != domain.EvoGroupDiagnosis || plans[1].Run.ID != regressionID || plans[1].Group != domain.EvoGroupRegression {
		t.Fatalf("selected replay plans = %+v", plans)
	}
	h.startReplay(p, plans[0], asset, domain.EvoAssetOverride{}, env.user)
	replays := env.store.EvoReplays(proposalID)
	if len(replays) != 1 {
		t.Fatal("evolution_selected_replay_failure=replay_count")
	}
	if replays[0].RunID == "" {
		t.Fatalf("evolution_selected_replay_failure=%s", selectedReplayFailureClass(replays[0].Error, "launch_refused"))
	}
	runID := replays[0].RunID
	deadline := time.Now().Add(8 * time.Second)
	var result domain.Run
	for time.Now().Before(deadline) {
		var err error
		result, err = selected.ReadRunSnapshot(runID)
		must(err)
		if domain.TerminalRunStatus(result.Status) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !domain.TerminalRunStatus(result.Status) {
		t.Fatal("evolution_selected_replay_failure=worker_deadline")
	}
	if result.Status != "succeeded" {
		const workerFailed = "worker_failed"
		failure := workerFailed
		if node := result.Nodes["code"]; node != nil {
			failure = selectedReplayFailureClass(node.Error, workerFailed)
		}
		for _, event := range result.Events {
			if failure != workerFailed {
				break
			}
			failure = selectedReplayFailureClass(event.Message, workerFailed)
		}
		t.Fatalf("evolution_selected_replay_failure=%s", failure)
	}
	if result.ExecutionContext.EvolutionReplayID != replays[0].ID {
		t.Fatal("evolution_selected_replay_failure=runtime_binding")
	}
	if result.WorkflowSnapshot.SandboxProfileID != sandbox.ID {
		t.Fatal("evolution_selected_replay_failure=sandbox_binding")
	}
	foreign.ID = runID
	must(env.store.PutRun(foreign))
	for _, id := range []string{runID, sourceID} {
		reads.unavailableID = id
		pending := h.sweepProposal(p, time.Now().UTC())
		stillPending := env.store.EvoReplays(proposalID)
		if pending.Status != domain.EvoProposalValidating || len(stillPending) != 1 ||
			stillPending[0].Outcome != "" || !stillPending[0].FinishedAt.IsZero() {
			t.Fatalf("snapshot outage settled proposal: status=%s replays=%+v", pending.Status, stillPending)
		}
	}
	reads.unavailableID = ""
	settled := h.sweepProposal(p, time.Now().UTC())
	if settled.Status != domain.EvoProposalPending || len(settled.Replays) != 1 ||
		settled.Replays[0].RunID != runID || settled.Replays[0].Outcome != domain.EvoOutcomeFixed ||
		settled.Replays[0].SourceScore != 0 || settled.Replays[0].Score != 2 {
		t.Fatalf("proposal settlement = %+v", settled)
	}
}

func selectedReplayFailureClass(message, fallback string) string {
	switch {
	case strings.Contains(message, "bwrap sandbox unavailable"), strings.Contains(message, "seatbelt sandbox unavailable"),
		strings.Contains(message, "当前项目和执行机器没有可用的 LOOP 沙箱"):
		return "sandbox_unavailable"
	case strings.Contains(message, "No permissions to create a new namespace"),
		strings.Contains(message, "Creating new namespace failed: Operation not permitted"):
		return "sandbox_namespace_denied"
	default:
		return fallback
	}
}

func TestEvolutionWaitingReplayKeepsItsGateDuringSourceStorageFailure(t *testing.T) {
	env := newEvoTestEnv(t)
	const projectID, proposalID = "evo-p", "evp-waiting-on-source"
	const sourceID, replayRunID = "gate-source", "gate-replay-run"
	env.seedRun(t, sourceID, "succeeded", "succeeded", "")
	env.seedValidatingProposal(t, proposalID)
	env.seedReplay(t, proposalID, sourceID, domain.Run{
		ID: replayRunID, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "waiting",
		Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "waiting_approval"}},
	})
	replay := env.store.EvoReplays(proposalID)[0]
	now := time.Now().UTC()
	replay.WaitingSince = now.Add(-2 * evoDefaultWaitGrace)
	if err := env.store.PutEvoReplay(replay); err != nil {
		t.Fatal(err)
	}
	reads := &replaySnapshotFixture{RunsRepo: env.store.RunsRepo, unavailableID: sourceID}
	ExecutionHTTPStorage{Runs: reads, Projects: env.store.ProjectsRepo}.configure(env.h.deps)
	proposal := env.h.sweepProposal(domain.EvoProposal{ID: proposalID, ProjectID: projectID}, now)
	stored, exists := env.store.RunState(replayRunID)
	if proposal.Status != domain.EvoProposalValidating || len(proposal.Replays) != 1 ||
		proposal.Replays[0].Outcome != "" || !proposal.Replays[0].WaitingSince.Equal(replay.WaitingSince) ||
		!exists || stored.Status != "waiting" || stored.CancelRequested {
		t.Fatalf("source outage changed the active gate: proposal=%+v run=%+v", proposal, stored)
	}
}
