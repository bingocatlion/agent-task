// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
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

func TestEvolutionRefinementPreservesOriginalSampleSet(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(domain.Run) domain.Run
		readFail bool
	}{
		{name: "missing from selected store"},
		{name: "moved to another project", change: func(run domain.Run) domain.Run {
			run.ExecutionContext.ProjectID = "other-project"
			return run
		}},
		{name: "now a replay", change: func(run domain.Run) domain.Run {
			run.ExecutionContext.Purpose = domain.RunPurposeEvolutionReplay
			return run
		}},
		{name: "no longer settled", change: func(run domain.Run) domain.Run {
			run.Status = "running"
			return run
		}},
		{name: "workflow no longer replayable", change: func(run domain.Run) domain.Run {
			run.WorkflowID = "retired-workflow"
			return run
		}},
		{name: "selected snapshot unavailable", readFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newEvoTestEnv(t)
			selected := cvAStore(t)
			const projectID, proposalID = "evo-p", "refine-full-original-set"
			const visibleID, hiddenID = "refine-original-diagnosis", "refine-original-holdout"
			project, _ := env.store.Project(projectID)
			project.OwnerID = env.user.ID
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(env.store.PutProject(project))
			must(selected.PutProject(project))
			must(selected.PutWorkflow(env.wf))
			visible := env.seedRun(t, visibleID, "succeeded", "succeeded", "")
			hidden := env.seedRun(t, hiddenID, "succeeded", "succeeded", "")
			must(selected.PutRun(visible))
			if tc.change != nil {
				must(selected.PutRun(tc.change(hidden)))
			} else if tc.readFail {
				must(selected.PutRun(hidden))
			}
			reads := &replaySnapshotFixture{RunsRepo: selected.RunsRepo}
			if tc.readFail {
				reads.unavailableID = hidden.ID
			}
			ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: reads, Workflows: selected.CatalogRepo}.configure(env.h.deps)
			finding := domain.EvoFinding{ID: "refine-finding", ProjectID: projectID, AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, Status: domain.EvoFindingOpen}
			must(env.store.PutEvoFinding(finding))
			p := domain.EvoProposal{ID: proposalID, ProjectID: projectID, FindingID: finding.ID, WorkflowID: env.wf.ID,
				AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, BaseContent: env.agent.Prompt, BaseHash: domain.ContentHash(env.agent.Prompt),
				CandidateContent: env.agent.Prompt + "\n上一轮候选。", CreatedBy: env.user.ID, Status: domain.EvoProposalDrafting,
				RefineRound: 1, ExpectedReplays: 2}
			must(env.store.PutEvoProposal(p))
			must(env.store.PutEvoReplay(domain.EvoReplay{ID: "refine-ledger-diagnosis", ProposalID: p.ID, ProjectID: p.ProjectID,
				Group: domain.EvoGroupDiagnosis, SourceRunID: visible.ID, Status: "succeeded", Outcome: domain.EvoOutcomeFixed}))
			must(env.store.PutEvoReplay(domain.EvoReplay{ID: "refine-ledger-holdout", ProposalID: p.ID, ProjectID: p.ProjectID,
				Group: domain.EvoGroupHoldout, SourceRunID: hidden.ID, Status: "failed", Outcome: domain.EvoOutcomeRegressed}))
			durable, ok := env.store.EvoProposal(p.ID)
			if !ok || len(durable.Replays) != 2 {
				t.Fatal("incomplete fixture replay ledger")
			}
			if actor, ok := env.h.resolveProposalActor(t.Context(), durable, evoAutoAllowSharedKey()); !ok || actor.ID != env.user.ID {
				t.Fatal("fixture could not authorize the original refinement actor")
			}
			calls := 0
			setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, _ domain.User) (string, error) {
				calls++
				return "", errors.New("the original replay cohort was weakened")
			})
			t.Cleanup(func() { setEvoImproveForTest(nil) })
			env.h.refineProposalJob(durable, durable.Replays)
			current, ok := env.store.EvoProposal(p.ID)
			if calls != 0 || !ok || current.Status != domain.EvoProposalFailed || current.ExpectedReplays != 2 ||
				current.CandidateContent != p.CandidateContent || len(current.Replays) != 2 || current.Replays[1].ID != "refine-ledger-holdout" {
				t.Fatalf("refinement used or replaced an incomplete sample set: calls=%d state=%+v", calls, current)
			}
			want := "反思修正缺少可用的原始回放样本"
			if tc.name == "workflow no longer replayable" {
				want = "反思修正原样本不可回放"
			} else if tc.readFail {
				want = errEvolutionRunStorageUnavailable.Error()
			}
			if !strings.Contains(current.Error, want) {
				t.Fatalf("unexpected reason for stopping refinement: %s", current.Error)
			}
		})
	}
}

func TestEvolutionRefinementKeepsQueuedAuthority(t *testing.T) {
	for _, name := range []string{"newer draft before admission", "asset shared before admission", "asset shared during model call"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
			t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
			env := newEvoTestEnv(t)
			selected := cvAStore(t)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			const projectID = "evo-p"
			project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
			must(env.store.PutProject(project))
			must(selected.PutProject(project))
			must(selected.PutWorkflow(env.wf))
			ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(env.h.deps)

			diagnosis := env.seedRun(t, "refinement-authority-original", "failed", "failed", "missing a test")
			holdout := env.seedRun(t, "refinement-authority-holdout", "succeeded", "succeeded", "")
			must(selected.PutRun(diagnosis))
			must(selected.PutRun(holdout))
			finding := domain.EvoFinding{
				ID: "refinement-authority-finding", ProjectID: projectID, AssetKind: domain.EvoAssetAgent,
				AssetID: env.agent.ID, Status: domain.EvoFindingOpen, SampleRunIDs: []string{diagnosis.ID},
			}
			must(env.store.PutEvoFinding(finding))
			p := domain.EvoProposal{
				ID: "refinement-authority-proposal", ProjectID: projectID, FindingID: finding.ID, WorkflowID: env.wf.ID,
				AssetKind: finding.AssetKind, AssetID: finding.AssetID, CreatedBy: env.user.ID, Status: domain.EvoProposalDrafting,
				BaseContent: env.agent.Prompt, BaseHash: domain.ContentHash(env.agent.Prompt),
				CandidateContent: env.agent.Prompt + "\n旧候选。", RefineRound: 1, ExpectedReplays: 2,
			}
			must(env.store.PutEvoProposal(p))
			must(env.store.PutEvoReplay(domain.EvoReplay{ID: "authority-diagnosis", ProposalID: p.ID, ProjectID: projectID,
				SourceRunID: diagnosis.ID, Group: domain.EvoGroupDiagnosis, Status: "failed", Outcome: domain.EvoOutcomeRegressed}))
			must(env.store.PutEvoReplay(domain.EvoReplay{ID: "authority-holdout", ProposalID: p.ID, ProjectID: projectID,
				SourceRunID: holdout.ID, Group: domain.EvoGroupHoldout, Status: "succeeded", Outcome: domain.EvoOutcomeFixed}))
			queued, found := env.store.EvoProposal(p.ID)
			if !found || len(queued.Replays) != 2 {
				t.Fatal("refinement fixture is missing the original replay ledger")
			}

			const currentTitle = "Newer drafting revision"
			switch name {
			case "newer draft before admission":
				current := queued
				current.Title = currentTitle
				must(env.store.PutEvoProposal(current))
			case "asset shared before admission":
				must(env.store.ShareAgent(env.agent.ID))
			}
			calls := 0
			setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, _ domain.User) (string, error) {
				calls++
				if name == "asset shared during model call" {
					must(env.store.ShareAgent(env.agent.ID))
				}
				return `{"title":"Cover the missing test","rationale":"Replay the original failure","content":"原始正文：请完成开发任务并自测。提交前必须运行单元测试。"}`, nil
			})
			t.Cleanup(func() { setEvoImproveForTest(nil) })

			env.h.refineProposalJob(queued, queued.Replays)
			current, found := env.store.EvoProposal(p.ID)
			if !found {
				t.Fatal("refinement proposal is missing")
			}
			if name == "newer draft before admission" {
				if calls != 0 || current.Status != domain.EvoProposalDrafting || current.Title != currentTitle || current.Revision != queued.Revision+1 {
					t.Fatalf("stale queue started or changed a newer draft: calls=%d status=%s title=%q revision=%d", calls, current.Status, current.Title, current.Revision)
				}
			} else {
				wantCalls, wantReason := 0, "共享或平台资产仅供诊断"
				if name == "asset shared during model call" {
					wantCalls, wantReason = 1, "反思修正期间资产被修改过"
				}
				if calls != wantCalls || current.Status != domain.EvoProposalFailed || !strings.Contains(current.Error, wantReason) {
					t.Fatalf("shared asset was used by refinement: calls=%d status=%s reason=%q", calls, current.Status, current.Error)
				}
				asset, found := env.store.Agent(env.agent.ID)
				if !found || !asset.Shared || asset.Prompt != env.agent.Prompt {
					t.Fatal("fixture did not change sharing while preserving the original content")
				}
			}
			if current.ExpectedReplays != 2 || current.CandidateContent != queued.CandidateContent || len(current.Replays) != 2 ||
				current.Replays[0].ID != queued.Replays[0].ID || current.Replays[1].ID != queued.Replays[1].ID {
				t.Fatalf("refinement replaced the original replay ledger: status=%s expected=%d replays=%+v", current.Status, current.ExpectedReplays, current.Replays)
			}
		})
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

func TestEvolutionProposalWaitsForDurableReplaySettlement(t *testing.T) {
	env := newEvoTestEnv(t)
	selected := cvAStore(t)
	const projectID, proposalID = "evo-p", "evo-durable-settlement"
	const sourceID, runID = "evo-durable-source", "evo-durable-run"
	project, _ := env.store.Project(projectID)
	if err := selected.PutProject(project); err != nil {
		t.Fatal(err)
	}
	source := env.seedRun(t, sourceID, "failed", "failed", "")
	if err := selected.PutRun(source); err != nil {
		t.Fatal(err)
	}
	env.seedValidatingProposal(t, proposalID)
	env.seedReplay(t, proposalID, sourceID, domain.Run{
		ID: runID, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "succeeded",
	})
	run, _ := env.store.Run(runID)
	if err := selected.PutRun(run); err != nil {
		t.Fatal(err)
	}
	replay := env.store.EvoReplays(proposalID)[0]
	replay.SourceStatus, replay.SourceScore = source.Status, 0
	if err := env.store.PutEvoReplay(replay); err != nil {
		t.Fatal(err)
	}
	ExecutionHTTPStorage{Runs: selected.RunsRepo}.configure(env.h.deps)
	proposal, _ := env.store.EvoProposal(proposalID)
	if err := env.store.DB.Exec(`CREATE TRIGGER fail_replay_settlement BEFORE UPDATE ON evo_replays
		BEGIN SELECT RAISE(ABORT, 'test replay settlement failure'); END`).Error; err != nil {
		t.Fatal(err)
	}
	pending := env.h.sweepProposal(proposal, time.Now().UTC())
	durable, _ := env.store.EvoProposal(proposalID)
	if pending.Status != domain.EvoProposalValidating || durable.Status != domain.EvoProposalValidating ||
		durable.Summary.Finished != 0 || len(durable.Replays) != 1 || durable.Replays[0].Outcome != "" {
		t.Fatalf("proposal completed without a durable replay: %+v", durable)
	}
	if err := env.store.DB.Exec("DROP TRIGGER fail_replay_settlement").Error; err != nil {
		t.Fatal(err)
	}
	settled := env.h.sweepProposal(durable, time.Now().UTC())
	if settled.Status != domain.EvoProposalPending || settled.Summary.Finished != 1 ||
		len(settled.Replays) != 1 || settled.Replays[0].RunID != runID || settled.Replays[0].Outcome != domain.EvoOutcomeFixed {
		t.Fatalf("replay was not reconciled after writes recovered: %+v", settled)
	}
}

func TestEvolutionProposalKeepsUnreadableReplayLedgerPending(t *testing.T) {
	env := newEvoTestEnv(t)
	const proposalID, sourceID, runID = "evo-unreadable-ledger", "evo-ledger-source", "evo-ledger-replay"
	env.seedRun(t, sourceID, "succeeded", "succeeded", "")
	env.seedValidatingProposal(t, proposalID)
	env.seedReplay(t, proposalID, sourceID, domain.Run{ID: runID, WorkflowID: env.wf.ID, Status: "succeeded"})
	replay := env.store.EvoReplays(proposalID)[0]
	proposal, _ := env.store.EvoProposal(proposalID)
	if err := env.store.DB.Exec("UPDATE evo_replays SET payload = ? WHERE id = ?", `{"id":"different","proposalId":"evo-unreadable-ledger"}`, replay.ID).Error; err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Add(3 * time.Hour)
	if result := env.h.sweepProposal(proposal, now); result.Status != domain.EvoProposalValidating || result.Summary.Finished != 0 {
		t.Fatalf("unreadable ledger changed the proposal: %+v", result)
	}
	path := "/api/evolution/proposals/" + proposalID + "/replays/" + replay.ID + "/compare"
	requestJSONAuthed[map[string]any](t, env.router, env.user, http.MethodGet, path, nil, http.StatusServiceUnavailable)
	if err := env.store.PutEvoReplay(replay); err != nil {
		t.Fatal(err)
	}
	if result := env.h.sweepProposal(proposal, now); result.Status != domain.EvoProposalPending || result.Summary.Finished != 1 {
		t.Fatalf("proposal did not resume after replay records were restored: %+v", result)
	}
}

func TestEvolutionReplaySettlementUsesSelectedRunLineage(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(source, replay *domain.Run)
		want string
	}{
		{"deleted replay", func(_, replay *domain.Run) { replay.ID = "" }, "回放运行已被删除"},
		{"replay moved to another project", func(_, replay *domain.Run) { replay.ExecutionContext.ProjectID = "another-project" }, "回放运行不属于提案项目"},
		{"different replay receipt", func(_, replay *domain.Run) { replay.ExecutionContext.EvolutionReplayID = "different-replay" }, "运行与当前回放记录不匹配"},
		{"cancelled replay", func(_, replay *domain.Run) { replay.Status = "cancelled" }, "回放运行被取消"},
		{"source moved to another project", func(source, _ *domain.Run) { source.ExecutionContext.ProjectID = "another-project" }, "原运行与提案项目或回放样本不匹配"},
		{"source is itself a replay", func(source, _ *domain.Run) { source.ExecutionContext.Purpose = domain.RunPurposeEvolutionReplay }, "原运行与提案项目或回放样本不匹配"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newEvoTestEnv(t)
			selected := cvAStore(t)
			const projectID, proposalID = "evo-p", "evo-selected-replay-lineage"
			const sourceID, runID = "selected-lineage-source", "selected-lineage-run"
			project, _ := env.store.Project(projectID)
			if err := selected.PutProject(project); err != nil {
				t.Fatal(err)
			}
			source := env.seedRun(t, sourceID, "succeeded", "succeeded", "")
			env.seedValidatingProposal(t, proposalID)
			env.seedReplay(t, proposalID, sourceID, domain.Run{
				ID: runID, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "succeeded",
			})
			run, _ := env.store.Run(runID)
			tc.edit(&source, &run)
			if err := selected.PutRun(source); err != nil {
				t.Fatal(err)
			}
			if run.ID != "" {
				if err := selected.PutRun(run); err != nil {
					t.Fatal(err)
				}
			}
			ExecutionHTTPStorage{Runs: selected.RunsRepo}.configure(env.h.deps)
			proposal, _ := env.store.EvoProposal(proposalID)
			env.h.sweepProposal(proposal, time.Now().UTC())
			stored, _ := env.store.EvoProposal(proposalID)
			if stored.Status != domain.EvoProposalFailed || len(stored.Replays) != 1 ||
				stored.Replays[0].Outcome != domain.EvoOutcomeBlocked || stored.Replays[0].Error != tc.want ||
				stored.Replays[0].RunID != runID || stored.Replays[0].SourceRunID != sourceID {
				t.Fatalf("proposal used an unverified replay: %+v", stored)
			}
			control, ok := env.store.Run(runID)
			if !ok || control.Status != "succeeded" {
				t.Fatalf("settlement touched the control run: %+v", control)
			}
		})
	}
}
