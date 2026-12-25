// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

type trialProjectFixture struct {
	*repo.ProjectsRepo
	unavailable bool
}

func TestEvolutionWatchBatchUsesSelectedWorkflowCatalog(t *testing.T) {
	env := newEvoTestEnv(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID = "evo-p"
	project, _ := env.store.Project(projectID)
	must(selected.PutProject(project))
	primaryOnly := env.wf
	primaryOnly.ID = "primary-only-watch-workflow"
	must(env.store.PutWorkflow(primaryOnly))
	wf := env.wf
	wf.ID = "selected-watch-workflow"
	must(selected.PutWorkflow(wf))
	must(env.store.PutEvoSOPPolicy(domain.EvoSOPPolicy{ProjectID: projectID, WorkflowID: primaryOnly.ID, Enabled: true, BatchSize: 6}))
	must(env.store.PutEvoSOPPolicy(domain.EvoSOPPolicy{ProjectID: projectID, WorkflowID: wf.ID, Enabled: true, BatchSize: 11}))
	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	p := env.seedPendingProposal(t, "evp-watch-selected-policy")
	for _, id := range []string{"", wf.ID} {
		p.WorkflowID = id
		if count, err := h.proposalSOPWatchHealthyRuns(p); count != 11 || err != nil {
			t.Fatalf("workflow %q watch threshold = %d, %v", id, count, err)
		}
	}
	wf.ProjectID = "different-project"
	must(selected.PutWorkflow(wf))
	if count, err := h.proposalSOPWatchHealthyRuns(p); count != 0 || err != nil {
		t.Fatalf("moved and unselected workflows set threshold %d, %v", count, err)
	}
	asset, found := h.loadAsset(p.AssetKind, p.AssetID)
	if !found {
		t.Fatal("missing disposable release asset")
	}
	must(selected.DB.Exec("ALTER TABLE workflows RENAME TO temporarily_unavailable_workflows").Error)
	if _, err := h.releaseProposal(p, asset, env.user.ID, "test release", false); !errors.Is(err, errEvolutionWorkflowUnavailable) {
		t.Fatalf("release with unavailable workflow catalog: %v", err)
	}
	if saved, found := env.store.EvoProposal(p.ID); !found || saved.Status != p.Status || saved.Watch != nil {
		t.Fatal("release changed the proposal after a workflow read error")
	}
}

func (s *trialProjectFixture) Project(id string) (domain.Project, bool) {
	if s.unavailable {
		return domain.Project{}, false
	}
	return s.ProjectsRepo.Project(id)
}

func TestEvolutionTrialAndWatchUseSelectedRunEvidence(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_EVOLUTION_AUTO_ENABLED", "true")
	env := newEvoTestEnv(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID = "evo-p"
	must(env.store.PutUser(domain.User{StaffID: 3191, LoginName: "evo-trial-viewer"}))
	viewer, _ := env.store.UserByLoginName("evo-trial-viewer")
	project, _ := env.store.Project(projectID)
	project.OwnerID = env.user.ID
	project.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))
	reads := &replaySnapshotFixture{RunsRepo: selected.RunsRepo}
	projects := &trialProjectFixture{ProjectsRepo: selected.ProjectsRepo}
	d := &deps{repo: env.store, engine: env.engine}
	ExecutionHTTPStorage{Projects: projects, Runs: reads}.configure(d)
	h := newEvolutionHandlers(d)
	router := gin.New()
	registerEvolutionRoutes(router, h)

	p := env.seedPendingProposal(t, "evp-selected-canary-watch")
	p.WorkflowID = env.wf.ID
	must(env.store.PutEvoProposal(p))
	approval := "/api/evolution/proposals/" + p.ID + "/approve"
	detail := "/api/evolution/sops/" + env.wf.ID + "?projectId=" + projectID + "&days=1"
	requestJSONAuthed[map[string]any](t, router, viewer, http.MethodPost, approval, map[string]any{"mode": "canary"}, http.StatusForbidden)
	requestJSONAuthed[domain.EvoProposal](t, router, env.user, http.MethodPost, approval, map[string]any{"mode": "canary"}, http.StatusOK)
	stored := func() domain.EvoProposal {
		t.Helper()
		row, found := env.store.EvoProposal(p.ID)
		if !found {
			t.Fatal("missing disposable proposal")
		}
		return row
	}
	now := time.Now().UTC()
	trial := stored()
	trial.Canary.StartedAt = now.Add(-48 * time.Hour)
	must(env.store.PutEvoProposal(trial))
	trial = stored()
	candidate := domain.ContentHash(p.CandidateContent)
	seed := func(store *repo.Store, id, projectID, status string, at time.Time) {
		t.Helper()
		must(store.PutRun(domain.Run{ID: id, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf,
			Status: status, ExecutionContext: domain.TelemetryContext{ProjectID: projectID},
			CreatedAt: at, UpdatedAt: at, Nodes: map[string]*domain.NodeRun{
				"code": {NodeID: "code", Status: status},
			}}))
	}
	pin := func(id, hash string, at time.Time) {
		t.Helper()
		must(env.store.PutRunAssetPins([]domain.RunAssetPin{{RunID: id, AssetKind: domain.EvoAssetAgent,
			AssetID: env.agent.ID, Hash: hash, CreatedAt: at}}))
	}
	trialAt := now.Add(-36 * time.Hour)
	for i := range 5 {
		candidateID := fmt.Sprintf("trial-candidate-%d", i)
		controlID := fmt.Sprintf("trial-control-%d", i)
		seed(selected, candidateID, projectID, "succeeded", trialAt)
		seed(env.store, candidateID, projectID, "failed", trialAt)
		seed(selected, controlID, projectID, "succeeded", trialAt)
		pin(candidateID, candidate, trialAt)
		pin(controlID, p.BaseHash, trialAt)
	}
	seed(env.store, "trial-primary-only", projectID, "failed", trialAt)
	pin("trial-primary-only", candidate, trialAt)
	seed(env.store, "trial-foreign-shadow", projectID, "failed", trialAt)
	seed(selected, "trial-foreign-shadow", "foreign-project", "failed", trialAt)
	pin("trial-foreign-shadow", candidate, trialAt)

	reads.unavailableID = "trial-candidate-0"
	h.sweepTrials(now)
	if got := stored(); got.Revision != trial.Revision || *got.Canary != *trial.Canary {
		t.Fatalf("selected snapshot failure changed active trial: %+v", got.Canary)
	}
	// These trial samples predate the detail's one-day overview window.
	// Gray history must still reject missing storage for an in-trial pin.
	requestJSONAuthed[map[string]any](t, router, viewer, http.MethodGet, detail, nil, http.StatusServiceUnavailable)
	reads.unavailableID = ""
	h.sweepTrials(now)
	passed := stored()
	if passed.Status != domain.EvoProposalCanary || passed.Canary.Status != domain.EvoCanaryPassed ||
		passed.Canary.Canary.Clean != 5 || passed.Canary.Control.Clean != 5 || passed.Canary.Canary.Failed != 0 {
		t.Fatalf("canary did not use selected cohort: %+v", passed.Canary)
	}
	view := requestJSONAuthed[domain.EvoSOPDetail](t, router, viewer, http.MethodGet, detail, nil, http.StatusOK)
	if len(view.GrayRounds) != 1 || view.GrayRounds[0].Candidate.Runs != 5 || view.GrayRounds[0].Control.Runs != 5 ||
		len(view.GrayRounds[0].RecentRuns) != 10 {
		t.Fatalf("gray history included wrong Run evidence: %+v", view.GrayRounds)
	}
	for _, run := range view.GrayRounds[0].RecentRuns {
		if !run.Clean {
			t.Fatalf("gray history used primary shadow outcome: %+v", run)
		}
	}

	reads.unavailableID = "trial-control-0"
	requestJSONAuthed[map[string]any](t, router, env.user, http.MethodPost, approval, map[string]any{"mode": "release"}, http.StatusServiceUnavailable)
	if got := stored(); got.Revision != passed.Revision || got.Status != domain.EvoProposalCanary {
		t.Fatalf("failed current recheck promoted proposal: %+v", got)
	}
	reads.unavailableID = ""
	released := requestJSONAuthed[domain.EvoProposal](t, router, env.user, http.MethodPost, approval, map[string]any{"mode": "release"}, http.StatusOK)
	if released.Watch == nil || released.Status != domain.EvoProposalReleased {
		t.Fatalf("canary did not promote after storage recovered: %+v", released)
	}
	watchAt := released.Watch.StartedAt.Add(time.Minute)
	for i := range 5 {
		id := fmt.Sprintf("watch-selected-%d", i)
		seed(selected, id, projectID, "failed", watchAt)
		seed(env.store, id, projectID, "succeeded", watchAt)
		pin(id, candidate, watchAt)
	}
	// Simulate a watch baseline written by the previous primary-backed reader.
	released = stored()
	released.Watch.BaselineReady = true
	released.Watch.Baseline = domain.EvoArmStats{Runs: 5, Failed: 5}
	must(env.store.PutEvoProposal(released))
	released = stored()
	must(env.store.PutEvoPolicy(domain.EvoPolicy{AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, ProjectID: projectID, Level: domain.EvoLevelAuto}))

	reads.unavailableID = "watch-selected-0"
	h.sweepTrials(watchAt.Add(15 * 24 * time.Hour))
	if got := stored(); got.Revision != released.Revision || got.Status != domain.EvoProposalReleased || *got.Watch != *released.Watch {
		t.Fatalf("partial watch evidence changed persisted baseline or verdict: %+v", got.Watch)
	}
	if live, _ := env.store.Agent(env.agent.ID); live.Prompt != p.CandidateContent {
		t.Fatal("watch outage rolled back live asset")
	}
	reads.unavailableID = ""
	projects.unavailable = true
	h.sweepTrials(watchAt)
	if got := stored(); got.Revision != released.Revision || got.Status != domain.EvoProposalReleased {
		t.Fatal("watch continued during loss of selected project authority")
	}
	projects.unavailable = false
	h.sweepTrials(watchAt)
	rolledBack := stored()
	if rolledBack.Status != domain.EvoProposalRolledBack || rolledBack.Watch == nil || rolledBack.Watch.Status != domain.EvoWatchRolledBack ||
		rolledBack.Watch.Baseline.Clean != 5 || rolledBack.Watch.Current.Failed != 5 {
		t.Fatalf("watch did not requalify selected baseline and roll back: %+v", rolledBack.Watch)
	}
	if live, _ := env.store.Agent(env.agent.ID); live.Prompt != env.agent.Prompt {
		t.Fatal("watch rollback did not restore the previous asset")
	}
}

func TestEvolutionPinLedgerFailureBlocksReplayPlanAndGrayHistory(t *testing.T) {
	env := newEvoTestEnv(t)
	p := env.seedPendingProposal(t, "evp-pin-storage-failure")
	p.WorkflowID = env.wf.ID
	if err := env.store.PutEvoProposal(p); err != nil {
		t.Fatal(err)
	}
	approval := "/api/evolution/proposals/" + p.ID + "/approve"
	requestJSONAuthed[domain.EvoProposal](t, env.router, env.user, http.MethodPost, approval, map[string]any{"mode": "canary"}, http.StatusOK)
	trial, _ := env.store.EvoProposal(p.ID)
	asset, _ := env.h.loadAsset(p.AssetKind, p.AssetID)
	at := time.Now().UTC()
	env.seedArmRun(t, "healthy-pin-ledger-sample", p.BaseHash, at, "succeeded")
	detail := "/api/evolution/sops/" + env.wf.ID + "?projectId=evo-p"
	view := requestJSONAuthed[domain.EvoSOPDetail](t, env.router, env.user, http.MethodGet, detail, nil, http.StatusOK)
	if len(view.GrayRounds) != 1 || view.GrayRounds[0].Control.Runs != 1 {
		t.Fatalf("missing baseline gray history: %+v", view.GrayRounds)
	}
	if err := env.store.DB.Exec("ALTER TABLE run_asset_pins RENAME TO unavailable_run_asset_pins").Error; err != nil {
		t.Fatal(err)
	}
	if plans, err := env.h.planReplays(p, domain.EvoFinding{}, asset); !errors.Is(err, errEvolutionRunStorageUnavailable) || len(plans) != 0 {
		t.Fatalf("unavailable pin ledger returned plans=%+v err=%v", plans, err)
	}
	env.h.sweepTrials(at)
	if got, _ := env.store.EvoProposal(p.ID); got.Revision != trial.Revision || *got.Canary != *trial.Canary {
		t.Fatalf("pin ledger failure changed active trial: %+v", got.Canary)
	}
	requestJSONAuthed[map[string]any](t, env.router, env.user, http.MethodGet, detail, nil, http.StatusServiceUnavailable)
}
