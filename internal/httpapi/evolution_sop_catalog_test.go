// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestEvolutionInitialProposalRechecksAuthorityAfterQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
		t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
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
		member := domain.ProjectMember{UserID: env.user.ID, Role: domain.ProjectRoleMember}
		primary, ok := env.store.Project(projectID)
		if !ok {
			t.Fatal("primary fixture project is missing")
		}
		primary.Members = []domain.ProjectMember{member}
		must(env.store.PutProject(primary))
		must(selected.PutProject(domain.Project{ID: projectID, Name: "Evolution", Members: []domain.ProjectMember{member}}))
		must(selected.PutWorkflow(env.wf))

		d := &deps{repo: env.store, engine: env.engine}
		ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
		h := newEvolutionHandlers(d)
		finding := domain.EvoFinding{
			ID: "initial-proposal-finding", ProjectID: projectID, AssetKind: domain.EvoAssetAgent,
			AssetID: env.agent.ID, Status: domain.EvoFindingOpen,
		}
		must(env.store.PutEvoFinding(finding))
		p, queued, created, err := env.store.SubmitEvoProposal(domain.EvoProposal{
			ID: "initial-proposal-selected-membership", ProjectID: projectID, FindingID: finding.ID,
			WorkflowID: env.wf.ID, CreatedBy: env.user.ID, Status: domain.EvoProposalDrafting,
			AssetKind: finding.AssetKind, AssetID: finding.AssetID,
		}, "initial-proposal-queue-item", "")
		must(err)
		if !created || queued != nil {
			t.Fatal("test proposal was not reserved as a new draft")
		}

		calls := make(chan struct{}, 1)
		setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, _ domain.User) (string, error) {
			select {
			case calls <- struct{}{}:
			default:
			}
			return "", nil
		})
		t.Cleanup(func() { setEvoImproveForTest(nil) })
		if actor, ok := h.resolveProposalActor(t.Context(), p, false); !ok || actor.ID != env.user.ID {
			t.Fatal("initial proposal did not start with the selected project's write permission")
		}

		for range cap(h.jobs) {
			h.jobs <- struct{}{}
		}
		h.launchProposalJob(p, finding, false)
		synctest.Wait()
		if waiting, ok := env.store.EvoProposal(p.ID); !ok || waiting.Status != domain.EvoProposalDrafting {
			t.Fatalf("proposal changed while waiting for a job slot: %+v", waiting)
		}
		current, ok := selected.Project(projectID)
		if !ok || !current.HasWritableMember(env.user.ID) {
			t.Fatal("selected project did not retain the original writer")
		}
		member.Role = domain.ProjectRoleViewer
		current.Members = []domain.ProjectMember{member}
		must(selected.PutProject(current))
		for range cap(h.jobs) {
			<-h.jobs
		}
		synctest.Wait()

		saved, ok := env.store.EvoProposal(p.ID)
		if !ok || saved.Status != domain.EvoProposalFailed || !strings.Contains(saved.Error, "项目权限") ||
			saved.CandidateContent != "" || len(saved.Replays) != 0 {
			t.Fatalf("initial proposal continued after its selected project revoked write permission: %+v", saved)
		}
		select {
		case <-calls:
			t.Fatal("revoked writer reached the model after leaving the queue")
		default:
		}
	})
}

func TestEvolutionInitialProposalFencesProviderReturn(t *testing.T) {
	const projectID = "evo-p"
	const nextTitle = "Resumed by the current job"
	for _, name := range []string{"member revoked", "workflow removed", "newer draft with old success", "newer draft with old failure"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
			t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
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
			project, ok := env.store.Project(projectID)
			if !ok {
				t.Fatal("project fixture is missing")
			}
			project.Members = []domain.ProjectMember{{UserID: env.user.ID, Role: domain.ProjectRoleMember}}
			must(env.store.PutProject(project))
			must(selected.PutProject(project))
			must(selected.PutWorkflow(env.wf))
			source := env.seedRun(t, "provider-return-original-sample", "failed", "failed", "missing a test")
			must(selected.PutRun(source))
			d := &deps{repo: env.store, engine: env.engine}
			ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
			h := newEvolutionHandlers(d)
			finding := domain.EvoFinding{
				ID: "provider-return-finding", ProjectID: projectID, AssetKind: domain.EvoAssetAgent,
				AssetID: env.agent.ID, Status: domain.EvoFindingOpen, SampleRunIDs: []string{source.ID},
			}
			must(env.store.PutEvoFinding(finding))
			p, queued, created, err := env.store.SubmitEvoProposal(domain.EvoProposal{
				ID: "provider-return-proposal", ProjectID: projectID, FindingID: finding.ID,
				WorkflowID: env.wf.ID, CreatedBy: env.user.ID, Status: domain.EvoProposalDrafting,
				AssetKind: finding.AssetKind, AssetID: finding.AssetID,
			}, "provider-return-queue", "")
			must(err)
			if !created || queued != nil {
				t.Fatal("test proposal was not reserved")
			}
			calls := 0
			setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, _ domain.User) (string, error) {
				calls++
				switch name {
				case "member revoked":
					current, found := selected.Project(projectID)
					if !found {
						t.Fatal("selected project is missing")
					}
					current.Members[0].Role = domain.ProjectRoleViewer
					must(selected.PutProject(current))
				case "workflow removed":
					must(selected.DeleteWorkflow(env.wf.ID))
				default:
					next, found := env.store.EvoProposal(p.ID)
					if !found {
						t.Fatal("original draft is missing")
					}
					next.Title = nextTitle
					must(env.store.PutEvoProposal(next))
					if name == "newer draft with old failure" {
						return "", errors.New("older provider request failed")
					}
				}
				return `{"title":"Add the missing test","rationale":"Replay the original failure","content":"原始正文：请完成开发任务并自测。提交前必须运行单元测试。"}`, nil
			})
			t.Cleanup(func() { setEvoImproveForTest(nil) })
			h.runProposalJob(p, finding, false)
			current, found := env.store.EvoProposal(p.ID)
			if calls != 1 || !found {
				t.Fatalf("unexpected provider call count or missing proposal: calls=%d found=%t error=%q", calls, found, current.Error)
			}
			if name == "member revoked" || name == "workflow removed" {
				if current.Status != domain.EvoProposalFailed || !strings.Contains(current.Error, "项目权限或模型凭据已变化") ||
					current.CandidateContent != "" || len(current.Replays) != 0 {
					t.Fatalf("provider return bypassed selected authority: status=%s candidate=%q replays=%d error=%q",
						current.Status, current.CandidateContent, len(current.Replays), current.Error)
				}
				return
			}
			if current.Status != domain.EvoProposalDrafting || current.Title != nextTitle ||
				current.Revision != p.Revision+1 || current.CandidateContent != "" || len(current.Replays) != 0 {
				t.Fatalf("stale provider return changed a newer draft: status=%s title=%q revision=%d replays=%d",
					current.Status, current.Title, current.Revision, len(current.Replays))
			}
		})
	}
}

func TestEvolutionProposalUsesSelectedAccountAuthority(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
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
	const selectedKey = "selected-evolution-fixture-key"
	identity := domain.User{ID: env.user.ID, StaffID: env.user.StaffID, LoginName: env.user.LoginName}
	must(selected.PutUser(identity))
	_, err = selected.UpdateUserCredentials(identity.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: selectedKey})
	must(err)
	member := domain.ProjectMember{UserID: identity.ID, Role: domain.ProjectRoleMember}
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Evolution", Members: []domain.ProjectMember{member}}))
	must(selected.PutWorkflow(env.wf))

	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	setEvoImproveForTest(func(context.Context, domain.EvoProposal, string, string, domain.User) (string, error) {
		return "", nil
	})
	t.Cleanup(func() { setEvoImproveForTest(nil) })
	p := domain.EvoProposal{ProjectID: projectID, WorkflowID: env.wf.ID, CreatedBy: identity.ID}
	actor, allowed := h.resolveProposalActor(t.Context(), p, false)
	if !allowed || actor.ID != identity.ID || actor.CodeBuddyAPIKey != selectedKey {
		t.Fatal("the proposal must use the selected account and its current credential")
	}

	_, err = selected.UpdateUserCredentials(identity.ID, repo.UserCredentialUpdate{CodeBuddyAPIKeyClear: true})
	must(err)
	actor, found := h.readEvolutionAccount(identity.ID)
	if !found || actor.CodeBuddyAPIKey != "" {
		t.Fatal("a cleared selected credential was replaced by the primary account credential")
	}
	project, found := selected.Project(projectID)
	if !found {
		t.Fatal("selected fixture project is missing")
	}
	member.Role = domain.ProjectRoleViewer
	project.Members = []domain.ProjectMember{member}
	must(selected.PutProject(project))
	must(env.store.SetUserPlatformRole(identity.ID, domain.PlatformRoleAdmin))
	if _, allowed := h.resolveProposalActor(t.Context(), p, false); allowed {
		t.Fatal("a stale primary platform role granted proposal execution to a selected viewer")
	}

	identity.LoginName = "different-evolution-account"
	must(selected.PutUser(identity))
	if _, found := h.readEvolutionAccount(identity.ID); found {
		t.Fatal("different accounts reused the same proposal audit identity")
	}
}

func TestEvolutionRefinementUsesCurrentSelectedWorkflow(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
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
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))
	must(selected.PutWorkflow(env.wf))

	d := &deps{repo: env.store, engine: env.engine}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	proposal := env.seedPendingProposal(t, "refine-selected-catalog")
	proposal.WorkflowID = env.wf.ID
	proposal.CreatedBy = env.user.ID
	proposal.Status = domain.EvoProposalDrafting
	must(env.store.PutEvoProposal(proposal))
	calls := make(chan struct{}, 1)
	setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, _ string, _ domain.User) (string, error) {
		calls <- struct{}{}
		return "", nil
	})
	t.Cleanup(func() { setEvoImproveForTest(nil) })
	check := func(t *testing.T, p domain.EvoProposal, want bool) {
		t.Helper()
		actor, allowed := h.resolveProposalActor(t.Context(), p, false)
		if allowed != want || allowed && actor.ID != env.user.ID {
			t.Fatalf("refinement authorization = %v, actor = %d, want allowed = %v", allowed, actor.ID, want)
		}
	}

	check(t, proposal, true)
	historical := proposal
	historical.WorkflowID = ""
	check(t, historical, true)

	archived := env.wf
	archived.Status = "archived"
	archived, err = selected.SaveWorkflow(archived)
	must(err)
	check(t, proposal, false)
	moved := archived
	moved.ProjectID = "another-project"
	moved.Status = env.wf.Status
	must(selected.PutWorkflow(moved))
	check(t, proposal, false)
	must(selected.DeleteWorkflow(env.wf.ID))
	check(t, proposal, false)

	must(selected.PutWorkflow(env.wf))
	check(t, proposal, true)
	must(selected.DB.Exec("ALTER TABLE workflows RENAME TO temporarily_unavailable_workflows").Error)
	check(t, proposal, false)
	proposal, ok := env.store.EvoProposal(proposal.ID)
	if !ok {
		t.Fatal("refinement fixture is missing its drafting revision")
	}
	h.refineProposalJob(proposal, nil)
	saved, found := env.store.EvoProposal(proposal.ID)
	if !found || saved.Status != domain.EvoProposalFailed || saved.RefineRound != 0 ||
		saved.CandidateContent != proposal.CandidateContent || !strings.Contains(saved.Error, "LOOP") {
		t.Fatalf("queued refinement did not stop on an unavailable execution catalog: %+v", saved)
	}
	select {
	case <-calls:
		t.Fatal("an unavailable execution catalog admitted a model call")
	default:
	}
}

func TestEvolutionSOPUsesSelectedWorkflowCatalog(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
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
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))

	wf := env.wf
	wf.Name = "Selected live LOOP"
	must(selected.PutWorkflow(wf))
	noRuns := wf
	noRuns.ID, noRuns.Name = "selected-new-loop", "Selected new LOOP"
	must(selected.PutWorkflow(noRuns))
	foreign := wf
	foreign.ID, foreign.ProjectID = "primary-only-loop", projectID
	must(env.store.PutWorkflow(foreign))
	historical := wf
	historical.ID, historical.Name = "selected-retired-loop", "Selected historical LOOP"
	seed := func(wf domain.WorkflowDefinition, runID string) {
		t.Helper()
		now := time.Now().UTC()
		must(selected.PutRun(domain.Run{
			ID: runID, WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "succeeded",
			ExecutionContext: domain.TelemetryContext{ProjectID: projectID},
			CreatedAt:        now, UpdatedAt: now,
			Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}},
		}))
	}
	seed(wf, "sop-selected-history")
	seed(historical, "sop-retired-history")

	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	router := gin.New()
	registerEvolutionRoutes(router, newEvolutionHandlers(d))
	const base = "/api/evolution/sops"
	const query = "?projectId=" + projectID
	detailPath := base + "/" + wf.ID + query
	policyPath := base + "/" + wf.ID + "/policy"
	detail := requestJSONAuthed[domain.EvoSOPDetail](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusOK)
	if detail.WorkflowName != wf.Name || detail.LatestMetrics.Runs != 1 {
		t.Fatalf("selected workflow or run missing: name=%q runs=%d", detail.WorkflowName, detail.LatestMetrics.Runs)
	}
	list := requestJSONAuthed[[]domain.EvoSOPSummary](t, router, env.user, http.MethodGet, base+query, nil, http.StatusOK)
	names := make(map[string]string)
	for _, item := range list {
		names[item.WorkflowID] = item.WorkflowName
	}
	if len(names) != 3 || names[wf.ID] != wf.Name || names[noRuns.ID] != noRuns.Name || names[historical.ID] != historical.Name {
		t.Fatalf("unexpected project catalog: %v", names)
	}
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+"/"+foreign.ID+query, nil, http.StatusNotFound)
	requestJSONAuthed[domain.EvoSOPPolicy](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "enabled": false, "batchSize": 11}, http.StatusOK)

	moved := wf
	moved.ProjectID = "foreign-selected-project"
	must(selected.PutWorkflow(moved))
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "batchSize": 18}, http.StatusNotFound)
	list = requestJSONAuthed[[]domain.EvoSOPSummary](t, router, env.user, http.MethodGet, base+query, nil, http.StatusOK)
	for _, item := range list {
		if item.WorkflowID == moved.ID {
			t.Fatal("a stale Run snapshot admitted a moved workflow")
		}
	}

	must(selected.DB.Exec("ALTER TABLE workflows RENAME TO temporarily_unavailable_workflows").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+"/"+historical.ID+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "batchSize": 18}, http.StatusServiceUnavailable)
	must(selected.DB.Exec("ALTER TABLE temporarily_unavailable_workflows RENAME TO workflows").Error)
	must(selected.DB.Exec("ALTER TABLE runs RENAME TO temporarily_unavailable_runs").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPost, base+"/"+wf.ID+"/baseline/reset",
		map[string]string{"projectId": projectID}, http.StatusServiceUnavailable)
	saved, found := env.store.EvoSOPPolicyStored(projectID, wf.ID)
	if !found || saved.BatchSize != 11 {
		t.Fatal("an unavailable or foreign catalog changed the project policy")
	}
}

func TestEvolutionSOPEvaluationUsesSelectedRunStore(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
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
	const runID = "evaluation-run-with-primary-shadow"
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	wf := env.wf
	now := time.Now().UTC()
	run := domain.Run{
		ID: runID, WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID},
		CreatedAt:        now, UpdatedAt: now,
		Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}},
	}
	seed := func(store *repo.Store, score int, summary string) {
		t.Helper()
		must(store.PutProject(project))
		must(store.PutWorkflow(wf))
		must(store.PutRun(run))
		must(store.PutRunEval(domain.RunEvalRecord{
			ID: "manual-evaluation", RunID: runID, Status: domain.RunEvalSucceeded,
			Score: score, CreatedAt: now,
		}))
		must(store.PutRunEval(domain.RunEvalRecord{
			ID: domain.SOPDetectionEvalID(runID), RunID: runID, Status: domain.RunEvalSucceeded,
			SOPDetection: true, CreatedAt: now, Result: domain.RunEvalResult{Summary: summary},
		}))
	}
	const selectedSummary = "selected assessment witness"
	seed(env.store, 12, "primary assessment shadow")
	seed(selected, 89, selectedSummary)
	must(env.store.PutEvoFinding(domain.EvoFinding{
		ID: "prior-open-finding", ProjectID: projectID, Status: domain.EvoFindingOpen,
		AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, UpdatedAt: now, CreatedAt: now,
	}))

	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	router := gin.New()
	registerEvolutionRoutes(router, h)
	const base = "/api/evolution/sops"
	const query = "?projectId=" + projectID
	detailPath := base + "/" + wf.ID + query
	detail := requestJSONAuthed[domain.EvoSOPDetail](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusOK)
	if !strings.Contains(detail.LastRunNote, selectedSummary) {
		t.Fatalf("detail did not use selected detection: %q", detail.LastRunNote)
	}
	evals, _, err := h.loadSOPRunEvals([]domain.Run{run})
	must(err)
	if evals[runID].Score != 89 {
		t.Fatalf("manual evaluation from selected store missing: %+v", evals[runID])
	}
	must(selected.DB.Exec("ALTER TABLE run_evals RENAME TO temporarily_unavailable_run_evals").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPost, "/api/evolution/diagnose",
		map[string]string{"projectId": projectID}, http.StatusServiceUnavailable)
	if finding, found := env.store.EvoFinding("prior-open-finding"); !found || finding.Status != domain.EvoFindingOpen {
		t.Fatal("diagnosis with unavailable run evidence changed the existing finding")
	}
}
