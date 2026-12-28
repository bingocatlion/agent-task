// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestSemanticJudgeUsesCurrentSelectedExecutionAuthority(t *testing.T) {
	for _, tc := range []struct {
		name       string
		wantCalls  int
		wantResult bool
	}{
		{name: "selected runs and swapped order", wantCalls: 2, wantResult: true},
		{name: "selected project authority removed", wantCalls: 1},
		{name: "selected workflow archived", wantCalls: 2},
		{name: "proposal decision recorded", wantCalls: 2},
		{name: "first model unavailable", wantCalls: 1},
		{name: "second response malformed", wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			project := domain.Project{ID: "evo-p", Name: "Selected project", OwnerID: env.user.ID}
			must(env.store.PutProject(project))
			must(selected.PutProject(project))
			must(selected.PutWorkflow(env.wf))
			must(selected.PutUser(domain.User{ID: env.user.ID, StaffID: env.user.StaffID, LoginName: env.user.LoginName}))
			const selectedKey = "fixture-selected-semantic-account"
			_, err = selected.UpdateUserCredentials(env.user.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: selectedKey})
			must(err)

			d := &deps{repo: env.store, engine: env.engine}
			ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo, Accounts: selected.UsersRepo}.configure(d)
			h := newEvolutionHandlers(d)
			proposal := env.seedPendingProposal(t, "selected-judge")
			proposal.WorkflowID, proposal.CreatedBy = env.wf.ID, env.user.ID
			must(env.store.PutEvoProposal(proposal))
			seed := func(store *repo.Store, id, projectID, output string) {
				t.Helper()
				now := time.Now().UTC()
				must(store.PutRun(domain.Run{
					ID: id, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "succeeded",
					ExecutionContext: domain.TelemetryContext{ProjectID: projectID}, CreatedAt: now, UpdatedAt: now,
					Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded", Output: output}},
				}))
			}
			seed(env.store, "original", project.ID, "primary-only-text")
			seed(selected, "original", project.ID, "selected-original-text")
			seed(selected, "replay", project.ID, "selected-replay-text")
			seed(selected, "foreign", "another-project", "foreign-project-text")
			replays := []domain.EvoReplay{
				{SourceRunID: "foreign", RunID: "replay", Outcome: domain.EvoOutcomeFixed},
				{SourceRunID: "original", RunID: "replay", Outcome: domain.EvoOutcomeFixed},
			}
			calls := 0
			setEvoImproveForTest(func(_ context.Context, _ domain.EvoProposal, _, prompt string, actor domain.User) (string, error) {
				calls++
				if actor.ID != env.user.ID || actor.CodeBuddyAPIKey != selectedKey {
					t.Fatal("semantic judgment did not use the selected account")
				}
				old, new := strings.Index(prompt, "selected-original-text"), strings.Index(prompt, "selected-replay-text")
				if old < 0 || new < 0 || (old < new) != (calls == 1) || strings.Contains(prompt, "primary-only-text") || strings.Contains(prompt, "foreign-project-text") {
					t.Fatal("semantic judgment used the wrong run evidence or A/B order")
				}
				if calls == 1 {
					switch tc.name {
					case "selected project authority removed":
						project.OwnerID = env.user.ID + 1
						must(selected.PutProject(project))
					case "first model unavailable":
						return "", errors.New("fixture model unavailable")
					}
					return `{"winner":"B"}`, nil
				}
				switch tc.name {
				case "selected workflow archived":
					archived := env.wf
					archived.Status = "archived"
					_, err := selected.SaveWorkflow(archived)
					must(err)
				case "proposal decision recorded":
					decided, _ := env.store.EvoProposal(proposal.ID)
					decided.Status, decided.DecisionNote = domain.EvoProposalRejected, "reviewer decision"
					must(env.store.PutEvoProposal(decided))
				case "second response malformed":
					return "no verdict", nil
				}
				return `{"winner":"A"}`, nil
			})
			t.Cleanup(func() { setEvoImproveForTest(nil) })

			h.attachSemanticJudge(proposal.ID, replays)
			stored, exists := env.store.EvoProposal(proposal.ID)
			if calls != tc.wantCalls || !exists || (stored.SemanticJudge != nil) != tc.wantResult {
				t.Fatalf("semantic judgment made %d calls and stored result %t", calls, stored.SemanticJudge != nil)
			}
			if tc.wantResult && (!stored.SemanticJudge.Consistent || stored.SemanticJudge.Winner != "new" || stored.Status != domain.EvoProposalPending) {
				t.Fatalf("semantic judgment changed the review decision: %+v", stored)
			}
			if tc.name == "proposal decision recorded" && (stored.Status != domain.EvoProposalRejected || stored.DecisionNote != "reviewer decision") {
				t.Fatalf("a late judgment changed the recorded decision: %+v", stored)
			}
		})
	}
}

func TestSOPAssertionGenerationUsesSelectedExecutionAuthority(t *testing.T) {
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
	const selectedKey = "fixture-selected-assertion-provider"
	const prompt = "必须生成 selected-result.json"
	must(selected.PutUser(domain.User{ID: env.user.ID, StaffID: env.user.StaffID, LoginName: env.user.LoginName}))
	_, err = selected.UpdateUserCredentials(env.user.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: selectedKey})
	must(err)
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: env.user.ID}))
	must(selected.PutWorkflow(env.wf))
	must(env.store.PutSOPDetection(projectID, domain.SOPDetectionConfig{Model: "codex:primary-project-model"}))
	must(selected.PutSOPDetection(projectID, domain.SOPDetectionConfig{Model: "codex:selected-project-model"}))
	primaryRole := env.agent
	primaryRole.Model = "codex:primary-role-model"
	must(env.store.PutAgent(primaryRole))
	selectedRole := env.agent
	selectedRole.Model = "codex:selected-role-model"
	must(selected.PutAgent(selectedRole))
	seed := func(store *repo.Store, id, project, artifact string) {
		t.Helper()
		now := time.Now().UTC()
		must(store.PutRun(domain.Run{
			ID: id, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "succeeded",
			CreatedAt: now.Add(-time.Minute), UpdatedAt: now,
			ExecutionContext: domain.TelemetryContext{ProjectID: project},
			Nodes:            map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded", Attempt: 1}},
			Artifacts: []domain.Artifact{
				{ID: "artifact-" + id, RunID: id, NodeID: "code", Attempt: 1, Name: artifact, Path: artifact, Content: `{}`},
			},
		}))
	}
	seed(env.store, "assertion-shared-id", projectID, "primary-result.json")
	seed(selected, "assertion-shared-id", projectID, "selected-result.json")
	seed(selected, "assertion-foreign-id", "foreign-project", "foreign-result.json")

	stores := ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Accounts: selected.UsersRepo,
		Workflows: selected.CatalogRepo, Assets: selected.CatalogRepo}
	buildRoutes := func(stores ExecutionHTTPStorage) *gin.Engine {
		d := &deps{repo: env.store}
		stores.configure(d)
		router := gin.New()
		registerEvolutionRoutes(router, newEvolutionHandlers(d))
		return router
	}
	router := buildRoutes(stores)
	target := "/api/evolution/sops/" + env.wf.ID + "/assertions/generate?projectId=" + projectID
	var modelCalls int
	wantModel := "codex:selected-project-model"
	setEvoImproveForTest(func(_ context.Context, proposal domain.EvoProposal, system, input string, actor domain.User) (string, error) {
		modelCalls++
		if actor.ID != env.user.ID || actor.CodeBuddyAPIKey != selectedKey || proposal.ProjectID != projectID ||
			proposal.WorkflowID != env.wf.ID || proposal.Model != wantModel {
			t.Fatal("assertion generation used a credential or model outside selected execution authority")
		}
		if !strings.Contains(system, "artifact_exists") || !strings.Contains(input, "selected-result.json") ||
			strings.Contains(input, "primary-result.json") || strings.Contains(input, "foreign-result.json") {
			t.Fatalf("assertion input did not preserve its selected project scope: %s", input)
		}
		return `{"assertions":[{"kind":"unknown","name":"Invalid candidate"},{"kind":"artifact_exists","path":"selected-result.json"}]}`, nil
	})
	t.Cleanup(func() { setEvoImproveForTest(nil) })
	type reply struct {
		Source     string                        `json:"source"`
		Candidates []domain.EvoAssertionBacktest `json:"candidates"`
	}
	generate := func(routes *gin.Engine, wantSource string) {
		t.Helper()
		got := requestJSONAuthed[reply](t, routes, env.user, http.MethodPost, target,
			map[string]string{"prompt": prompt}, http.StatusOK)
		if got.Source != wantSource || len(got.Candidates) != 1 {
			t.Fatalf("assertion response = %+v, want one %s candidate", got, wantSource)
		}
		candidate := got.Candidates[0]
		if candidate.Assertion.Path != "selected-result.json" || !candidate.Assertion.Enabled ||
			candidate.Assertion.Prompt != prompt || candidate.TestedRuns != 1 || candidate.PassedRuns != 1 || !candidate.AllPassed {
			t.Fatalf("assertion was not backtested against the original selected Run: %+v", candidate)
		}
	}
	generate(router, "llm")
	must(selected.PutSOPDetection(projectID, domain.SOPDetectionConfig{Enabled: true}))
	wantModel = "codex:selected-role-model"
	generate(router, "llm")

	// A configured store without the evaluation-account contract may not use the primary credential.
	stores.Accounts = struct{ accountstore.Store }{selected.UsersRepo}
	generate(buildRoutes(stores), "rule")
	if modelCalls != 2 {
		t.Fatalf("model called %d times after reading selected and unavailable credentials", modelCalls)
	}
}

func TestSOPPolicyModelsUseSelectedAccountAndProvider(t *testing.T) {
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
	must(selected.PutUser(domain.User{ID: env.user.ID, StaffID: env.user.StaffID, LoginName: env.user.LoginName}))
	_, err = env.store.UpdateUserCredentials(env.user.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-primary-codex"})
	must(err)
	_, err = selected.UpdateUserCredentials(env.user.ID, repo.UserCredentialUpdate{
		CodexAPIKey: "fixture-selected-codex", ClaudeCodeAPIKey: "fixture-selected-claude",
	})
	must(err)
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected policy project", OwnerID: env.user.ID}))
	must(selected.PutWorkflow(env.wf))

	build := func(accounts accountstore.Store) (*evolutionHandlers, *gin.Engine) {
		d := &deps{repo: env.store}
		ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo,
			Accounts: accounts, Workflows: selected.CatalogRepo}.configure(d)
		handler, router := newEvolutionHandlers(d), gin.New()
		registerEvolutionRoutes(router, handler)
		return handler, router
	}
	_, router := build(selected.UsersRepo)
	target := "/api/evolution/sops/" + env.wf.ID + "/policy?projectId=" + projectID
	const codexModel = "codex:fixture-codex-model"
	const claudeModel = "claude-code:fixture-claude-model"
	for _, model := range []string{codexModel, claudeModel} {
		response := requestJSONAuthed[domain.EvoSOPPolicy](t, router, env.user, http.MethodPut, target,
			map[string]string{"model": model}, http.StatusOK)
		if response.Model != model || response.UpdatedBy != env.user.ID {
			t.Fatalf("saved model = %q, owner = %d", response.Model, response.UpdatedBy)
		}
	}
	_, err = selected.UpdateUserCredentials(env.user.ID, repo.UserCredentialUpdate{CodexAPIKeyClear: true})
	must(err)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPut, target,
		map[string]string{"model": codexModel}, http.StatusBadRequest)

	// The identity projection remains available for authorization, but the store cannot provide model credentials.
	unavailable, unavailableRouter := build(struct{ accountstore.Store }{selected.UsersRepo})
	requestJSONAuthed[map[string]string](t, unavailableRouter, env.user, http.MethodPut, target,
		map[string]string{"model": claudeModel}, http.StatusServiceUnavailable)
	saved := env.store.EvoSOPPolicy(projectID, env.wf.ID)
	if saved.Model != claudeModel || saved.UpdatedBy != env.user.ID {
		t.Fatal("a denied update replaced the authorized policy")
	}
	if reason := unavailable.diagnoseSOPAutoBlockReason(projectID, env.wf, saved, domain.EvoBudgetStatus{}, nil, nil, time.Now().UTC()); !strings.Contains(reason, "账号不可用") {
		t.Fatalf("diagnosis used a primary-account fallback: %s", reason)
	}
}
