// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
)

func TestConversationDeliveryUsesSelectedExecutionStores(t *testing.T) {
	testConversationSelectedStore(t, cvAStore(t))
}

func TestConversationDeliveryUsesSelectedMySQL(t *testing.T) {
	testConversationSelectedStore(t, openSelectedMySQLFixture(t))
}

func TestConversationDeliveryUsesSelectedPostgres(t *testing.T) {
	testConversationSelectedStore(t, openSelectedPostgresFixture(t))
}

func testConversationSelectedStore(t *testing.T, selected *repo.Store) {
	t.Helper()
	control := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		projectID = "conversation-attribution-selected"
		foreignID = "conversation-attribution-foreign"
		runID     = "conversation-attribution-workspace"
		movedID   = "conversation-attribution-moved"
		sessionID = "conversation-attribution-session"
	)
	user := domain.User{ID: 90141, LoginName: "conversation-attribution-owner"}
	project := domain.Project{ID: projectID, Name: "Selected workspace", OwnerID: user.ID}
	must(control.PutUser(user))
	must(selected.PutUser(user))
	must(control.PutProject(project))
	must(selected.PutProject(project))
	must(selected.PutProject(domain.Project{ID: foreignID, Name: "Other workspace project", OwnerID: user.ID}))
	workspace := domain.Run{ID: runID, Kind: domain.RunKindWorkspace, WorkflowID: domain.ConversationWorkspaceWorkflowID,
		Status: "waiting", ExecutionContext: domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: user.ID},
		Repositories: []domain.RepositoryContext{
			{RepositoryID: "selected-conversation-repo", Name: "Selected repository"},
			{Name: "Unregistered repository"},
			{RepositoryID: "selected-secondary-repo", Name: "Selected secondary repository"},
		}}
	shadow := workspace
	shadow.Repositories = []domain.RepositoryContext{{RepositoryID: "control-conversation-repo", Name: "Control repository"}}
	must(control.PutRun(shadow))
	must(selected.PutRun(workspace))
	moved := workspace
	moved.ID, moved.ExecutionContext.ProjectID = movedID, foreignID
	must(selected.PutRun(moved))
	session := domain.AssistantSession{ID: sessionID, ProjectID: projectID, Title: "Workspace delivery"}
	must(control.PutAssistantSession(user.ID, session))
	must(selected.PutAssistantSession(user.ID, session))
	deps := &deps{repo: control, historyStore: selected.AssistantRepo, conversationDeliveries: control.DeliveryRepo}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo, Runs: selected.RunsRepo, Issues: selected.IssuesRepo}.configure(deps)
	gateway := &agentToolGateway{deps: deps}
	newSession := func() *AgentToolSession {
		return &AgentToolSession{ProjectID: projectID, UserID: user.ID, User: user,
			ChatSessionID: sessionID, ChatOwnerID: user.ID, workspaceRunID: runID}
	}
	previous := shadow
	previous.ID = movedID
	if _, _, err := gateway.linkConversationRequirement(t.Context(), newSession(), previous, conversationRequirement{Title: "Moved"}, false); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("workspace moved after checkout was accepted: %v", err)
	}

	type result struct {
		issue   domain.Issue
		created bool
		err     error
	}
	start := make(chan struct{})
	replies := make(chan result, 2)
	for _, title := range []string{"Delivery A", "Delivery B"} {
		go func() {
			<-start
			// Each turn has its own session lock. The database must arbitrate.
			issue, created, err := gateway.linkConversationRequirement(t.Context(), newSession(), shadow, conversationRequirement{Title: title}, false)
			replies <- result{issue, created, err}
		}()
	}
	close(start)
	a, b := <-replies, <-replies
	if a.err != nil || b.err != nil || a.issue.ID == "" || a.issue.ID != b.issue.ID || a.created == b.created ||
		a.issue.RepositoryID != "selected-conversation-repo" || b.issue.RepositoryID != a.issue.RepositoryID ||
		!slices.Equal(a.issue.RepositoryIDs, []string{"selected-conversation-repo", "selected-secondary-repo"}) ||
		!slices.Equal(b.issue.RepositoryIDs, a.issue.RepositoryIDs) {
		t.Fatalf("parallel turns disagreed on the selected issue: %+v %+v", a, b)
	}
	run, _ := selected.RunState(runID)
	conv, _ := selected.AssistantSession(user.ID, sessionID)
	if run.ExecutionContext.IssueID != a.issue.ID || conv.IssueID != a.issue.ID {
		t.Fatalf("selected workspace and conversation were not linked: run=%q conversation=%q", run.ExecutionContext.IssueID, conv.IssueID)
	}
	var issueCount int64
	must(selected.DB.Table("issues").Where("project_id = ?", projectID).Count(&issueCount).Error)
	if issueCount != 1 {
		t.Fatalf("the selected project contains %d requirements after concurrent registration", issueCount)
	}

	attributeConversationUsage(deps, newSession(), "claude-sonnet-4", &domain.TokenUsage{InputTokens: 45, OutputTokens: 5, TotalTokens: 50})
	mrs := []deliveredMR{{URL: "https://github.com/acme/conversation-delivery/pull/341", TargetBranch: "main", RegisteredBy: user.ID}}
	registered, err := gateway.recordConversationMRs(t.Context(), projectID, a.issue.ID, mrs, nil)
	if err != nil || len(registered) != 1 {
		t.Fatalf("record selected delivery: %v, %v", registered, err)
	}
	selectedMRs, err := selected.DeliveryRepo.LookupMRDeliveryStates(t.Context(), registered)
	must(err)
	controlMRs, err := control.DeliveryRepo.LookupMRDeliveryStates(t.Context(), registered)
	must(err)
	run, _ = selected.RunState(runID)
	controlRun, _ := control.RunState(runID)
	controlConv, _ := control.AssistantSession(user.ID, sessionID)
	if _, found := control.Issue(a.issue.ID); found || controlRun.ExecutionContext.IssueID != "" || controlConv.IssueID != "" ||
		controlRun.Usage.TotalTokens != 0 || run.Usage.TotalTokens != 50 ||
		selectedMRs[registered[0]].IssueID != a.issue.ID || controlMRs[registered[0]].IssueID != "" {
		t.Fatalf("workspace association, usage or delivery crossed the storage boundary")
	}
}

func TestConversationIssueCreationRollsBackWhenWorkspaceLinkFails(t *testing.T) {
	gateway, session, store := conversationIssueFixture(t)
	if err := store.DB.Exec(`CREATE TRIGGER reject_conversation_link BEFORE UPDATE OF execution_context ON runs
		WHEN OLD.id = 'ws-1' BEGIN SELECT RAISE(ABORT, 'fixture rejected workspace link'); END`).Error; err != nil {
		t.Fatal(err)
	}
	run, _ := store.RunState("ws-1")
	if issue, created, err := gateway.linkConversationRequirement(t.Context(), session, run, conversationRequirement{Title: "Create then link"}, false); err == nil || created || issue.ID != "" {
		t.Fatalf("a partial workspace link was reported as successful: %+v %v %v", issue, created, err)
	}
	var issueCount int64
	if err := store.DB.Table("issues").Where("project_id = ?", session.ProjectID).Count(&issueCount).Error; err != nil {
		t.Fatal(err)
	}
	run, _ = store.RunState("ws-1")
	if issueCount != 0 || run.ExecutionContext.IssueID != "" {
		t.Fatalf("failing link left a requirement or association: count=%d link=%q", issueCount, run.ExecutionContext.IssueID)
	}
}
