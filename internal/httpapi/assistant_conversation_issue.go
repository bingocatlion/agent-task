package httpapi

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
)

// conversationRequirement is the requirement Main Bot identified in an
// ordinary conversation that changes code directly, without a LOOP.
type conversationRequirement struct {
	Title       string
	Description string
}

// linkConversationRequirement ties a conversation workspace to the
// requirement it works on, so it shows up in the requirement list, delivery
// and analytics instead of as an anonymous workspace. A workspace keeps the
// requirement it already has. Otherwise an explicitly identified requirement
// is created; with preferSession the conversation's own open requirement is
// reused first. Without a title nothing is created. LOOP runs are never
// relinked: their requirement is set when they are dispatched.
func (h *agentToolGateway) linkConversationRequirement(ctx context.Context, s *AgentToolSession, run domain.Run, req conversationRequirement, preferSession bool) (domain.Issue, bool, error) {
	if s.ProjectID == "" || run.ExecutionContext.ProjectID != "" && run.ExecutionContext.ProjectID != s.ProjectID {
		return domain.Issue{}, false, nil
	}
	if !run.IsWorkspace() {
		issue, found := h.issueStorage().Issue(run.ExecutionContext.IssueID)
		if found && issue.ProjectID == s.ProjectID {
			return issue, false, nil
		}
		return domain.Issue{}, false, nil
	}
	_, runs := h.selectedSQLTaskStores()
	if runs == nil {
		return domain.Issue{}, false, fmt.Errorf("对话工作区和需求需要同一套执行仓储")
	}
	s.workspaceMu.Lock()
	defer s.workspaceMu.Unlock()
	var conv domain.AssistantSession
	if s.ChatSessionID != "" && s.ChatOwnerID != 0 {
		conv, _ = h.historyStorage().AssistantSession(s.ChatOwnerID, s.ChatSessionID)
		if conv.ProjectID != "" && conv.ProjectID != s.ProjectID {
			conv = domain.AssistantSession{}
		}
	}
	var preferredID string
	if req.Title == "" || preferSession {
		preferredID = conv.IssueID
	}
	var candidate domain.Issue
	if req.Title != "" {
		candidate = conversationRequirementIssue(s, run.ID, conv, req)
	}
	issue, created, err := runs.LinkOrCreateConversationIssue(ctx, run.ID, s.ProjectID, preferredID, candidate)
	if err != nil || issue.ID == "" {
		return issue, created, err
	}
	if s.ChatSessionID != "" && s.ChatOwnerID != 0 && conv.IssueID == "" {
		// A new conversation is saved only when its first turn ends;
		// attributeConversationUsage links it then.
		_, _ = h.historyStorage().LinkAssistantSessionIssue(s.ChatOwnerID, s.ChatSessionID, s.ProjectID, issue.ID)
	}
	return issue, created, nil
}

// conversationRequirementIssue builds the requirement a conversation
// workspace creates for req: the default status, source and assignee, the
// create operation naming the conversation. The repository binding is
// copied from the workspace's current snapshot in the storage transaction.
func conversationRequirementIssue(s *AgentToolSession, runID string, conv domain.AssistantSession, req conversationRequirement) domain.Issue {
	issue := domain.Issue{
		ID:                    fmt.Sprintf("issue-%d", time.Now().UnixNano()),
		ProjectID:             s.ProjectID,
		Title:                 truncateRunes(req.Title, 200),
		Description:           req.Description,
		Status:                "in_progress",
		Priority:              "medium",
		Kind:                  "requirement",
		Source:                "local",
		AutomationState:       "ignored",
		AssigneeUserID:        s.UserID,
		ConversationSessionID: s.ChatSessionID,
	}
	actor := strings.TrimSpace(s.User.ChineseName)
	if actor == "" {
		actor = s.User.LoginName
	}
	detail := "对话中识别为需求并创建，在对话工作区 " + runID + " 直接改代码"
	if title := strings.TrimSpace(conv.Title); title != "" {
		detail = "对话「" + truncateRunes(title, 40) + "」中识别为需求并创建，在对话工作区 " + runID + " 直接改代码"
	}
	issue.AppendOperation(domain.IssueOperation{Actor: actor, ActorUserID: s.UserID, Action: "create", Detail: detail})
	return issue
}

// recordConversationMRs registers the MRs a conversation workspace submitted
// as the requirement's delivery MRs. MR polling then marks the requirement
// delivered once they merge, and analytics counts them like LOOP deliveries.
func (h *agentToolGateway) recordConversationMRs(ctx context.Context, projectID, issueID string, delivered []deliveredMR, repos []domain.Repository) ([]domain.MRDeliveryKey, error) {
	if strings.TrimSpace(issueID) == "" {
		return nil, nil
	}
	mrs := make([]deliverystore.ConversationMR, 0, len(delivered))
	for _, r := range delivered {
		project, iid, url, ok := domain.ParseDeliveryMRURL(r.URL)
		if !ok {
			continue
		}
		mr := domain.DeliveryMR{Repository: r.Repository, Project: project, IID: iid, URL: url, State: "opened", TargetBranch: r.TargetBranch}
		if repo, ok := repositoryForMRProject(repos, project); ok {
			mr.RepositoryID = repo.ID
			if mr.Repository == "" {
				mr.Repository = repo.Name
			}
		}
		if mr.Repository == "" {
			mr.Repository = project
		}
		mrs = append(mrs, deliverystore.ConversationMR{DeliveryMR: mr, RegisteredBy: r.RegisteredBy})
	}
	if len(mrs) == 0 {
		return nil, nil
	}
	if h.conversationDeliveries == nil {
		return nil, fmt.Errorf("对话交付仓储暂不可用")
	}
	return h.conversationDeliveries.RegisterConversationMRs(ctx, projectID, issueID, mrs)
}

// repositoryForMRProject finds the registered repository a PR/MR project key
// (team/repo, github:owner/repo) belongs to.
func repositoryForMRProject(repos []domain.Repository, project string) (domain.Repository, bool) {
	for _, r := range repos {
		for _, raw := range []string{r.CloneURL, r.WebURL} {
			if info, ok := domain.ParseRepositoryURL(raw); ok && strings.EqualFold(info.Project, project) {
				return r, true
			}
		}
	}
	return domain.Repository{}, false
}

// attributeConversationUsage runs after a turn is saved. It adds the turn's
// model usage to the conversation workspace the turn worked in, and links the
// conversation to that workspace's requirement: a conversation's first turn
// is saved only when it ends, after its tools created the requirement. LOOP
// runs a conversation borrowed keep only their own usage.
func attributeConversationUsage(d *deps, s *AgentToolSession, model string, usage *domain.TokenUsage) {
	if s == nil {
		return
	}
	runID := s.conversationWorkspace()
	if runID == "" {
		return
	}
	_, runs := d.selectedSQLTaskStores()
	if runs == nil {
		return
	}
	if usage != nil {
		if err := runs.AddProjectConversationRunUsage(runID, s.ProjectID, model, *usage); err != nil {
			log.Printf("add conversation usage to workspace %s: %v", runID, err)
		}
	}
	if s.ChatSessionID == "" || s.ChatOwnerID == 0 {
		return
	}
	run, ok := runs.RunState(runID)
	if !ok || !run.IsWorkspace() || run.ExecutionContext.ProjectID != s.ProjectID || strings.TrimSpace(run.ExecutionContext.IssueID) == "" {
		return
	}
	if issue, found := d.issueStorage().Issue(run.ExecutionContext.IssueID); !found || issue.ProjectID != s.ProjectID {
		return
	}
	history := d.historyStorage()
	if conv, ok := history.AssistantSession(s.ChatOwnerID, s.ChatSessionID); !ok || conv.IssueID != "" {
		return
	}
	if _, err := history.LinkAssistantSessionIssue(s.ChatOwnerID, s.ChatSessionID, s.ProjectID, run.ExecutionContext.IssueID); err != nil {
		log.Printf("link conversation %s to its requirement %s: %v", s.ChatSessionID, run.ExecutionContext.IssueID, err)
	}
}
