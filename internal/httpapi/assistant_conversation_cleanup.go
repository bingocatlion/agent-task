package httpapi

import (
	"log"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

// deleteConversation deletes a conversation together with what it left
// behind: the workspaces it opened and the requirements it created but never
// handed in. Manual deletion, scheduled cleanup and replaced scheduled runs
// all go through here so they settle a conversation the same way.
func (h *assistantHandlers) deleteConversation(userID int64, id string) error {
	conv, found := h.historyStorage().AssistantSession(userID, id)
	if err := deleteAssistantConversation(h.historyStorage(), userID, id); err != nil {
		return err
	}
	if found {
		h.settleDeletedConversation(conv)
		h.queueConversationAttachments(conv)
	}
	return nil
}

// settleDeletedConversation handles every requirement a deleted conversation
// worked on, one requirement at a time because a conversation may work on
// several:
//
//   - handed in: the requirement stays, and
//     its workspaces only end so their sandboxes are reclaimed. The workspace
//     records carry the conversation's usage and delivery for analytics; they
//     have no nodes and are not listed anywhere.
//   - not handed in: its workspaces are deleted like before, and when this
//     conversation created the requirement and it was never dispatched to an
//     LOOP the requirement is deleted as well.
//
// Requirements created elsewhere (TAPD, the requirement list, a dispatched
// LOOP) are never deleted here.
func (h *assistantHandlers) settleDeletedConversation(conv domain.AssistantSession) {
	_, runs := h.selectedSQLTaskStores()
	if runs == nil {
		return
	}
	issuesRepo := h.issueStorage().(*repo.IssuesRepo)
	workspaces := map[string][]string{}
	issues := []string{}
	track := func(issueID string) {
		if _, ok := workspaces[issueID]; !ok {
			workspaces[issueID] = nil
			issues = append(issues, issueID)
		}
	}
	if h.engine.UsesRelationalRunLifecycle(runs) {
		for _, runID := range ownWorkspaceRunIDs(conv) {
			run, ok := runs.RunState(runID)
			if !ok || !ownsConversationCleanupRun(conv, runID, run) {
				continue
			}
			issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
			if issueID == "" {
				h.discardConversationWorkspace(runs, conv, runID)
				continue
			}
			track(issueID)
			workspaces[issueID] = append(workspaces[issueID], runID)
		}
	}
	if issueID := strings.TrimSpace(conv.IssueID); issueID != "" {
		track(issueID)
	}
	for _, issueID := range issues {
		issue, ok := issuesRepo.Issue(issueID)
		if ok && (issue.ID != issueID || issue.ProjectID != conv.ProjectID) {
			continue
		}
		if ok && issue.ConversationDeliveryCommitted() {
			for _, runID := range workspaces[issueID] {
				h.endConversationWorkspace(runs, conv, runID)
			}
			continue
		}
		for _, runID := range workspaces[issueID] {
			h.discardConversationWorkspace(runs, conv, runID)
		}
		if ok && issue.ConversationSessionID == conv.ID {
			if err := issuesRepo.DeleteConversationDraft(issue.ID, conv.ProjectID, conv.ID); err != nil {
				log.Printf("keep requirement %s of a deleted conversation: %v", issue.ID, err)
			}
		}
	}
}

func ownsConversationCleanupRun(conv domain.AssistantSession, runID string, run domain.Run) bool {
	return runID != "" && run.ID == runID && run.IsWorkspace() && run.ExecutionContext.ProjectID == conv.ProjectID &&
		(!run.IsPersonalWorkspace() || conv.UserID > 0 && run.ExecutionContext.ResponsibleUserID == conv.UserID)
}

// endConversationWorkspace ends a workspace a deleted conversation opened,
// which reclaims its sandbox, and keeps the record. Something still running in
// it, or a paused or queued run, is left for the run page instead of being cut
// off; it reports whether the workspace has ended.
func (h *assistantHandlers) endConversationWorkspace(runs *repo.RunsRepo, conv domain.AssistantSession, runID string) bool {
	run, ok := runs.RunState(runID)
	if !ok || !ownsConversationCleanupRun(conv, runID, run) || run.PauseRequested {
		return false
	}
	if inUse, err := runs.HasWorkspaceSOPRuns(runID); err != nil || inUse {
		return false
	}
	if domain.TerminalRunStatus(run.Status) {
		return true
	}
	busy := run.Status != "waiting"
	for _, node := range run.Nodes {
		busy = busy || node != nil && (node.Status == "running" || node.Status == "waiting_approval")
	}
	if busy {
		log.Printf("keep workspace run=%s of a deleted conversation: it is %s or has work in progress", runID, run.Status)
		return false
	}
	if err := h.engine.Cancel(runID); err != nil {
		log.Printf("end workspace run=%s of a deleted conversation: %v", runID, err)
		return false
	}
	return true
}

// discardConversationWorkspace ends a workspace a deleted conversation opened
// and deletes its record. Only that conversation could reach it (forks do not
// inherit it), and a workspace run has no nodes, so its record would only be
// an empty page.
func (h *assistantHandlers) discardConversationWorkspace(runs *repo.RunsRepo, conv domain.AssistantSession, runID string) {
	if !h.endConversationWorkspace(runs, conv, runID) {
		return
	}
	if err := h.engine.DeleteRun(runID); err != nil {
		log.Printf("delete workspace run=%s of a deleted conversation: %v", runID, err)
	}
}
