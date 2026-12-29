// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
)

var _ assistantstore.Workbench = (*AssistantRepo)(nil)

// AssistantWorkbenchStorage exposes the fully wired assistant repository for
// this account adapter's database.
func (r *UsersRepo) AssistantWorkbenchStorage() assistantstore.Workbench {
	if r == nil || r.assistant == nil {
		return nil
	}
	return r.assistant
}

var (
	ErrAssistantSessionNotFound          = assistantstore.ErrSessionNotFound
	ErrAssistantSessionTitleLocked       = assistantstore.ErrSessionTitleLocked
	ErrAssistantSessionProjectChanged    = assistantstore.ErrSessionProjectChanged
	ErrAssistantExecutionLocked          = assistantstore.ErrExecutionLocked
	ErrAssistantPersonalWorkspaceProject = assistantstore.ErrPersonalWorkspaceProject
	ErrAssistantReplyNotFound            = assistantstore.ErrReplyNotFound
)

func RunAssistantSessionID(runID string) string {
	return assistantstore.RunAssistantSessionID(runID)
}

func ProjectSharedAssistantSession(session domain.AssistantSession) bool {
	return assistantstore.ProjectSharedAssistantSession(session)
}
