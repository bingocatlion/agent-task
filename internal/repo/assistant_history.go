// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
)

var _ assistantstore.History = (*AssistantRepo)(nil)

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
