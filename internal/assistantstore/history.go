// SPDX-License-Identifier: GPL-3.0-only

package assistantstore

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrSessionNotFound          = errors.New("会话不存在")
	ErrSessionTitleLocked       = errors.New("共享流程运行会话不能重命名")
	ErrSessionProjectChanged    = errors.New("会话项目已变更，请重新打开会话")
	ErrExecutionLocked          = errors.New("会话执行机器已固定，不能更换；请新建对话")
	ErrPersonalWorkspaceProject = errors.New("此会话已有个人工作区，请在项目中新建对话")
	ErrReplyNotFound            = errors.New("对话不存在或还没有回复")
)

// HistoryReader reads stored conversations. The caller authorizes the actor
// before exposing any owner-scoped transcript or cross-user result.
type HistoryReader interface {
	AssistantSession(ownerID int64, id string) (domain.AssistantSession, bool)
	AssistantSessionRecent(ownerID int64, id string, limit int) (domain.AssistantSession, int, bool)
	AssistantSessionMetadata(id string) (domain.AssistantSession, bool)
	SharedAssistantSession(id string) (domain.AssistantSession, bool)
	ProjectAssistantSession(id string) (domain.AssistantSession, bool)
	ListAssistantSessions(ownerID int64) []domain.AssistantSession
	ListCrossUserAssistantSessions(excludeOwnerID int64) (shared, project []domain.AssistantSession)
	AssistantSessionMessageCounts(ids []string) map[string]int
}

// History owns conversation records and their transcripts. A generation
// publishes a reply through Generations, which fences against its running lease.
type History interface {
	HistoryReader
	ExistingAssistantSessionIDs(ids []string) map[string]bool
	AssistantAttachmentsInUse(ids []string) (map[string]bool, error)
	SetAssistantSessionIssue(ownerID int64, id, issueID string, expected time.Time) (domain.AssistantSession, error)
	SetAssistantSessionSandbox(ownerID int64, id, sandboxID string) error
	SetAssistantSessionProjectCredentials(ownerID int64, id, projectID string, ids []string) error
	EnsureRunAssistantSession(runID, projectID, title string, ownerID int64, execution ...domain.AssistantExecutionTarget) (domain.AssistantSession, error)
	PutAssistantSession(ownerID int64, session domain.AssistantSession) error
	PutAssistantSessionIfUnchanged(ownerID int64, next, expected domain.AssistantSession) error
	PutSharedAssistantReceipt(ownerID int64, next, expected domain.AssistantSession) error
	CreateAssistantSessionBranch(source, branch domain.AssistantSession) error
	ReplaceAssistantTurn(source domain.AssistantSession, index int, edited domain.AssistantMessage, target ...domain.AssistantSession) error
	SetAssistantSessionTitle(ownerID int64, id, projectID, title string) error
	SetAssistantSessionGeneratedTitle(ownerID int64, id, title string) error
	SetAssistantSessionArchived(ownerID int64, id string, archived bool) error
	LinkAssistantSessionIssue(ownerID int64, id, projectID, issueID string) (bool, error)
	SetAssistantSessionKnowledge(ownerID int64, id string, refs []domain.KnowledgeRef) error
	SetAssistantSessionMedia(ownerID int64, id string, expected time.Time, messages []domain.AssistantMessage) (bool, error)
	SetAssistantSessionWorkspaceRun(ownerID int64, id, projectID, runID string, own bool) error
	RollbackAssistantSessionWorkspaceRun(ownerID int64, id, projectID, failedRunID, previousRunID string, discardFailedRun bool) (string, error)
	SetAssistantRuntimeMode(ownerID int64, id, projectID, mode string, generationID ...string) error
	MarkAssistantSessionRead(readerID, ownerID int64, id, generationID string) (bool, error)
	DeleteAssistantSession(ownerID int64, id string) error
}

// HistoryMaintenance reads the same conversation catalog that cleanup mutates.
type HistoryMaintenance interface {
	ListAssistantSessionsBySource(source string) []domain.AssistantSession
	ListAssistantSessionsByTask(source, taskID string) []domain.AssistantSession
	AssistantSessionIDs() ([]string, error)
}

// RunAssistantSessionID is the stable ID for a LOOP run's root conversation.
func RunAssistantSessionID(runID string) string {
	sum := sha256.Sum256([]byte(runID))
	return fmt.Sprintf("sop-%x", sum[:20])
}

// ProjectSharedAssistantSession identifies conversations shared with project
// members. Run sessions use their own rules. Legacy per-user run discussions
// and conversations about an author's unsaved design stay private.
func ProjectSharedAssistantSession(s domain.AssistantSession) bool {
	return !s.Shared && s.RunID == "" && strings.TrimSpace(s.ProjectID) != "" && !strings.HasPrefix(s.ID, "sop-") && s.Source != domain.AssistantSourceSOPDesigner
}
