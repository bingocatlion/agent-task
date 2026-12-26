// SPDX-License-Identifier: GPL-3.0-only
package issuestore

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

var (
	ErrIssueNotFound      = errors.New("issue not found")
	ErrIssueBusy          = errors.New("需求正在澄清或执行 LOOP，请先停止后再删除")
	ErrIssueSucceeded     = errors.New("需求已有成功运行记录，不允许删除")
	ErrIssueForceRequired = errors.New("需求已有执行记录或已完成，请确认强制删除")
	ErrIssueCloseBusy     = errors.New("需求正在澄清或执行 LOOP，请先停止后再关闭")
	ErrImageNotFound      = errors.New("未找到需求图片")
	ErrIssueScopeChanged  = errors.New("需求归属已变化，请刷新后重试")
	ErrIssueEditStale     = errors.New("需求已有更新，请刷新后重试")
	ErrIssueEditForbidden = errors.New("只有项目成员、项目 Owner 或平台管理员可以修改该项目的内容")
)

const (
	MaxIssueImages      = 8
	MaxIssueImageBytes  = 10 << 20
	MaxIssueImagesBytes = 20 << 20
)

type DeletionMode int

const (
	DeleteNormal DeletionMode = iota
	DeleteForce
	// DeleteUnsuccessful is used by conservative automatic cleanup.
	DeleteUnsuccessful
)

// DeletionBlock explains which active work prevents deleting or closing an issue.
type DeletionBlock struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
	RunID  string `json:"runId,omitempty"`
	TaskID string `json:"taskId,omitempty"`
}

type DeletionState struct {
	Block         *DeletionBlock
	ForceRequired bool
}

func (s DeletionState) RequiresForce() bool {
	return s.Block == nil && s.ForceRequired
}

type Image struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	MediaType string `json:"-"`
	Data      []byte `json:"-"`
}

// ContentStore maintains issue records, comments, and image attachments.
type ContentStore interface {
	ProjectReader
	Issues() []domain.Issue
	Issue(id string) (domain.Issue, bool)
	PutIssue(issue domain.Issue) error
	// PatchIssue may retry patch after a storage conflict. The callback should
	// only change the supplied issue.
	PatchIssue(id string, patch func(*domain.Issue) error) (domain.Issue, error)
	ResponsibleUser(issue domain.Issue) (domain.User, error)
	CreateIssueWithImages(issue domain.Issue, images []Image) error
	IssueImages(id string) ([]Image, error)
	IssueImage(issueID, imageID string) (Image, error)
	Comments(id string) []domain.IssueComment
	PutComment(comment domain.IssueComment) error
}

// WorkflowBindingReader reports open requirements that still reference a workflow.
type WorkflowBindingReader interface {
	OpenWorkflowIssueIDs(ctx context.Context, workflowID string) ([]string, error)
}

// ProjectScopedLister finds only the supplied project candidates before
// verifying their current issue scope. Nil projects selects the whole
// catalog, and an empty string in the set selects projectless issues.
type ProjectScopedLister interface {
	ListIssuesForProjects(ctx context.Context, projects []string) ([]domain.Issue, error)
}

// ScopedContentStore fences an authorization snapshot against a concurrent
// move of an issue to another project.
type ScopedContentStore interface {
	IssueContentForScope(ctx context.Context, issueID, projectID string) ([]Image, []domain.IssueComment, error)
	IssueImageForScope(ctx context.Context, issueID, projectID, imageID string) (Image, error)
	PutCommentForScope(ctx context.Context, comment domain.IssueComment, projectID string) error
	PutIssueForScope(ctx context.Context, issue domain.Issue, projectID string, exists bool) error
}

// VersionedEditor fences an authorized edit against the exact issue snapshot.
// WriterID is zero for an edit already authorized as unrestricted by the API.
type VersionedEditor interface {
	IssueForEdit(ctx context.Context, id string) (domain.Issue, string, error)
	PutIssueAtVersion(ctx context.Context, issue domain.Issue, sourceProject, version string, writerID int64) error
}

// ProjectDispatchReserver compares the authorized Issue project under the
// same lock that accepts a first-run reservation.
type ProjectDispatchReserver interface {
	ReserveIssueDispatchForProject(task domain.Task, projectID string) (domain.Task, bool, error)
}

// Lifecycle manages task reservations and issue changes that depend on
// execution history.
type Lifecycle interface {
	CloseIssue(id string) (domain.Issue, error)
	IssueHasTask(id string) bool
	IssueHasTaskForWorkflow(id, workflowID string) bool
	ReserveIssueDispatch(task domain.Task) (domain.Task, bool, error)
	IssueDeletionStates(issues []domain.Issue) (map[string]DeletionState, error)
	IssueDeletionRuns(id string, mode DeletionMode) ([]string, error)
	DeleteIssueAfterRunCleanup(id string, mode DeletionMode) error
}

type Store interface {
	ContentStore
	Lifecycle
}
