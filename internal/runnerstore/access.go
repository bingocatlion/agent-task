// SPDX-License-Identifier: GPL-3.0-only

package runnerstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

var (
	ErrShareForbidden    = errors.New("只有机器绑定人可以管理共享项目")
	ErrProjectDenied     = errors.New("执行机器未向该项目共享，或你没有该项目的执行权限")
	ErrPersonalSelection = errors.New("只能选择自己绑定的执行机器")
)

// ProjectExecutionAccess is the explicit Runner selection and project sharing
// contract. Default preferences are a separate capability.
type ProjectExecutionAccess interface {
	Runner(id string) (domain.Runner, bool)
	Runners() []domain.Runner
	RunnersForUser(userID int64, projectID string) []RunnerProjectView
	CanUseRunner(runner domain.Runner, projectID string, userID int64) bool
	CanUseConversationRunner(runner domain.Runner, projectID string, userID int64) bool
	SetRunnerSharedProjects(id string, userID int64, projectIDs []string) error
	ProjectWritableBy(projectID string, userID int64) bool
}

// DispatchTargetReader returns a Runner and its state from the same snapshot
// that authorized project use. Admission must still fence current authority.
type DispatchTargetReader interface {
	RunnerForDispatch(ctx context.Context, id, projectID string, userID int64) (domain.Runner, bool)
}

// Preferences stores an account's default selections. Choosing a Runner
// always requires current eligibility.
type Preferences interface {
	ResolveRunnerDefaults(userID int64, projectID string) RunnerDefaults
	ResolveConversationRunnerDefaults(userID int64, projectID string) RunnerDefaults
	SelectRunnerPreference(userID int64, projectID, runnerID, mode string, now time.Time) error
}

// TeamAccess adds desktop service provisioning to the Runner access contracts.
type TeamAccess interface {
	ProjectExecutionAccess
	Preferences
	GrantDesktopRunner(projectID, runnerID string, ownerID, serviceID int64) error
}

type RunnerProjectView struct {
	domain.Runner
	CanUseInProject      bool               `json:"canUseInProject,omitempty"`
	CanUseInConversation bool               `json:"canUseInConversation"`
	SupportsConversation bool               `json:"supportsConversation"`
	Load                 *domain.RunnerLoad `json:"load,omitempty"`
}

type RunnerDefaults struct {
	Runner            domain.Runner
	PersonalRunnerID  string
	ProjectRunnerID   string
	ProjectRunnerMode string
}

func CanonicalProjectIDs(ids []string) []string {
	ids = slices.Clone(ids)
	for i, id := range ids {
		ids[i] = strings.TrimSpace(id)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func WritableProject(project domain.Project, projectID string, userID int64) bool {
	return project.ID == projectID && project.ArchivedAt == nil && project.HasWritableMember(userID)
}

func SharedByWritableOwner(runner domain.Runner, project domain.Project) bool {
	return runner.SharedWithProject(project.ID) && project.HasWritableMember(runner.OwnerUserID)
}

func CanUseInConversation(projectID string, owned, shared, writable bool) bool {
	return shared || (owned && (projectID == "" || writable))
}

func ValidatePreferenceTarget(projectID, runnerID, mode string) error {
	if mode != "" && (projectID == "" || runnerID != "" ||
		(mode != domain.RunnerSelectionModeAuto && mode != domain.RunnerSelectionModePlatform)) {
		return apperr.New(apperr.Invalid, "无效的项目执行模式")
	}
	return nil
}

func ValidateSelectableRunner(runner domain.Runner) error {
	if reason := runner.DefaultSelectionBlocker(); reason != "" {
		return apperr.New(apperr.Conflict, reason)
	}
	return nil
}
