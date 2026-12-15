// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
)

const PlatformAdmissionBucketKey = "platform"

func RunnerAdmissionBucketKey(id string) string {
	return "runner:" + strings.TrimSpace(id)
}

type AutoAssignPlan struct {
	ExecutionContext domain.TelemetryContext
	ExecutorDefaults map[string]domain.AssistantDefaults
	EventMessage     string
}

// AutoAssignEvaluator checks compatibility without holding admission locks.
// A nil runner denotes the platform bucket.
type AutoAssignEvaluator struct {
	EvaluateAutoRun       func(run domain.Run, targetBucket string, runner *domain.Runner) (AutoAssignPlan, bool)
	CheckAutoRunReachable func(run domain.Run, now time.Time) (failReason string)
	OnAutoRunFailed       func(runID string)
}

var ErrFlexibleAdmissionUnavailable = errors.New("flexible run admission is unavailable on the selected execution backend")

// FixedQueueChanges contains committed transitions, including heads that
// settled without starting because their authorization was revoked.
type FixedQueueChanges struct {
	Promoted []string
	Settled  []string
}

// FixedAdmission belongs to the same lifecycle that reserves fixed slots.
// It never evaluates a flexible Runner plan.
type FixedAdmission interface {
	PromoteFixedQueuedRuns(context.Context) (FixedQueueChanges, error)
	ReleaseCleanedRunAdmission(runID, eventMessage string) (bool, error)
}

// ProjectAutoPlanner checks provider, credentials and sandbox compatibility for
// the supplied registered Runner. It runs outside MongoDB reservation locks.
// A plan may propose executor defaults and an event message. The store owns
// the automatic binding's project, actor, lease and machine scope.
type ProjectAutoPlanner func(run domain.Run, runner domain.Runner) (AutoAssignPlan, bool)

type ProjectAutoAdmission interface {
	FixedAdmission
	PromoteExecutionQueuedRuns(context.Context, ProjectAutoPlanner) (FixedQueueChanges, error)
}

// PlatformRunnerSettings belongs to the same backend as the platform
// admission bucket. Pool runners share its sandbox policy.
type PlatformRunnerSettings interface {
	PlatformRunnerRunLimit() int
	SetPlatformRunnerRunLimit(limit int, actorUserID int64) error
	PlatformRunnerPrivilegedSandbox(context.Context) (bool, error)
	SetPlatformRunnerPrivilegedSandbox(ctx context.Context, allowed bool, actorUserID int64) error
	RunnerPrivilegedSandbox(context.Context, domain.Runner) (bool, error)
}

// Admission owns the slot reservation and FIFO transitions for both fixed
// and flexible execution targets. Load snapshots and preflight are hints.
// Only the committed write reserves a slot or changes the queue.
type Admission interface {
	PlatformRunnerSettings() PlatformRunnerSettings
	LoadSnapshots(runnerIDs []string) (map[string]domain.RunnerLoad, error)
	RunnerLoadSnapshots(ids []string) (map[string]domain.RunnerLoad, error)
	RunWouldQueueOnAdmission(run domain.Run) (bool, error)
	TryAdmitRunOnCandidate(run domain.Run, key string) (bool, error)
	EnqueueProjectAutoRun(run domain.Run) error
	PromoteQueuedRunsWithAuto(evaluator *AutoAssignEvaluator) ([]string, error)
	ReleaseCleanedRunAdmission(runID, eventMessage string) (bool, error)
	ReleaseIdleBorrowedSOPAdmission(runID string, revision int, now time.Time) (bool, error)
}
