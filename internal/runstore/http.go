// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

// HTTPStore supplies one authoritative store for dispatch receipts, run
// permissions, and the views that a client uses to review a dispatched run.
type HTTPStore interface {
	AccessReader
	DispatchRegistry
	Timeline
	Artifacts
	RunDetailsReader
	RunWithNodes(id string) (domain.Run, error)
}

// RunDetailsReader keeps run detail and wait views independent of timeline
// queries, artifact reads and dispatch reconciliation.
type RunDetailsReader interface {
	RunWaitReader
	RunView(id string) (domain.Run, bool)
}

// ContextRunDetailsReader distinguishes confirmed absence from a failed
// detail read and allows the HTTP request to cancel the storage work.
type ContextRunDetailsReader interface {
	RunViewContext(ctx context.Context, id string) (domain.Run, bool, error)
}

// RunSnapshotReader loads the durable state, events, and artifacts used by
// replay validation. An absent run has an empty ID and no error.
type RunSnapshotReader interface {
	ReadRunSnapshot(id string) (domain.Run, error)
}

// RunSummaryReader supplies list-safe execution summaries in newest-first
// order, with the requested project and responsible-user filters applied.
type RunSummaryReader interface {
	RunSummariesFor(filter domain.AnalyticsFilter, issueID string) ([]domain.Run, error)
}

// IssueHistoryReader reads the runs for an already-authorized issue scope.
// The supplied project is the fallback only for legacy runs without a project
// stamp. Progress views can request the frozen workflow graphs.
type IssueHistoryReader interface {
	IssueHistoryRuns(ctx context.Context, issueID, projectID string, includeWorkflowGraphs bool) ([]domain.Run, error)
}

// WorkflowMetricsReader scopes run samples before computing totals and recent
// runs. A nil ProjectIDs permits all projects, an empty slice permits none.
type WorkflowMetricsReader interface {
	WorkflowMetricsForFilter(filter domain.AnalyticsFilter) ([]domain.WorkflowMetrics, error)
}

// FixedWorkflowMetricsReader aggregates project-scoped execution history with
// the same catalog snapshot the caller uses to filter workflow visibility.
// Only nil projects grants unrestricted access. An empty slice matches none.
type FixedWorkflowMetricsReader interface {
	FixedWorkflowMetrics(ctx context.Context, projects []string, defs []domain.WorkflowDefinition) ([]domain.WorkflowMetrics, error)
}

// ProjectArchiveRunReader projects unfinished run scopes for the ordinary
// project archive check. It includes explicitly scoped runs and legacy
// candidates whose issue scope the caller resolves through its issue store.
type ProjectArchiveRunReader interface {
	ProjectArchiveRunCandidates(projectID string) ([]domain.Run, error)
}

// RunWaitReader supplies the initial header and status polling for run waits.
type RunWaitReader interface {
	RunHeader(id string) (domain.Run, error)
	RunWorkflowProjectID(id string) (string, error)
	ReadRunStatus(ctx context.Context, id string) (status string, found bool, err error)
}

// FixedRunHeaderLister supplies project-scoped run summaries. A nil project
// list means platform-wide authority; an empty slice matches no projects.
type FixedRunHeaderLister interface {
	ListExecutionRunHeaders(ctx context.Context, projectIDs []string, responsibleID int64) ([]domain.Run, error)
}

type FixedRunnerLoadReader interface {
	FixedRunnerLoads(ctx context.Context, runnerIDs []string) (map[string]domain.RunnerLoad, error)
}

// FixedHTTPQueries supplies both read projections required by the complete
// standalone fixed execution router.
type FixedHTTPQueries interface {
	FixedRunHeaderLister
	FixedRunnerLoadReader
}

// EvolutionReplayUsage counts only the project's replay runs created at or
// after since, falling back to node usage if the run has no usage total.
type EvolutionReplayUsage interface {
	EvolutionReplayTokensSince(projectID string, since time.Time) (int64, error)
}
