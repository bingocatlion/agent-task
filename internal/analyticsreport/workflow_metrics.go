// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"cmp"
	"slices"
	"sort"
	"time"

	"agentflow/internal/domain"
)

// WorkflowAccumulator retains only aggregate state and the five newest samples
// per workflow. Shards may arrive in any order, including equal timestamps.
type WorkflowAccumulator struct {
	now  time.Time
	rows map[string]*workflowRow
}

type workflowRow struct {
	metrics       domain.WorkflowMetrics
	def           domain.WorkflowDefinition
	duration      int64
	nodeDurations map[string]int64
}

func NewWorkflowAccumulator(defs []domain.WorkflowDefinition, now time.Time) *WorkflowAccumulator {
	a := &WorkflowAccumulator{now: now, rows: make(map[string]*workflowRow, len(defs))}
	for _, def := range defs {
		a.row(def.ID).def = def
	}
	return a
}

func (a *WorkflowAccumulator) row(id string) *workflowRow {
	if row := a.rows[id]; row != nil {
		return row
	}
	row := &workflowRow{metrics: domain.WorkflowMetrics{WorkflowID: id}, nodeDurations: map[string]int64{}}
	a.rows[id] = row
	return row
}

func (a *WorkflowAccumulator) Add(run domain.Run) {
	row := a.row(run.WorkflowID)
	m := &row.metrics
	m.TotalRuns++
	m.TotalTokens += run.Usage.TotalTokens
	m.TotalToolCalls += run.ToolCalls
	m.TotalArtifacts += RunArtifactCount(run)
	switch run.Status {
	case "running":
		// 超过 4 分钟没有任何进度的 running 视为中断残留，不计入「进行中」。
		if run.UpdatedAt.IsZero() || a.now.Sub(run.UpdatedAt) > 4*time.Minute {
			break
		}
		m.ActiveRuns++
	case "waiting":
		m.WaitingRuns++
	case "succeeded":
		m.SucceededRuns++
	case "failed":
		m.FailedRuns++
	case "cancelled":
		m.CancelledRuns++
	}
	reworks := 0
	for _, node := range run.Nodes {
		reworks += node.ReworkCount
	}
	if reworks > 0 {
		m.ReworkedRuns++
	}
	duration := RunDuration(run, a.now)
	if duration > 0 && (run.Status == "succeeded" || run.Status == "failed") {
		row.duration += duration
	}
	sample := domain.RunSummary{ID: run.ID, Status: run.Status, CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, DurationMs: duration, ReworkCount: reworks, TotalTokens: run.Usage.TotalTokens, ToolCalls: run.ToolCalls, Artifacts: RunArtifactCount(run)}
	pos, _ := slices.BinarySearchFunc(m.RecentRuns, sample, func(x, y domain.RunSummary) int {
		return cmp.Or(y.CreatedAt.Compare(x.CreatedAt), cmp.Compare(y.ID, x.ID))
	})
	if pos < 5 {
		if len(m.RecentRuns) == 5 {
			m.RecentRuns = m.RecentRuns[:4]
		}
		m.RecentRuns = slices.Insert(m.RecentRuns, pos, sample)
	}
	if pos == 0 {
		created := run.CreatedAt
		m.LastRunAt, m.LastRunStatus = &created, run.Status
	}
	accumulateNodeMetrics(m, run, row.def, row.nodeDurations)
}

func (a *WorkflowAccumulator) Metrics() []domain.WorkflowMetrics {
	out := make([]domain.WorkflowMetrics, 0, len(a.rows))
	for _, row := range a.rows {
		m := &row.metrics
		terminal := m.SucceededRuns + m.FailedRuns
		if m.TotalRuns > 0 {
			m.ClosureRate = float64(m.SucceededRuns) * 100 / float64(m.TotalRuns)
			m.ReworkRate = float64(m.ReworkedRuns) * 100 / float64(m.TotalRuns)
		}
		if terminal > 0 {
			m.SuccessRate = float64(m.SucceededRuns) * 100 / float64(terminal)
			m.AverageDuration = row.duration / int64(terminal)
		}
		for i := range m.NodeMetrics {
			nm := &m.NodeMetrics[i]
			completed := nm.Succeeded + nm.Failed
			if completed > 0 {
				nm.SuccessRate = float64(nm.Succeeded) * 100 / float64(completed)
				nm.AverageDuration = row.nodeDurations[nm.NodeID] / int64(completed)
			}
		}
		slices.SortFunc(m.NodeMetrics, func(x, y domain.WorkflowNodeMetric) int { return cmp.Compare(x.NodeID, y.NodeID) })
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool {
		var left, right time.Time
		if out[i].LastRunAt != nil {
			left = *out[i].LastRunAt
		}
		if out[j].LastRunAt != nil {
			right = *out[j].LastRunAt
		}
		if left.Equal(right) {
			return out[i].WorkflowID < out[j].WorkflowID
		}
		return left.After(right)
	})
	return out
}

// accumulateNodeMetrics folds one run's node results into m.NodeMetrics,
// appending a metric (named from def, falling back to the node ID) for nodes
// not seen before, and adds finished node durations to durations by node ID.
func accumulateNodeMetrics(m *domain.WorkflowMetrics, run domain.Run, def domain.WorkflowDefinition, durations map[string]int64) {
	index := map[string]int{}
	for i := range m.NodeMetrics {
		index[m.NodeMetrics[i].NodeID] = i + 1
	}
	for nodeID, node := range run.Nodes {
		pos := index[nodeID] - 1
		if pos < 0 {
			name := nodeID
			for _, definition := range def.Nodes {
				if definition.ID == nodeID {
					name = definition.Name
				}
			}
			m.NodeMetrics = append(m.NodeMetrics, domain.WorkflowNodeMetric{NodeID: nodeID, Name: name})
			pos = len(m.NodeMetrics) - 1
		}
		nm := &m.NodeMetrics[pos]
		if node.Attempt > 0 {
			nm.Executions += node.Attempt
		}
		switch node.Status {
		case "succeeded":
			nm.Succeeded++
		case "failed":
			nm.Failed++
		case "waiting_approval":
			nm.Waiting++
		}
		nm.Reworks += node.ReworkCount
		if !node.StartedAt.IsZero() && !node.FinishedAt.IsZero() {
			durations[nodeID] += node.FinishedAt.Sub(node.StartedAt).Milliseconds()
		}
	}
}

func RunArtifactCount(run domain.Run) int {
	if run.ArtifactCount > 0 {
		return run.ArtifactCount
	}
	return len(run.Artifacts)
}

func RunDuration(run domain.Run, now time.Time) int64 {
	end := RunEndedAt(run, now)
	if run.CreatedAt.IsZero() || end.Before(run.CreatedAt) {
		return 0
	}
	return end.Sub(run.CreatedAt).Milliseconds()
}
