package analyticsreport

import (
	"time"

	"agentflow/internal/domain"
)

type businessMergeLatency struct {
	mergedAt         time.Time
	completedAt      time.Time
	duration         int64
	missing          bool
	beforeCompletion bool
}

// completionForMR chooses the latest observed success before merge. A flow
// which auto-merges before it finishes is classified separately, never clamped
// to zero. Later retries of the same Run cannot move an earlier merge cohort.
func completionForMR(events []domain.RunEvent, mergedAt time.Time) time.Time {
	var before, after time.Time
	for _, event := range events {
		if event.Type != "run.succeeded" || event.Timestamp.IsZero() {
			continue
		}
		at := event.Timestamp
		if !at.After(mergedAt) && at.After(before) {
			before = at
		}
		if at.After(mergedAt) && (after.IsZero() || at.Before(after)) {
			after = at
		}
	}
	if !before.IsZero() {
		return before
	}
	return after
}

// Each merged MR is one sample. Repositories in the same requirement may
// merge on different days, or while another MR is still open.
func businessCompletionToMerge(item businessIssueTiming, refs map[string][]domain.DeliveryMR, states map[domain.MRDeliveryKey]domain.MRDeliveryState, events map[string][]domain.RunEvent, filter domain.AnalyticsFilter) []businessMergeLatency {
	out := []businessMergeLatency{}
	for key, state := range states {
		if state.IssueID != item.issue.ID || state.MergedAt.IsZero() || !businessTimeInWindow(state.MergedAt, filter) {
			continue
		}
		var completed time.Time
		unknown := false
		for _, run := range item.runs {
			if run.ExecutionContext.ParentRunID != "" || run.CreatedAt.After(state.MergedAt) {
				continue
			}
			matched := false
			for _, mr := range refs[run.ID] {
				if mr.Project == key.Project && mr.IID == key.IID {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
			at := completionForMR(events[run.ID], state.MergedAt)
			if at.IsZero() || at.Before(run.CreatedAt) {
				unknown = unknown || run.Status == "succeeded"
				continue
			}
			if at.After(completed) {
				completed = at
			}
		}
		latency := businessMergeLatency{mergedAt: state.MergedAt, completedAt: completed, missing: unknown || completed.IsZero()}
		if !latency.missing {
			latency.beforeCompletion = state.MergedAt.Before(completed)
			if !latency.beforeCompletion {
				latency.duration = state.MergedAt.Sub(completed).Milliseconds()
			}
		}
		out = append(out, latency)
	}
	return out
}
