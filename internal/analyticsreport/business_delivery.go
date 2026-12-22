package analyticsreport

import (
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
)

type businessDeliveryAccumulator struct {
	metrics        domain.BusinessDeliveryMetrics
	cycles         []int64
	executions     []int64
	mergeLatencies []int64
}

func (a *businessDeliveryAccumulator) complete(at time.Time, estimated bool, cycle, execution *int64, tokens int64) {
	a.metrics.CompletedIssues++
	if estimated {
		a.metrics.EstimatedCompletionIssues++
	}
	a.metrics.CompletedTokens += tokens
	if a.metrics.LatestCompletedAt == nil || at.After(*a.metrics.LatestCompletedAt) {
		value := at
		a.metrics.LatestCompletedAt = &value
	}
	if cycle != nil {
		a.cycles = append(a.cycles, *cycle)
	}
	if execution != nil {
		a.executions = append(a.executions, *execution)
	}
}

func (a *businessDeliveryAccumulator) result() domain.BusinessDeliveryMetrics {
	if a == nil {
		return domain.BusinessDeliveryMetrics{}
	}
	out := a.metrics
	out.CycleSamples = len(a.cycles)
	if out.CycleSamples > 0 {
		var total int64
		for _, value := range a.cycles {
			total += value
		}
		out.AverageCycleDurationMs = total / int64(out.CycleSamples)
		out.P50CycleDurationMs = Percentile(a.cycles, 50)
		out.P95CycleDurationMs = Percentile(a.cycles, 95)
	}
	if out.CompletedIssues > 0 {
		out.AverageTokensPerCompletedIssue = out.CompletedTokens / int64(out.CompletedIssues)
	}
	out.ExecutionSamples = len(a.executions)
	out.CompletionToMergeSamples = len(a.mergeLatencies)
	if len(a.mergeLatencies) > 0 {
		var total int64
		for _, value := range a.mergeLatencies {
			total += value
		}
		out.AverageCompletionToMergeMs = total / int64(len(a.mergeLatencies))
	}
	if out.ExecutionSamples > 0 {
		var total int64
		for _, value := range a.executions {
			total += value
		}
		out.AverageExecutionDurationMs = total / int64(out.ExecutionSamples)
	}
	return out
}

type businessIssueTiming struct {
	issue  domain.Issue
	start  time.Time
	latest domain.Run
	runs   []domain.Run
}

// businessIssueCompletion never uses UpdatedAt or DeliveryUpdatedAt: both can
// move on edits / MR polling. The last successful top-level Run is an explicitly
// estimated fallback for older completed issues, never for open or failed work.
func businessIssueCompletion(item businessIssueTiming) (time.Time, bool) {
	if !item.issue.Completed() {
		return time.Time{}, false
	}
	if !item.issue.CompletedAt.IsZero() {
		return item.issue.CompletedAt, false
	}
	var completedAt, reopenedAt time.Time
	for _, op := range item.issue.Operations {
		switch op.Action {
		case "complete", "close":
			if op.At.After(completedAt) {
				completedAt = op.At
			}
		case "reopen":
			if op.At.After(reopenedAt) {
				reopenedAt = op.At
			}
		}
	}
	if !completedAt.IsZero() && !completedAt.Before(reopenedAt) {
		return completedAt, false
	}
	run := item.latest
	if run.ID == "" || run.Status != "succeeded" || run.CreatedAt.IsZero() || run.UpdatedAt.IsZero() {
		return time.Time{}, false
	}
	end := RunEndedAt(run, run.UpdatedAt)
	if run.Timing != nil {
		end = run.CreatedAt.Add(time.Duration(run.Timing.WallMs) * time.Millisecond)
	}
	if end.Before(run.CreatedAt) || end.Before(reopenedAt) {
		return time.Time{}, false
	}
	return end, true
}

func businessTimeInWindow(at time.Time, filter domain.AnalyticsFilter) bool {
	return !at.IsZero() && (filter.From.IsZero() || !at.Before(filter.From)) && (filter.To.IsZero() || !at.After(filter.To))
}

// businessExecutionDuration unions actual execution spans across all attempts
// and parallel Runs. LOOP wrapper nodes are replaced by their child Run evidence
// so the child's approval/queue waits do not become parent execution time.
func businessExecutionDuration(item businessIssueTiming, completedAt time.Time, events map[string][]domain.RunEvent) *int64 {
	if item.start.IsZero() || completedAt.Before(item.start) {
		return nil
	}
	eligible := map[string]bool{}
	for _, run := range item.runs {
		if !run.CreatedAt.After(completedAt) {
			eligible[run.ID] = true
		}
	}
	var intervals []domain.RunExecutionInterval
	observed := false
	for _, run := range item.runs {
		if !eligible[run.ID] {
			continue
		}
		wrappers := map[string]bool{}
		nodes := map[string]*domain.NodeRun{}
		for id, node := range run.Nodes {
			if node != nil && node.ChildRunID != "" {
				if !eligible[node.ChildRunID] {
					return nil // incomplete child timing is not zero execution
				}
				wrappers[id] = true
			} else {
				nodes[id] = node
			}
		}
		run.Nodes = nodes
		filtered := make([]domain.RunEvent, 0, len(events[run.ID]))
		hasExecutionEvents := false
		for _, event := range events[run.ID] {
			if !wrappers[event.NodeID] {
				filtered = append(filtered, event)
				if event.Type == "node.started" && event.NodeID != "" && !event.Timestamp.IsZero() {
					hasExecutionEvents = true
				}
			}
		}
		if !hasExecutionEvents {
			if len(wrappers) > 0 && len(nodes) == 0 {
				continue
			}
			// Legacy node rows retain only their last attempt and can include
			// approval waits. They cannot establish a wait-free duration.
			return nil
		}
		spans, known := domain.RunExecutionIntervals(run, filtered, completedAt)
		if !known {
			if len(wrappers) > 0 && len(nodes) == 0 {
				continue // a pure LOOP wrapper contributes only its children
			}
			return nil
		}
		observed = true
		for _, span := range spans {
			if span.StartedAt.Before(item.start) {
				span.StartedAt = item.start
			}
			if span.FinishedAt.After(completedAt) {
				span.FinishedAt = completedAt
			}
			if span.FinishedAt.After(span.StartedAt) {
				intervals = append(intervals, span)
			}
		}
	}
	if !observed {
		return nil
	}
	value := unionDuration(intervals).Milliseconds()
	return &value
}

// unionDuration returns the total length of the union of intervals: spans
// that overlap or touch are counted once. intervals is sorted in place.
func unionDuration(intervals []domain.RunExecutionInterval) time.Duration {
	sort.Slice(intervals, func(i, j int) bool { return intervals[i].StartedAt.Before(intervals[j].StartedAt) })
	var total time.Duration
	for i := 0; i < len(intervals); {
		span := intervals[i]
		i++
		for i < len(intervals) && !intervals[i].StartedAt.After(span.FinishedAt) {
			if intervals[i].FinishedAt.After(span.FinishedAt) {
				span.FinishedAt = intervals[i].FinishedAt
			}
			i++
		}
		total += span.FinishedAt.Sub(span.StartedAt)
	}
	return total
}

// DeliveryEvidence contains all attempts (including children) and their ordered
// timing events. The completion window applies to outcomes, not run creation.
// Refs maps top-level run IDs to merge requests resolved from their artifacts.
type DeliveryEvidence struct {
	Issues []domain.Issue
	Runs   []domain.Run
	Events map[string][]domain.RunEvent
	States []domain.MRDeliveryState
	Refs   map[string][]domain.DeliveryMR
}

func mergedState(mr domain.MRDeliveryState) bool {
	return mr.State == "merged" && mr.IssueID != domain.BaselinePromoteIssueID
}

type BusinessMergeClock uint8

const (
	BusinessMergeExcluded BusinessMergeClock = iota
	BusinessMergeMissingTime
	BusinessMergeInWindow
)

// ClassifyBusinessMergeClock applies the shared source-ledger merge rule to an
// already scoped Issue. Unclocked merges count separately from the window.
func ClassifyBusinessMergeClock(mr domain.MRDeliveryState, filter domain.AnalyticsFilter) BusinessMergeClock {
	if !mergedState(mr) {
		return BusinessMergeExcluded
	}
	if mr.MergedAt.IsZero() {
		return BusinessMergeMissingTime
	}
	if businessTimeInWindow(mr.MergedAt, filter) {
		return BusinessMergeInWindow
	}
	return BusinessMergeExcluded
}

// MergeCandidateRuns limits artifact reads to top-level runs for issues with
// in-window merges. Adapters must first scope their evidence to visible projects.
func (data DeliveryEvidence) MergeCandidateRuns(filter domain.AnalyticsFilter) []domain.Run {
	candidates := map[string]bool{}
	for _, mr := range data.States {
		if ClassifyBusinessMergeClock(mr, filter) == BusinessMergeInWindow {
			candidates[mr.IssueID] = true
		}
	}
	byIssue := map[string]string{}
	for _, issue := range data.Issues {
		if candidates[issue.ID] && filter.MatchesProject(issue.ProjectID) {
			byIssue[issue.ID] = issue.ProjectID
		}
	}
	var runs []domain.Run
	for _, run := range data.Runs {
		projectID, ok := byIssue[run.ExecutionContext.IssueID]
		if ok && run.ExecutionContext.ParentRunID == "" && domain.RunProjectID(run, projectID) == projectID {
			runs = append(runs, run)
		}
	}
	return runs
}

// PopulateBusinessDeliveryMetrics fills delivery metrics for the report's
// authorized projects. It ignores records outside that scope, including runs
// whose explicit project conflicts with their issue's current project.
func PopulateBusinessDeliveryMetrics(out *domain.BusinessDomainReport, filter domain.AnalyticsFilter, data DeliveryEvidence) error {
	location, err := time.LoadLocation(filter.TimeZone)
	if filter.TimeZone == "" {
		location, err = time.UTC, nil
	}
	if err != nil {
		return err
	}
	out.TimeZone = location.String()
	out.Grain = filter.Grain
	if out.Grain == "" {
		out.Grain = "day"
	}
	out.DeliveryTrend = []domain.BusinessDeliveryTrendPoint{}

	projects := map[string]*businessDeliveryAccumulator{}
	groups := map[string]*businessDeliveryAccumulator{}
	projectDomains := map[string]string{}
	for _, p := range out.Projects {
		if !filter.MatchesProject(p.ProjectID) {
			continue
		}
		projects[p.ProjectID] = &businessDeliveryAccumulator{}
		groups[p.BusinessDomainID] = &businessDeliveryAccumulator{}
		projectDomains[p.ProjectID] = p.BusinessDomainID
	}
	items := map[string]*businessIssueTiming{}
	for _, issue := range data.Issues {
		if projects[issue.ProjectID] != nil {
			items[issue.ID] = &businessIssueTiming{issue: issue, start: issue.Clarification.StartedAt}
		}
	}
	for _, run := range data.Runs {
		item := items[run.ExecutionContext.IssueID]
		if item == nil || domain.RunProjectID(run, item.issue.ProjectID) != item.issue.ProjectID {
			continue
		}
		item.runs = append(item.runs, run)
		if run.ExecutionContext.ParentRunID != "" {
			continue
		}
		if !run.CreatedAt.IsZero() && (item.start.IsZero() || run.CreatedAt.Before(item.start)) {
			item.start = run.CreatedAt
		}
		if item.latest.ID == "" || run.CreatedAt.After(item.latest.CreatedAt) || (run.CreatedAt.Equal(item.latest.CreatedAt) && run.ID > item.latest.ID) {
			item.latest = run
		}
	}
	total := &businessDeliveryAccumulator{}
	trends := map[string]*businessDeliveryAccumulator{}
	trendAt := func(at time.Time) *businessDeliveryAccumulator {
		key := TrendBucket(at.In(location), filter.Grain)
		if trends[key] == nil {
			trends[key] = &businessDeliveryAccumulator{}
		}
		return trends[key]
	}
	for _, item := range items {
		p := projects[item.issue.ProjectID]
		g := groups[projectDomains[item.issue.ProjectID]]
		if !item.issue.Completed() {
			continue
		}
		at, estimated := businessIssueCompletion(*item)
		if at.IsZero() {
			for _, acc := range []*businessDeliveryAccumulator{total, p, g} {
				acc.metrics.CompletionTimeMissingIssues++
			}
			continue
		}
		if !businessTimeInWindow(at, filter) {
			continue
		}
		var cycle *int64
		if !item.start.IsZero() && !at.Before(item.start) {
			value := at.Sub(item.start).Milliseconds()
			cycle = &value
		}
		var tokens int64
		for _, run := range item.runs {
			if !run.CreatedAt.After(at) {
				tokens += run.Usage.TotalTokens
			}
		}
		execution := businessExecutionDuration(*item, at, data.Events)
		for _, acc := range []*businessDeliveryAccumulator{total, p, g, trendAt(at)} {
			acc.complete(at, estimated, cycle, execution, tokens)
		}
	}

	statesByIssue := map[string]map[domain.MRDeliveryKey]domain.MRDeliveryState{}
	for _, mr := range data.States {
		item := items[mr.IssueID]
		if item == nil {
			continue
		}
		clock := ClassifyBusinessMergeClock(mr, filter)
		if clock == BusinessMergeExcluded {
			continue
		}
		accs := []*businessDeliveryAccumulator{total, projects[item.issue.ProjectID], groups[projectDomains[item.issue.ProjectID]]}
		if clock == BusinessMergeMissingTime {
			for _, acc := range accs {
				acc.metrics.MergedMRsMissingTime++
			}
			continue
		}
		for _, acc := range append(accs, trendAt(mr.MergedAt)) {
			acc.metrics.MergedMRs++
		}
		if statesByIssue[mr.IssueID] == nil {
			statesByIssue[mr.IssueID] = map[domain.MRDeliveryKey]domain.MRDeliveryState{}
		}
		statesByIssue[mr.IssueID][domain.MRDeliveryKey{Project: mr.MRProject, IID: mr.MRIID}] = mr
	}
	for issueID, states := range statesByIssue {
		item := items[issueID]
		latencies := businessCompletionToMerge(*item, data.Refs, states, data.Events, filter)
		accs := []*businessDeliveryAccumulator{total, projects[item.issue.ProjectID], groups[projectDomains[item.issue.ProjectID]]}
		for _, acc := range accs {
			missing, before := false, false
			for _, latency := range latencies {
				switch {
				case latency.missing:
					acc.metrics.CompletionToMergeMissingMRs++
					missing = true
				case latency.beforeCompletion:
					acc.metrics.MergedBeforeCompletionMRs++
					before = true
				default:
					acc.mergeLatencies = append(acc.mergeLatencies, latency.duration)
				}
			}
			if missing {
				acc.metrics.CompletionToMergeMissingIssues++
			}
			if before {
				acc.metrics.MergedBeforeCompletionIssues++
			}
		}
	}
	out.DeliveryMetrics = total.result()
	for i := range out.Projects {
		out.Projects[i].DeliveryMetrics = projects[out.Projects[i].ProjectID].result()
	}
	for i := range out.BusinessDomains {
		out.BusinessDomains[i].DeliveryMetrics = groups[out.BusinessDomains[i].ID].result()
	}
	for date, acc := range trends {
		metrics := acc.result()
		out.DeliveryTrend = append(out.DeliveryTrend, domain.BusinessDeliveryTrendPoint{Date: date, CompletedIssues: metrics.CompletedIssues, MergedMRs: metrics.MergedMRs, CycleSamples: metrics.CycleSamples, AverageCycleDurationMs: metrics.AverageCycleDurationMs, ExecutionSamples: metrics.ExecutionSamples, AverageExecutionDurationMs: metrics.AverageExecutionDurationMs})
	}
	sort.Slice(out.DeliveryTrend, func(i, j int) bool { return strings.Compare(out.DeliveryTrend[i].Date, out.DeliveryTrend[j].Date) < 0 })
	return nil
}
