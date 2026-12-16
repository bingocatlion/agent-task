// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// ExecutionOverview aggregates already scoped, priced observations. Delivery
// reconciliation and weekly throughput are computed separately.
type ExecutionOverview struct {
	summary                                       domain.AnalyticsSummary
	grain                                         string
	terminalDurations, terminalExecDurations      []int64
	terminalDuration, terminalExecDuration        int64
	terminalWaitDuration                          int64
	terminal, firstPassSucceeded, qualityTerminal int
	executionMeasured, costKnownRuns              int

	issueRuns, issueFailures             map[string]int
	issueExec                            map[string]int64
	cacheReadTotal, cacheDenominator     int64
	conversationIssues                   map[string]struct{}
	conversationTrendIssues, trendIssues map[string]map[string]struct{}
	trends                               map[string]*domain.AnalyticsTrendPoint
	projects                             map[string]*analyticsProjectAccumulator
}

func NewExecutionOverview(now time.Time, grain string) *ExecutionOverview {
	return &ExecutionOverview{
		summary: domain.AnalyticsSummary{GeneratedAt: now}, grain: grain,
		issueRuns: map[string]int{}, issueFailures: map[string]int{}, issueExec: map[string]int64{},
		conversationIssues: map[string]struct{}{}, conversationTrendIssues: map[string]map[string]struct{}{},
		trends: map[string]*domain.AnalyticsTrendPoint{}, trendIssues: map[string]map[string]struct{}{},
		projects: map[string]*analyticsProjectAccumulator{},
	}
}

// RunSample carries the same measurements into the SQL detail breakdowns.
type RunSample struct {
	Reworks                  int
	Duration, Execution      int64
	Complete, ExecutionKnown bool
	At                       time.Time
}

// Add records one execution. A missing external execution duration does not
// contribute a sample, while an explicitly observed zero does.
func (a *ExecutionOverview) Add(run domain.Run, issue domain.Issue, external *domain.InsightExecution) RunSample {
	now := a.summary.GeneratedAt
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	isExternal := external != nil
	if isExternal {
		a.summary.ExternalRuns++
	} else {
		a.summary.QualityRuns++
	}
	a.summary.TotalRuns++
	a.summary.TotalTokens += run.Usage.TotalTokens
	a.summary.TotalCostUSD += run.Usage.CostUSD
	a.summary.InputTokens += run.Usage.InputTokens
	a.summary.OutputTokens += run.Usage.OutputTokens
	a.summary.CacheReadTokens += run.Usage.CacheReadTokens
	a.summary.CacheWriteTokens += run.Usage.CacheWriteTokens
	a.summary.ReasoningTokens += run.Usage.ReasoningTokens
	a.cacheReadTotal += run.Usage.CacheReadTokens
	a.cacheDenominator += run.Usage.InputTokens
	if !isExternal {
		a.cacheDenominator += run.Usage.CacheReadTokens
	}
	a.summary.CostReportedUSD += run.Usage.CostUSD
	if UsageCostKnown(run.Usage) {
		a.costKnownRuns++
	} else {
		a.summary.CostUnknownRuns++
	}
	a.summary.ToolCalls += run.ToolCalls
	a.summary.Artifacts += RunArtifactCount(run)
	a.summary.TelemetryEvents += int(run.TelemetrySequence)
	if n := len(run.Telemetry); n > int(run.TelemetrySequence) {
		a.summary.TelemetryEvents += n - int(run.TelemetrySequence)
	}
	a.summary.LogRecords += int(run.LogSequence)
	if n := len(run.Logs); n > int(run.LogSequence) {
		a.summary.LogRecords += n - int(run.LogSequence)
	}
	reworks := RunReworks(run)
	a.summary.TotalReworks += reworks
	if reworks > 0 {
		a.summary.ReworkedRuns++
	}
	duration, complete := RunWallDuration(run, now)
	// 执行耗时为 LOOP 节点耗时之和，不含审批/排队/恢复等待。
	execDuration := RunExecutionDuration(run)
	execKnown := !isExternal || external.ExecutionDurationMs != nil
	if isExternal {
		duration = external.FinishedAt.Sub(external.StartedAt).Milliseconds()
		if execKnown {
			execDuration = *external.ExecutionDurationMs
		}
	}
	if complete {
		a.terminal++
		a.terminalDuration += duration
		a.terminalDurations = append(a.terminalDurations, duration)
		if execKnown {
			a.executionMeasured++
			a.terminalExecDuration += execDuration
			a.terminalExecDurations = append(a.terminalExecDurations, execDuration)
		}
		if !isExternal {
			a.qualityTerminal++
			a.terminalWaitDuration += RunWaitDuration(run, now)
		}
	}
	switch run.Status {
	case "running":
		a.summary.ActiveRuns++
	case "waiting":
		a.summary.WaitingRuns++
	case "succeeded":
		a.summary.SucceededRuns++
		if !isExternal && reworks == 0 {
			a.firstPassSucceeded++
		}
	case "failed":
		a.summary.FailedRuns++
		if issueID != "" {
			a.issueFailures[issueID]++
		}
	case "cancelled":
		a.summary.CancelledRuns++
	}
	if issueID != "" {
		a.issueRuns[issueID]++
		a.issueExec[issueID] += execDuration
	}
	eventAt := run.CreatedAt
	if complete {
		eventAt = RunEndedAt(run, now)
	}
	if isExternal {
		eventAt = external.FinishedAt
	}
	eventAt = eventAt.UTC()
	bucket := TrendBucket(eventAt, a.grain)
	point := analyticsTrendEntry(a.trends, bucket)
	point.Runs++
	if !UsageCostKnown(run.Usage) {
		point.CostUnknownRuns++
	}
	point.Reworks += reworks
	point.Tokens += run.Usage.TotalTokens
	point.CostUSD += run.Usage.CostUSD
	point.InputTokens += run.Usage.InputTokens
	point.OutputTokens += run.Usage.OutputTokens
	point.CacheReadTokens += run.Usage.CacheReadTokens
	point.CacheWriteTokens += run.Usage.CacheWriteTokens
	point.ExecutionDurationMs += execDuration
	if complete {
		point.DurationMs += duration
	}
	if run.Status == "succeeded" {
		point.Succeeded++
	}
	if run.Status == "failed" {
		point.Failed++
	}
	addAnalyticsTrendIssue(a.trendIssues, bucket, issueID)
	accumulateProjectUsage(a.projects, domain.RunProjectID(run, issue.ProjectID), issueID, run)

	return RunSample{Reworks: reworks, Duration: duration, Execution: execDuration, Complete: complete, ExecutionKnown: execKnown, At: eventAt}
}

func (a *ExecutionOverview) AddConversation(run domain.Run, issue domain.Issue) {
	summary := &a.summary
	usage := run.Usage
	known := ConversationUsageCostKnown(usage)
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	summary.ConversationWorkspaces++
	summary.ConversationTokens += usage.TotalTokens
	summary.ConversationCostUSD += usage.CostUSD
	if !known {
		summary.ConversationCostUnknownWorkspaces++
	}
	summary.TotalTokens += usage.TotalTokens
	summary.TotalCostUSD += usage.CostUSD
	summary.CostReportedUSD += usage.CostUSD
	summary.InputTokens += usage.InputTokens
	summary.OutputTokens += usage.OutputTokens
	summary.CacheReadTokens += usage.CacheReadTokens
	summary.CacheWriteTokens += usage.CacheWriteTokens
	summary.ReasoningTokens += usage.ReasoningTokens
	if issueID != "" {
		a.conversationIssues[issueID] = struct{}{}
		summary.ConversationLinkedWorkspaces++
	}
	// Same timestamp the analytics window filters on.
	at := run.CreatedAt.UTC()
	bucket := TrendBucket(at, a.grain)
	point := analyticsTrendEntry(a.trends, bucket)
	point.Tokens += usage.TotalTokens
	point.CostUSD += usage.CostUSD
	point.ConversationWorkspaces++
	point.ConversationTokens += usage.TotalTokens
	point.ConversationCostUSD += usage.CostUSD
	if !known {
		point.ConversationCostUnknownWorkspaces++
	}
	point.InputTokens += usage.InputTokens
	point.OutputTokens += usage.OutputTokens
	point.CacheReadTokens += usage.CacheReadTokens
	point.CacheWriteTokens += usage.CacheWriteTokens
	addAnalyticsTrendIssue(a.conversationTrendIssues, bucket, issueID)
	if known && usage.TotalTokens == 0 && usage.CostUSD == 0 && issueID == "" {
		return
	}
	project := analyticsProjectEntry(a.projects, domain.RunProjectID(run, issue.ProjectID))
	project.item.Tokens += usage.TotalTokens
	project.item.CostUSD += usage.CostUSD
	project.item.CostKnown = project.item.CostKnown && known
	if issueID == "" {
		return
	}
	project.issues[issueID] = struct{}{}
}

func (a *ExecutionOverview) AddMerge(at time.Time) {
	analyticsTrendEntry(a.trends, TrendBucket(at.UTC(), a.grain)).MergedMRs++
}

func (a *ExecutionOverview) Trend() []domain.AnalyticsTrendPoint {
	var trend []domain.AnalyticsTrendPoint
	for _, point := range a.trends {
		if ids := a.trendIssues[point.Date]; ids != nil {
			point.Issues = len(ids)
		}
		point.ConversationIssues = len(a.conversationTrendIssues[point.Date])
		trend = append(trend, *point)
	}
	sort.Slice(trend, func(i, j int) bool { return trend[i].Date < trend[j].Date })

	return trend
}

func (a *ExecutionOverview) Projects() []domain.AnalyticsProjectUsage {
	return finalizeProjectUsage(a.projects)
}

// Totals preserves the partial counts returned when a downstream signal read
// fails. Derived rates and percentiles require a completed scan.
func (a *ExecutionOverview) Totals() domain.AnalyticsSummary { return a.summary }

func (a *ExecutionOverview) Summary(issuesByID map[string]domain.Issue) domain.AnalyticsSummary {
	summary := a.summary
	summary.ConversationIssues = len(a.conversationIssues)
	for id := range a.conversationIssues {
		issue := issuesByID[id]
		if len(issue.DeliveryMRList()) > 0 {
			summary.ConversationIssuesWithMR++
		}
		if issue.DeliveryState == "merged" {
			summary.ConversationIssuesDelivered++
		}
	}
	if a.terminal > 0 {
		summary.CompletionRate = float64(summary.SucceededRuns) * 100 / float64(a.terminal)
		if a.qualityTerminal > 0 {
			summary.FirstPassRate = float64(a.firstPassSucceeded) * 100 / float64(a.qualityTerminal)
		}
		summary.AverageDurationMs = a.terminalDuration / int64(a.terminal)
		summary.CancelRate = float64(summary.CancelledRuns) * 100 / float64(a.terminal)
		if a.executionMeasured > 0 {
			summary.ExecutionAverageDurationMs = a.terminalExecDuration / int64(a.executionMeasured)
		}
	}
	if attempts := summary.SucceededRuns + summary.FailedRuns; attempts > 0 {
		// 成功率排除取消的执行，取消率单独成列，避免"取消"污染成功率分母。
		summary.SuccessRate = float64(summary.SucceededRuns) * 100 / float64(attempts)
	}
	if a.cacheDenominator > 0 {
		summary.CacheHitRate = float64(a.cacheReadTotal) * 100 / float64(a.cacheDenominator)
	}
	if units := summary.TotalRuns + summary.ConversationWorkspaces; units > 0 {
		known := a.costKnownRuns + summary.ConversationWorkspaces - summary.ConversationCostUnknownWorkspaces
		summary.CostCoveragePct = float64(known) * 100 / float64(units)
	}
	if a.qualityTerminal > 0 {
		summary.WaitAverageDurationMs = a.terminalWaitDuration / int64(a.qualityTerminal)
	}
	if issues := len(a.issueRuns); issues > 0 {
		summary.UniqueIssues = issues
		summary.RunsPerIssue = float64(sumIssueCounts(a.issueRuns)) / float64(issues)
		summary.FailuresPerIssue = float64(sumIssueCounts(a.issueFailures)) / float64(issues)
	}
	summary.P50DurationMs = Percentile(a.terminalDurations, 50)
	summary.P95DurationMs = Percentile(a.terminalDurations, 95)
	summary.P99DurationMs = Percentile(a.terminalDurations, 99)
	summary.ExecutionP50DurationMs = Percentile(a.terminalExecDurations, 50)
	summary.ExecutionP95DurationMs = Percentile(a.terminalExecDurations, 95)
	summary.ExecutionP99DurationMs = Percentile(a.terminalExecDurations, 99)
	if execValues := issueExecValues(a.issueExec); len(execValues) > 0 {
		summary.IssueP50ExecutionDurationMs = Percentile(execValues, 50)
		summary.IssueP95ExecutionDurationMs = Percentile(execValues, 95)
	}

	return summary
}

type analyticsProjectAccumulator struct {
	item   domain.AnalyticsProjectUsage
	issues map[string]struct{}
}

// analyticsProjectEntry 返回项目的累加器，不存在时新建；空项目归为 unassigned。
func analyticsProjectEntry(values map[string]*analyticsProjectAccumulator, projectID string) *analyticsProjectAccumulator {
	if projectID == "" {
		projectID = "unassigned"
	}
	value := values[projectID]
	if value == nil {
		value = &analyticsProjectAccumulator{item: domain.AnalyticsProjectUsage{ProjectID: projectID, CostKnown: true}, issues: map[string]struct{}{}}
		values[projectID] = value
	}
	return value
}

func accumulateProjectUsage(values map[string]*analyticsProjectAccumulator, projectID, issueID string, run domain.Run) {
	value := analyticsProjectEntry(values, projectID)
	value.item.Runs++
	value.item.Tokens += run.Usage.TotalTokens
	value.item.CostUSD += run.Usage.CostUSD
	if !UsageCostKnown(run.Usage) {
		value.item.CostKnown = false
	}
	if run.Status == "succeeded" {
		value.item.Success++
	}
	if run.Status == "failed" {
		value.item.Failed++
	}
	if issueID != "" {
		value.issues[issueID] = struct{}{}
	}
}

func finalizeProjectUsage(values map[string]*analyticsProjectAccumulator) []domain.AnalyticsProjectUsage {
	out := make([]domain.AnalyticsProjectUsage, 0, len(values))
	for _, value := range values {
		value.item.UniqueIssues = len(value.issues)
		out = append(out, value.item)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Tokens == out[j].Tokens {
			return out[i].Runs > out[j].Runs
		}
		return out[i].Tokens > out[j].Tokens
	})
	return out
}

// analyticsTrendEntry 取用 bucket 对应的趋势点，缺失时新建并存回。
func analyticsTrendEntry(trends map[string]*domain.AnalyticsTrendPoint, bucket string) *domain.AnalyticsTrendPoint {
	point := trends[bucket]
	if point == nil {
		point = &domain.AnalyticsTrendPoint{Date: bucket}
		trends[bucket] = point
	}
	return point
}

// addAnalyticsTrendIssue 把需求 ID 记入 bucket 的需求集合；issueID 为空时不登记。
func addAnalyticsTrendIssue(trendIssues map[string]map[string]struct{}, bucket, issueID string) {
	if issueID == "" {
		return
	}
	if trendIssues[bucket] == nil {
		trendIssues[bucket] = map[string]struct{}{}
	}
	trendIssues[bucket][issueID] = struct{}{}
}

func sumIssueCounts(values map[string]int) int {
	total := 0
	for _, count := range values {
		total += count
	}
	return total
}

func issueExecValues(values map[string]int64) []int64 {
	out := make([]int64, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func RunReworks(run domain.Run) int {
	total := 0
	for _, node := range run.Nodes {
		total += node.ReworkCount
	}
	return total
}

func RunWallDuration(run domain.Run, now time.Time) (int64, bool) {
	complete := run.Status == "succeeded" || run.Status == "failed" || run.Status == "cancelled"
	return RunDuration(run, now), complete
}

func RunInWindow(run domain.Run, filter domain.AnalyticsFilter) bool {
	if !filter.From.IsZero() && run.CreatedAt.Before(filter.From) {
		return false
	}
	if !filter.To.IsZero() && run.CreatedAt.After(filter.To) {
		return false
	}
	return true
}

func IssueInProgress(issue domain.Issue) bool {
	if strings.EqualFold(strings.TrimSpace(issue.DeliveryState), "merged") {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(issue.Status)) {
	case "done", "closed", "cancelled", "canceled":
		return false
	}
	return true
}
