// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// MetricWorkflow retains frozen classification and node labels without
// carrying prompts, executable configuration, or workflow edges into reports.
func MetricWorkflow(workflow domain.WorkflowDefinition) domain.WorkflowDefinition {
	out := domain.WorkflowDefinition{ID: workflow.ID, Name: workflow.Name, MetricCategory: workflow.MetricCategory, SOPLane: domain.InferSOPLane(workflow)}
	for _, node := range workflow.Nodes {
		out.Nodes = append(out.Nodes, domain.WorkflowNode{ID: node.ID, Name: node.Name, Type: node.Type, MetricStage: node.MetricStage})
	}
	return out
}

type deliveryAcc struct {
	item        domain.AnalyticsDelivery
	latestRun   domain.Run
	mrAt        time.Time
	displayRank int
	mrs         []MRRef

	// 该需求全部关联执行（含失败与返工）的累计节点求和耗时与执行次数。
	execDuration int64
	runCount     int
	failedRuns   int
	reworks      int
	firstRunAt   time.Time
	lastRunAt    time.Time
	// costKnown requires every included attempt to have a recognized cost.
	costKnown              bool
	runs                   []domain.Run
	clarificationDuration  int64
	developmentDuration    int64
	testDuration           int64
	clarificationStart     time.Time
	clarificationSource    string
	developmentStart       time.Time
	developmentSource      string
	developmentRunID       string
	phaseSamples           domain.AnalyticsPhaseSamples
	phaseEvidence          []domain.AnalyticsPhaseEvidence
	unclassifiedPhaseNodes int
}

func requirementPhaseDurations(run domain.Run, fallback domain.WorkflowDefinition) (clarification, development, test int64) {
	measurements := requirementPhaseMeasurements(run, fallback)
	return measurements.clarification, measurements.development, measurements.test
}

type phaseMeasurements struct {
	clarification            int64
	development              int64
	test                     int64
	clarificationStart       time.Time
	clarificationStartSource string
	developmentStart         time.Time
	developmentStartSource   string
	samples                  domain.AnalyticsPhaseSamples
	evidence                 []domain.AnalyticsPhaseEvidence
	unclassified             int
}

func requirementPhaseMeasurements(run domain.Run, fallback domain.WorkflowDefinition) phaseMeasurements {
	var result phaseMeasurements
	workflow := run.WorkflowSnapshot
	frozenDefinition := workflow.ID != ""
	if workflow.ID == "" {
		workflow = fallback
	}
	definitions := make(map[string]domain.WorkflowNode, len(workflow.Nodes))
	for _, node := range workflow.Nodes {
		definitions[node.ID] = node
	}
	lane := domain.InferSOPLane(workflow)
	for nodeID, nodeRun := range run.Nodes {
		if nodeRun == nil || nodeRun.StartedAt.IsZero() {
			continue
		}
		definition := definitions[nodeID]
		// A composed LOOP node encloses its child Run. Counting both would
		// duplicate the same wall-clock time in requirement phase totals.
		if definition.Type == "sop" {
			continue
		}
		stage, source := nodeMetricStage(nodeID, definition, lane, frozenDefinition)
		if stage == "clarification" && (result.clarificationStart.IsZero() || nodeRun.StartedAt.Before(result.clarificationStart)) {
			result.clarificationStart, result.clarificationStartSource = nodeRun.StartedAt, source
		}
		if stage == "development" && (result.developmentStart.IsZero() || nodeRun.StartedAt.Before(result.developmentStart)) {
			result.developmentStart, result.developmentStartSource = nodeRun.StartedAt, source
		}
		if nodeRun.FinishedAt.IsZero() || nodeRun.FinishedAt.Before(nodeRun.StartedAt) {
			continue
		}
		duration := nodeRun.FinishedAt.Sub(nodeRun.StartedAt).Milliseconds()
		switch stage {
		case "clarification":
			result.clarification += duration
			result.samples.Clarification++
		case "development":
			result.development += duration
			result.samples.Development++
		case "testing":
			result.test += duration
			result.samples.Testing++
		default:
			if stage != "none" {
				result.unclassified++
			}
			continue
		}
		if source == "inferred" {
			result.samples.Inferred++
		}
		result.evidence = append(result.evidence, domain.AnalyticsPhaseEvidence{
			RunID: run.ID, NodeID: nodeID, Stage: stage, Source: source, DurationMs: duration,
		})
	}
	sort.Slice(result.evidence, func(i, j int) bool {
		if result.evidence[i].RunID != result.evidence[j].RunID {
			return result.evidence[i].RunID < result.evidence[j].RunID
		}
		return result.evidence[i].NodeID < result.evidence[j].NodeID
	})
	return result
}

// nodeMetricStage resolves which requirement phase a node counts toward and
// where that answer came from. An explicit MetricStage is "explicit" only when
// it was read from the Run's frozen workflow snapshot; a blank one falls back
// to inferring the stage from the node ID, name and lane.
func nodeMetricStage(nodeID string, definition domain.WorkflowNode, lane string, frozenDefinition bool) (stage, source string) {
	if stage = strings.TrimSpace(definition.MetricStage); stage == "" {
		return inferLegacyMetricStage(nodeID, definition.Name, lane), "inferred"
	}
	if !frozenDefinition {
		return stage, "inferred"
	}
	return stage, "explicit"
}

func inferLegacyMetricStage(nodeID, name, lane string) string {
	text := strings.ToLower(strings.TrimSpace(nodeID + " " + name))
	switch {
	case strings.Contains(text, "澄清") || strings.Contains(text, "需求确认") || strings.Contains(text, "clarif") || strings.Contains(text, "requirement-shaping"):
		return "clarification"
	case strings.Contains(text, "测试") || strings.Contains(text, "验证") || strings.Contains(text, "验收") || strings.Contains(text, "test") || strings.Contains(text, "verify") || strings.Contains(text, " qa"):
		return "testing"
	case strings.Contains(text, "研发") || strings.Contains(text, "开发") || strings.Contains(text, "前端") || strings.Contains(text, "后端") || strings.Contains(text, "implement") || strings.Contains(text, "coding") || strings.Contains(text, "frontend") || strings.Contains(text, "backend"):
		return "development"
	case lane == domain.SOPLaneProduct || lane == domain.SOPLaneDesign:
		return "clarification"
	default:
		return ""
	}
}

// MRRef 记录一个 issue 关联到的某个 MR。同一需求跑多次、提多个 MR 时会有多条。
type MRRef struct {
	Project    string
	IID        int
	URL        string
	CreatedAt  time.Time
	SourceRank int
}

// addMR 按 project+iid 去重登记一个 MR。
func (a *deliveryAcc) addMR(project string, iid int, url string, at time.Time, sourceRank int) {
	for i := range a.mrs {
		if a.mrs[i].Project == project && a.mrs[i].IID == iid {
			if url != "" && a.mrs[i].URL == "" {
				a.mrs[i].URL = url
			}
			if at.After(a.mrs[i].CreatedAt) {
				a.mrs[i].CreatedAt = at
			}
			if sourceRank > a.mrs[i].SourceRank {
				a.mrs[i].SourceRank = sourceRank
			}
			return
		}
	}
	a.mrs = append(a.mrs, MRRef{Project: project, IID: iid, URL: url, CreatedAt: at, SourceRank: sourceRank})
}

func (a *deliveryAcc) addMRsFromText(text string, at time.Time, sourceRank int) {
	for i, ref := range domain.ParseGongfengMRs(text) {
		a.addMR(ref.Project, ref.IID, ref.URL, at, sourceRank)
		if i > 0 {
			continue
		}
		if a.item.MRURL != "" && sourceRank < a.displayRank {
			continue
		}
		if a.item.MRURL != "" && sourceRank == a.displayRank && !at.After(a.mrAt) {
			continue
		}
		a.displayRank = sourceRank
		a.mrAt = at
		a.item.MRURL = ref.URL
		a.item.MRProject = ref.Project
		a.item.MRIID = ref.IID
		a.item.MRState = "unknown"
	}
}

// BuildDeliveries groups prefiltered, priced attempts. Detail adapters may
// supply lanes. Aggregate readers need neither project details nor credentials.
func BuildDeliveries(now time.Time, runs []domain.Run, workflowDefs map[string]domain.WorkflowDefinition, issues map[string]domain.Issue, mrText map[string]string, lanes func(domain.Issue, []domain.Run) []domain.RequirementLane) ([]domain.AnalyticsDelivery, map[string][]MRRef) {
	byIssue := map[string]*deliveryAcc{}
	clarificationByGroup := map[string]time.Time{}
	for issueID, issue := range issues {
		started := issue.Clarification.StartedAt
		if started.IsZero() {
			continue
		}
		key := DeliveryGroupKey(issueID, issue, domain.Run{})
		if prior := clarificationByGroup[key]; prior.IsZero() || started.Before(prior) {
			clarificationByGroup[key] = started
		}
	}

	for _, run := range runs {
		issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
		if issueID == "" {
			continue
		}
		groupKey := DeliveryGroupKey(issueID, issues[issueID], run)
		acc := byIssue[groupKey]
		if acc == nil {
			acc = &deliveryAcc{item: domain.AnalyticsDelivery{IssueID: issueID, MRState: "none"}, costKnown: true}
			if started := clarificationByGroup[groupKey]; !started.IsZero() {
				acc.clarificationStart, acc.clarificationSource = started, "recorded"
			}
			byIssue[groupKey] = acc
		}
		// 需求维度的 Token/成本累计其全部关联执行，包含失败与返工。
		acc.item.Tokens += run.Usage.TotalTokens
		acc.item.CostUSD += run.Usage.CostUSD
		acc.costKnown = acc.costKnown && UsageCostKnown(run.Usage)
		// A child LOOP run lies inside its parent's LOOP node: its usage, phases
		// and reworks count, but not as another run or another stretch of time.
		if run.IsWorkspace() {
			// A conversation workspace has no LOOP graph: only its usage and
			// active period count, never as a LOOP run or phase sample.
			if acc.firstRunAt.IsZero() || run.CreatedAt.Before(acc.firstRunAt) {
				acc.firstRunAt = run.CreatedAt
			}
			if ended := run.UpdatedAt; ended.After(acc.lastRunAt) {
				acc.lastRunAt = ended
			}
			if PreferDeliveryRun(acc.latestRun, run) {
				acc.latestRun = run
				acc.item.IssueID = issueID
			}
			continue
		}
		nested := strings.TrimSpace(run.ExecutionContext.ParentRunID) != ""
		if !nested {
			acc.execDuration += RunExecutionDuration(run)
		}
		phase := requirementPhaseMeasurements(run, workflowDefs[run.WorkflowID])
		acc.developmentDuration += phase.development
		acc.testDuration += phase.test
		acc.phaseSamples.Development += phase.samples.Development
		acc.phaseSamples.Testing += phase.samples.Testing
		acc.phaseSamples.Inferred += phase.samples.Inferred
		for _, evidence := range phase.evidence {
			if evidence.Stage != "clarification" {
				acc.phaseEvidence = append(acc.phaseEvidence, evidence)
			}
		}
		if started := phase.clarificationStart; !started.IsZero() && (acc.clarificationStart.IsZero() || started.Before(acc.clarificationStart)) {
			acc.clarificationStart, acc.clarificationSource = started, phase.clarificationStartSource
		}
		if started := phase.developmentStart; !started.IsZero() && (acc.developmentStart.IsZero() || started.Before(acc.developmentStart)) {
			acc.developmentStart, acc.developmentSource, acc.developmentRunID = started, phase.developmentStartSource, run.ID
		}
		acc.unclassifiedPhaseNodes += phase.unclassified
		acc.reworks += RunReworks(run)
		if !nested {
			acc.runCount++
			if run.Status == "failed" {
				acc.failedRuns++
			}
		}
		if acc.firstRunAt.IsZero() || run.CreatedAt.Before(acc.firstRunAt) {
			acc.firstRunAt = run.CreatedAt
		}
		if ended := RunEndedAt(run, now); ended.After(acc.lastRunAt) {
			acc.lastRunAt = ended
		}
		if PreferDeliveryRun(acc.latestRun, run) {
			acc.latestRun = run
			acc.item.IssueID = issueID
		}
		acc.runs = append(acc.runs, run)
		text := mrText[run.ID]
		if text == "" {
			text = RunMRText(run)
		}
		acc.addMRsFromText(text, run.CreatedAt, 40)
	}
	out := make([]domain.AnalyticsDelivery, 0, len(byIssue))
	mrsByIssue := make(map[string][]MRRef, len(byIssue))

	for _, acc := range byIssue {
		issueID := acc.item.IssueID
		run := acc.latestRun
		acc.item.RunID = run.ID
		acc.item.RunStatus = run.Status
		acc.item.SOPSucceeded = !run.IsWorkspace() && run.Status == "succeeded"
		acc.item.DirectDelivery = run.IsWorkspace()
		acc.item.WorkflowID = run.WorkflowID
		acc.item.WorkflowName = run.WorkflowSnapshot.Name
		if run.IsWorkspace() {
			acc.item.WorkflowName = "对话改代码"
		}
		if acc.item.WorkflowName == "" {
			acc.item.WorkflowName = workflowDefs[run.WorkflowID].Name
		}
		if acc.item.WorkflowName == "" {
			acc.item.WorkflowName = run.WorkflowID
		}
		duration, _ := RunWallDuration(run, now)
		if run.IsWorkspace() {
			duration = 0
		}
		acc.item.DurationMs = duration
		acc.item.RunCount = acc.runCount
		acc.item.FailedRuns = acc.failedRuns
		acc.item.Reworks = acc.reworks
		// 执行耗时为该需求全部执行按 LOOP 节点求和的累计值；周期耗时为首次执行开始到最后一次执行结束。
		acc.item.ExecutionDurationMs = acc.execDuration
		if !acc.clarificationStart.IsZero() && !acc.developmentStart.IsZero() && !acc.developmentStart.Before(acc.clarificationStart) {
			acc.clarificationDuration = acc.developmentStart.Sub(acc.clarificationStart).Milliseconds()
			acc.phaseSamples.Clarification = 1
			acc.item.ClarificationStartedAt = acc.clarificationStart
			acc.item.DevelopmentStartedAt = acc.developmentStart
			source := "explicit"
			if acc.clarificationSource == "inferred" || acc.developmentSource == "inferred" {
				source = "inferred"
			}
			acc.phaseEvidence = append(acc.phaseEvidence, domain.AnalyticsPhaseEvidence{RunID: acc.developmentRunID, NodeID: "clarification-to-development", Stage: "clarification", Source: source, DurationMs: acc.clarificationDuration, StartedAt: acc.clarificationStart, FinishedAt: acc.developmentStart})
		}
		acc.item.ClarificationDurationMs = acc.clarificationDuration
		acc.item.DevelopmentDurationMs = acc.developmentDuration
		acc.item.TestDurationMs = acc.testDuration
		acc.item.PhaseSamples = acc.phaseSamples
		acc.item.PhaseEvidence = acc.phaseEvidence
		acc.item.UnclassifiedPhaseNodes = acc.unclassifiedPhaseNodes
		acc.item.FirstRunAt = acc.firstRunAt
		acc.item.LastRunAt = acc.lastRunAt
		if !acc.firstRunAt.IsZero() && acc.lastRunAt.After(acc.firstRunAt) {
			acc.item.CycleDurationMs = acc.lastRunAt.Sub(acc.firstRunAt).Milliseconds()
		}
		acc.item.UserID = RunUserID(run, issues[issueID])
		acc.item.Category = WorkflowCategory(run.WorkflowSnapshot, workflowDefs[run.WorkflowID])
		acc.item.CostKnown = acc.costKnown

		if lanes != nil {
			acc.item.Lanes = lanes(issues[issueID], acc.runs)
		}
		if issue, ok := issues[issueID]; ok {
			acc.item.Title = issue.Title
			acc.item.ProjectID = issue.ProjectID
			acc.item.IssueNumber = issue.Number
			acc.item.Source = issue.Source
			if acc.item.Source == "" {
				acc.item.Source = "local"
			}
			if issue.ExternalRef != nil {
				acc.item.ExternalIID = issue.ExternalRef.ExternalIID
				acc.item.IssueURL = issue.ExternalRef.ExternalURL
			}
			acc.item.ExternalID = issue.RequirementTAPDID()
			for _, mr := range issue.DeliveryMRList() {
				acc.addMRsFromText(mr.URL, issue.DeliveryUpdatedAt, 100)
			}
		} else {
			acc.item.Title = issueID
			acc.item.Source = "local"
		}
		if acc.item.MRURL == "" {
			acc.item.MRState = "none"
		}
		// Include MR links held on the issue even when its Runs have no artifacts.
		mrsByIssue[issueID] = acc.mrs
		out = append(out, acc.item)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Delivered != out[j].Delivered {
			return out[i].Delivered
		}
		if out[i].SOPSucceeded != out[j].SOPSucceeded {
			return out[i].SOPSucceeded
		}
		return out[i].RunID > out[j].RunID
	})

	return out, mrsByIssue
}

// overlayIssueMRState merges the state the work item itself recorded for
// the MR at url into the looked-up state: an empty/unknown lookup falls back
// to the recorded state, otherwise the recorded state may only upgrade it
// (see domain.EffectiveAnalyticsMRState).
func overlayIssueMRState(state, url string, own []domain.DeliveryMR) string {
	for _, mr := range own {
		if !domain.SameGongfengMR(mr.URL, url) {
			continue
		}
		if state == "" || state == "unknown" {
			if mr.State != "" {
				return mr.State
			}
			return state
		}
		return domain.EffectiveAnalyticsMRState(state, mr.State)
	}
	return state
}

// ApplyMRDeliveryStates reconciles the selected snapshots without writing to storage.
func ApplyMRDeliveryStates(items []domain.AnalyticsDelivery, mrsByIssue map[string][]MRRef, issues map[string]domain.Issue, states map[domain.MRDeliveryKey]domain.MRDeliveryState, repositories []domain.Repository) {
	applyMRDeliveryStates(items, mrsByIssue, issues, func(string) []domain.Repository { return repositories }, func(_ string, key domain.MRDeliveryKey) (domain.MRDeliveryState, bool) {
		st, ok := states[key]
		return st, ok
	})
}

// ApplyIssueMRDeliveryStates requires a matching Issue for each host observation.
// Sharing a report scope does not let one Issue use another Issue's MR state.
func ApplyIssueMRDeliveryStates(items []domain.AnalyticsDelivery, mrsByIssue map[string][]MRRef, issues map[string]domain.Issue, states map[domain.MRDeliveryKey]domain.MRDeliveryState, repositories map[string][]domain.Repository) {
	applyMRDeliveryStates(items, mrsByIssue, issues, func(issueID string) []domain.Repository {
		return repositories[issues[issueID].ProjectID]
	}, func(issueID string, key domain.MRDeliveryKey) (domain.MRDeliveryState, bool) {
		st, ok := states[key]
		if !ok || st.IssueID != issueID {
			return domain.MRDeliveryState{}, false
		}
		return st, true
	})
}

func applyMRDeliveryStates(items []domain.AnalyticsDelivery, mrsByIssue map[string][]MRRef, issues map[string]domain.Issue, repositoriesForIssue func(string) []domain.Repository, lookup func(string, domain.MRDeliveryKey) (domain.MRDeliveryState, bool)) {
	classify := func(st domain.MRDeliveryState, repositories []domain.Repository) string {
		def, integ := "", domain.DefaultIntegrateBranch
		for _, repository := range repositories {
			if strings.EqualFold(strings.TrimSpace(repository.GongfengProjectID), strings.TrimSpace(st.MRProject)) {
				def, integ = strings.TrimSpace(repository.DefaultBranch), strings.TrimSpace(repository.IntegrateBranch)
				break
			}
		}
		return domain.ClassifyMRDeliveryState(st.State, st.TargetBranch, def, integ)
	}
	for i := range items {
		// 同一需求可能跑多次、提多个 MR。只有合入仓库默认分支才算「已合入/已交付」。
		// 合入集成分支记为 integrated（已合入基线）。多个候选按
		// merged > integrated > opened/closed 取最新的一个。
		preferProject, preferIID := "", 0
		if issue, ok := issues[items[i].IssueID]; ok {
			if p, iid, _, ok := domain.ParseDeliveryMRURL(issue.DeliveryMRURL); ok {
				preferProject, preferIID = p, iid
			}
		}
		own := issues[items[i].IssueID].DeliveryMRList()
		repositories := repositoriesForIssue(items[i].IssueID)
		var best *MRRef
		bestState := ""
		items[i].MRs = nil
		seen := map[domain.MRDeliveryKey]bool{}
		for j := range mrsByIssue[items[i].IssueID] {
			ref := mrsByIssue[items[i].IssueID][j]
			if ref.Project == "" || ref.IID <= 0 {
				continue
			}
			st, ok := lookup(items[i].IssueID, domain.MRDeliveryKey{Project: ref.Project, IID: ref.IID})
			mr := domain.DeliveryMR{Project: ref.Project, IID: ref.IID, URL: ref.URL, State: "unknown", TargetBranch: st.TargetBranch}
			if ok {
				mr.State = classify(st, repositories)
			}
			mr.State = overlayIssueMRState(mr.State, mr.URL, own)
			key := domain.MRDeliveryKey{Project: strings.ToLower(ref.Project), IID: ref.IID}
			if !seen[key] {
				items[i].MRs = append(items[i].MRs, mr)
				seen[key] = true
			}
			if !ok {
				continue
			}
			classified := classify(st, repositories)
			if classified == "" {
				continue
			}
			if best == nil || BetterAnalyticsMR(preferProject, preferIID, *best, bestState, ref, classified) {
				copied := ref
				best = &copied
				bestState = classified
			}
		}
		if best != nil && domain.AnalyticsMRRank(bestState) > 0 {
			items[i].MRProject = best.Project
			items[i].MRIID = best.IID
			if best.URL != "" {
				items[i].MRURL = best.URL
			}
			items[i].MRState = bestState
		} else if items[i].MRProject != "" && items[i].MRIID > 0 {
			if st, ok := lookup(items[i].IssueID, domain.MRDeliveryKey{Project: items[i].MRProject, IID: items[i].MRIID}); ok {
				// An unclassified (unknown) lookup must not downgrade a label
				// already carried by the run or the locked issue.
				if classified := classify(st, repositories); classified != "" && classified != "unknown" {
					items[i].MRState = classified
				}
			}
		}
		if issue, ok := issues[items[i].IssueID]; ok {
			items[i].MRState = domain.EffectiveAnalyticsMRState(items[i].MRState, issue.DeliveryMRState)
		}
		domain.FinalizeAnalyticsDelivery(&items[i])
	}
}

func BetterAnalyticsMR(preferProject string, preferIID int, best MRRef, bestState string, next MRRef, nextState string) bool {
	bestRank := domain.AnalyticsMRRank(bestState)
	nextRank := domain.AnalyticsMRRank(nextState)
	if nextRank != bestRank {
		return nextRank > bestRank
	}
	bestPref := preferIID > 0 && strings.EqualFold(best.Project, preferProject) && best.IID == preferIID
	nextPref := preferIID > 0 && strings.EqualFold(next.Project, preferProject) && next.IID == preferIID
	if nextPref != bestPref {
		return nextPref
	}
	if next.SourceRank != best.SourceRank {
		return next.SourceRank > best.SourceRank
	}
	return next.CreatedAt.After(best.CreatedAt)
}

func RunMRText(run domain.Run) string {
	urls := []string{}
	for _, mr := range domain.ResolveRunDeliveryMRs(run, nil) {
		urls = append(urls, mr.URL)
	}
	return strings.Join(urls, "\n")
}

// WorkflowCategory prefers the frozen metric category over the current definition.
func WorkflowCategory(snapshot domain.WorkflowDefinition, fallback domain.WorkflowDefinition) string {
	if category := strings.TrimSpace(snapshot.MetricCategory); category != "" {
		return category
	}
	return strings.TrimSpace(fallback.MetricCategory)
}
