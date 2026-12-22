package evolution

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestSOPVersionRowsKeepOutcomeEvidence(t *testing.T) {
	editTime := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	wf := domain.WorkflowDefinition{ID: "ticket-triage", Version: 2}
	run := func(id string, version int, offset time.Duration, tokens int64, decision string) domain.Run {
		return domain.Run{
			ID:               id,
			WorkflowID:       wf.ID,
			WorkflowSnapshot: domain.WorkflowDefinition{ID: wf.ID, Version: version},
			Status:           "succeeded",
			CreatedAt:        editTime.Add(offset),
			Usage:            domain.TokenUsage{TotalTokens: tokens},
			Artifacts: []domain.Artifact{{
				Path: "out/triage.json", Attempt: 1,
				Content: fmt.Sprintf(`{"result":{"decision":%q}}`, decision),
			}},
		}
	}
	priorWorkflow := run("previous-workflow", 1, -90*time.Minute, 29_000, "route")
	stale := run("earlier-before-edit", 2, -45*time.Minute, 21_000, "route")
	before := run("latest-before-edit", 2, -time.Minute, 12_000, "route")
	boundary := run("started-at-edit", 2, 0, 4_800, "drop")
	boundary.Artifacts[0].Attempt = 2
	// A delayed snapshot from the first attempt arrives after the retry artifact.
	boundary.Artifacts = append(boundary.Artifacts, domain.Artifact{
		Path: "out/triage.json", Attempt: 1, Content: `{"result":{"decision":"route"}}`,
	})
	pending := run("newer-in-progress", 2, time.Minute, 32_000, "route")
	pending.Status = "running"
	runs := []domain.Run{stale, pending, before, priorWorkflow, boundary}

	assertion, err := ValidateSOPAssertion(domain.EvoSOPAssertion{
		Kind: domain.EvoAssertJSONField, Enabled: true,
		Path: "triage.json", FieldPath: "$.result.decision", ExpectedValue: "route",
	})
	if err != nil {
		t.Fatal(err)
	}
	assertions := []domain.EvoSOPAssertion{assertion}
	baseline := ComputeSOPScoreBaseline(runs, 1)
	points := BuildSOPVersionsWithScorer(wf, runs, baseline, assertions, 1)
	edit := domain.EvoSOPExternalEdit{
		AssetKind: domain.EvoAssetAgent, AssetID: "router", AssetName: "Ticket router",
		Source: domain.EvoVersionManual, Version: 3, CreatedAt: editTime,
	}
	asset := domain.EvoSOPAssetRef{
		Kind: edit.AssetKind, ID: edit.AssetID, Name: edit.AssetName, CurrentVersion: edit.Version,
	}
	versions := []domain.AssetVersion{
		{Version: 3, Source: domain.EvoVersionManual, CreatedAt: editTime, Hash: domain.ContentHash("v3")},
		{Version: 2, Source: domain.EvoVersionChatbot, CreatedAt: editTime.Add(-20 * time.Minute), Hash: domain.ContentHash("v2")},
		{Version: 1, Source: domain.EvoVersionBaseline, CreatedAt: editTime.Add(-60 * time.Minute), Hash: domain.ContentHash("v1")},
	}

	type row struct {
		version  string
		current  bool
		source   string
		rollback int
		tokens   int64
		runs     int
		passed   int
	}
	for _, tt := range []struct {
		name string
		rows []domain.EvoSOPVersionPoint
		want []row
	}{
		{
			name: "external edit uses the inclusive time boundary",
			rows: SplitSOPVersionsWithExternalEditsWithScorer(wf, points, runs, baseline, assertions, []domain.EvoSOPExternalEdit{edit}, 1),
			want: []row{
				{version: "v1", tokens: 29_000, runs: 1, passed: 1},
				{version: "v2", rollback: 2, tokens: 12_000, runs: 1, passed: 1},
				{version: "v2 · 手动", current: true, source: domain.EvoVersionManual, tokens: 4_800, runs: 1},
			},
		},
		{
			name: "exact pin overrides time and leaves the unrun current version empty",
			rows: SplitSOPVersionsByAssetHistoryWithScorer(wf, points, runs, baseline, assertions, asset, versions, map[string]int{boundary.ID: 2}, 1),
			want: []row{
				{version: "v1", tokens: 29_000, runs: 1, passed: 1},
				{version: "v2 · 角色 v1", source: domain.EvoVersionBaseline, rollback: 1, tokens: 21_000, runs: 1, passed: 1},
				{version: "v2 · Chatbot v2", source: domain.EvoVersionChatbot, rollback: 2, tokens: 4_800, runs: 1},
				{version: "v2 · 手动 v3", source: domain.EvoVersionManual, current: true},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.rows) != len(tt.want) {
				t.Fatalf("version rows = %+v, want %d rows", tt.rows, len(tt.want))
			}
			for i, want := range tt.want {
				point := tt.rows[i]
				m := point.Metrics
				got := row{
					version: point.Version, current: point.Current, source: point.Source,
					rollback: point.RollbackVersion, tokens: m.TotalTokens, runs: m.Runs, passed: m.AssertionPassed,
				}
				if got != want {
					t.Errorf("row %d = %+v, want %+v", i, got, want)
				}
				if (point.Current || point.RollbackVersion > 0) && (point.AssetID != edit.AssetID || point.AssetKind != edit.AssetKind) {
					t.Errorf("row %q refers to the wrong asset: %+v", point.Version, point)
				}
				if want.runs == 0 {
					if m.Score != nil || m.AssertionChecked != 0 || m.AssertionPassRate != nil {
						t.Errorf("empty row %q reported a measured outcome: %+v", point.Version, m)
					}
					continue
				}
				if m.Score == nil || m.ScoredRuns != want.runs || m.ScoreSource != "process_v1" || !m.BaselineReady {
					t.Errorf("row %q lost the frozen process baseline: %+v", point.Version, m)
				}
				if m.CleanCount != want.runs || m.AssertionChecked != want.runs || m.AssertionPassRate == nil || *m.AssertionPassRate != float64(want.passed)/float64(want.runs) {
					t.Errorf("row %q reported incorrect run and assertion outcomes: %+v", point.Version, m)
				}
			}
		})
	}
}

func TestSOPAssertionHistoryPausesOnlyWhenRecentCleanRunsAllFail(t *testing.T) {
	rule, err := ValidateSOPAssertion(domain.EvoSOPAssertion{
		Kind: domain.EvoAssertOutputRegex, Name: "Require a delivery receipt",
		Enabled: true, Contains: []string{"Receipt"}, Regex: `Receipt: [A-Z]{2}-[0-9]{3}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run := func(id, text string) domain.Run {
		return domain.Run{
			ID: id, Status: "succeeded",
			Nodes: map[string]*domain.NodeRun{"delivery": {Status: "succeeded", Output: text}},
		}
	}
	replay := run("replay", "Receipt: OK-123")
	replay.ExecutionContext = domain.TelemetryContext{Purpose: domain.RunPurposeEvolutionReplay}
	reworked := run("reworked", "Receipt: OK-123")
	reworked.Nodes["delivery"].ReworkCount = 1
	failed := run("failed", "Receipt: OK-123")
	failed.Status = "failed"
	runs := []domain.Run{
		replay, reworked, failed,
		run("clean-1", "Delivery completed"),
		run("clean-2", "Receipt: unavailable"),
		run("clean-3", "Receipt: pending"),
		run("clean-4", "Delivery completed"),
		run("clean-5", "Delivery completed"),
		run("older-pass", "Receipt: OK-123"),
	}
	disabled := domain.EvoSOPAssertion{
		Kind: domain.EvoAssertArtifactExists, Name: "Disabled receipt file", Path: "disabled.pdf",
	}
	golden := domain.EvoSOPAssertion{
		Kind: domain.EvoAssertArtifactExists, Name: "Golden receipt file", Path: "golden.pdf",
		Enabled: true, SampleRunID: "clean-1",
	}
	rules := []domain.EvoSOPAssertion{disabled, golden, rule}

	bt := BacktestAssertion(rule, runs)
	if bt.AllPassed || bt.TestedRuns != 5 || bt.PassedRuns != 0 || len(bt.Details) != 3 {
		t.Fatalf("backtest = %+v, want 0/5 and the first three failures", bt)
	}
	for i, detail := range bt.Details {
		if prefix := fmt.Sprintf("clean-%d: ", i+1); !strings.HasPrefix(detail, prefix) {
			t.Errorf("failure %d = %q, want prefix %q", i, detail, prefix)
		}
	}
	if !strings.Contains(bt.Details[0], "未包含") || !strings.Contains(bt.Details[1], "未匹配正则") {
		t.Errorf("backtest must distinguish missing text from malformed receipts: %+v", bt.Details)
	}
	reason := DiagnoseUnsatisfiableAssertions(rules, runs)
	if !strings.Contains(reason, rule.Name) || !strings.Contains(reason, "0/5") {
		t.Errorf("pause reason = %q, want the global rule name and 0/5", reason)
	}

	withRecentPass := append([]domain.Run{run("new-clean-pass", "Receipt: OK-123")}, runs...)
	if mixed := BacktestAssertion(rule, withRecentPass); mixed.AllPassed || mixed.TestedRuns != 5 || mixed.PassedRuns != 1 {
		t.Errorf("mixed backtest = %+v, want 1/5", mixed)
	}
	if reason := DiagnoseUnsatisfiableAssertions(rules, withRecentPass); reason != "" {
		t.Errorf("mixed outcomes, a disabled rule, and a sample-scoped failure should not pause evolution: %q", reason)
	}
	if reason := DiagnoseUnsatisfiableAssertions(rules, runs[:3]); reason != "" {
		t.Errorf("absence of eligible evidence should not pause evolution: %q", reason)
	}
}

func TestSOPAssertionReportsSeparateGateAndCommandFailures(t *testing.T) {
	gate := ParseAssertionFromSentence("门禁必须通过", nil)
	command := ParseAssertionFromSentence("命令的退出码必须为 0", nil)
	if len(gate) != 1 || gate[0].Kind != domain.EvoAssertGateVerdict || len(command) != 1 || command[0].Kind != domain.EvoAssertCommandExit {
		t.Fatalf("unexpected assertion compilation: gate=%+v command=%+v", gate, command)
	}
	rules := []domain.EvoSOPAssertion{gate[0], command[0]}
	for _, tt := range []struct {
		name       string
		runStatus  string
		node       domain.NodeRun
		wantPassed int
		gateDetail string
		exitDetail string
	}{
		{
			name: "successful checks", runStatus: "succeeded",
			node:       domain.NodeRun{Status: "succeeded", GateResult: &domain.GateResult{Decision: " PASS "}},
			wantPassed: 2, gateDetail: "所有门禁节点均通过", exitDetail: "退出码均为 0",
		},
		{
			name: "gate rejected delivery before the run settles", runStatus: "running",
			node:       domain.NodeRun{Status: "running", GateResult: &domain.GateResult{Decision: " FAIL ", Reason: "receipt signature mismatch"}},
			wantPassed: 0, gateDetail: "门禁结论为 fail", exitDetail: "receipt signature mismatch",
		},
		{
			name: "command failure recorded before the run settles", runStatus: "running",
			node:       domain.NodeRun{Status: "failed", Error: "receipt was not written", GateResult: &domain.GateResult{Decision: "pass"}},
			wantPassed: 1, gateDetail: "所有门禁节点均通过", exitDetail: "receipt was not written",
		},
		{
			name: "canceled run cannot satisfy either check", runStatus: "cancelled",
			node:       domain.NodeRun{Status: "succeeded", GateResult: &domain.GateResult{Decision: "pass"}},
			wantPassed: 0, gateDetail: "运行终态失败或取消", exitDetail: "运行终态失败或取消",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := domain.Run{
				ID: "receipt-workflow-run", Status: tt.runStatus,
				Nodes: map[string]*domain.NodeRun{"receipt": &tt.node, "skipped": nil},
			}
			rep := EvaluateRunAssertions(run, rules)
			if !rep.Configured || rep.Total != 2 || rep.Passed != tt.wantPassed || rep.AllPassed != (tt.wantPassed == 2) || len(rep.Results) != 2 {
				t.Fatalf("assertion report = %+v, want %d/2 passed", rep, tt.wantPassed)
			}
			if result := rep.Results[0]; result.AssertionID != rules[0].ID || result.Passed != (tt.wantPassed >= 1) || !strings.Contains(result.Detail, tt.gateDetail) {
				t.Errorf("gate result = %+v, want diagnostic containing %q", result, tt.gateDetail)
			}
			if result := rep.Results[1]; result.AssertionID != rules[1].ID || result.Passed != (tt.wantPassed == 2) || !strings.Contains(result.Detail, tt.exitDetail) {
				t.Errorf("command result = %+v, want diagnostic containing %q", result, tt.exitDetail)
			}
		})
	}
}
