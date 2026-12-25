// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"
)

func TestMongoFrozenInsightProjectionPreservesOriginalScopeAndWindow(t *testing.T) {
	const project = "original-frozen-project"
	from := time.Date(2026, time.November, 1, 6, 59, 59, 999000000, time.UTC)
	to := time.Date(2026, time.November, 1, 9, 0, 0, 0, time.UTC)
	filter := domain.AnalyticsFilter{From: from, To: to, TimeZone: "America/Los_Angeles", Grain: "day"}
	archive := []executionstorage.MySQLMongoHistoricalInsight{
		frozenInsightReportFixture(project, "original-source-b", "producer-local-42", to,
			domain.InsightUsage{InputTokens: 11, OutputTokens: 7, CacheReadTokens: 5, ReasoningTokens: 2},
			domain.InsightUsage{InputTokens: 2, OutputTokens: 4, CacheWriteTokens: 1}),
		frozenInsightReportFixture(project, "original-source-a", "before", from.Add(-time.Nanosecond), domain.InsightUsage{InputTokens: 1000}),
		frozenInsightReportFixture(project, "original-source-a", "producer-local-42", from, domain.InsightUsage{InputTokens: 4, OutputTokens: 2}),
		frozenInsightReportFixture(project, "original-source-a", "during", to.Add(-time.Hour), domain.InsightUsage{InputTokens: 3, OutputTokens: 1}),
		frozenInsightReportFixture(project, "original-source-b", "after", to.Add(time.Nanosecond), domain.InsightUsage{InputTokens: 1000}),
	}
	coverage := executionstorage.MySQLMongoFrozenInsightCoverage{SourceCount: 3, ExecutionCount: len(archive)}
	result, err := executionstorage.ProjectFrozenInsightReport(project, filter, archive, coverage)
	want := domain.BusinessHistoricalInsightReport{
		Scope: domain.FrozenSourceInsightReportScope, ProjectID: project, From: from, To: to,
		Grain: filter.Grain, TimeZone: filter.TimeZone, SourceCount: 3, ExecutionCount: 3, TotalTokens: 34,
		Trend: []domain.BusinessHistoricalInsightPoint{
			{Date: "2026-10-31", Executions: 1, Tokens: 6},
			{Date: "2026-11-01", Executions: 2, Tokens: 28},
		},
	}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("original scoped identities, usage or inclusive transition window changed: %+v %v", result, err)
	}
	filter.From, filter.To = to.Add(2*time.Nanosecond), to.Add(time.Hour)
	result, err = executionstorage.ProjectFrozenInsightReport(project, filter, archive, coverage)
	if err != nil || result.SourceCount != coverage.SourceCount || result.ExecutionCount != 0 || result.TotalTokens != 0 ||
		result.Trend == nil || len(result.Trend) != 0 {
		t.Fatalf("an empty window lost the original source census: %+v %v", result, err)
	}
}

func TestMongoFrozenInsightProjectionRejectsIncompleteOrInvalidProof(t *testing.T) {
	const project = "original-frozen-project"
	at := time.Date(2026, time.October, 3, 8, 9, 10, 0, time.UTC)
	validFilter := domain.AnalyticsFilter{From: at, To: at.Add(48 * time.Hour), TimeZone: "UTC", Grain: "day"}
	validObservation := frozenInsightReportFixture(project, "source", "first", at, domain.InsightUsage{InputTokens: 17})
	for _, test := range []struct {
		name  string
		count int
		zone  string
		other executionstorage.MySQLMongoHistoricalInsight
		want  string
	}{
		{"missing archive row", 3, "UTC", validObservation, "verified complete coverage"},
		{"unknown reporting zone", 2, "Fixture/Invalid", validObservation, "verified complete coverage"},
		{"foreign execution outside window", 2, "UTC",
			frozenInsightReportFixture("foreign-project", "other", "outside", at.Add(-time.Hour), domain.InsightUsage{InputTokens: 5}), "outside the verified project"},
		{"negative archived input", 2, "UTC",
			frozenInsightReportFixture(project, "source", "negative-input", at, domain.InsightUsage{InputTokens: -1}), "unrepresentable token totals"},
		{"negative archived output", 2, "UTC",
			frozenInsightReportFixture(project, "source", "negative-output", at, domain.InsightUsage{OutputTokens: -1}), "unrepresentable token totals"},
		{"overflow on one usage entry", 2, "UTC",
			frozenInsightReportFixture(project, "source", "overflow-entry", at, domain.InsightUsage{InputTokens: math.MaxInt64, OutputTokens: 1}), "unrepresentable token totals"},
		{"overflow across reporting days", 2, "UTC",
			frozenInsightReportFixture(project, "source", "overflow-total", at.Add(24*time.Hour), domain.InsightUsage{InputTokens: math.MaxInt64}), "unrepresentable token totals"},
	} {
		t.Run(test.name, func(t *testing.T) {
			filter := validFilter
			filter.TimeZone = test.zone
			archive := []executionstorage.MySQLMongoHistoricalInsight{validObservation, test.other}
			coverage := executionstorage.MySQLMongoFrozenInsightCoverage{SourceCount: 1, ExecutionCount: test.count}
			got, err := executionstorage.ProjectFrozenInsightReport(project, filter, archive, coverage)
			if err == nil || !strings.Contains(err.Error(), test.want) || !reflect.DeepEqual(got, domain.BusinessHistoricalInsightReport{}) {
				t.Fatalf("invalid proof exposed partial historical usage: %+v %v", got, err)
			}
		})
	}
}

func frozenInsightReportFixture(project, source, execution string, completed time.Time, usage ...domain.InsightUsage) executionstorage.MySQLMongoHistoricalInsight {
	return executionstorage.MySQLMongoHistoricalInsight{Observation: insightstore.Execution{
		ProjectID: project, SourceID: source, ID: insightKey(source, execution),
		Value: domain.InsightExecution{ID: execution, ExternalExecutionID: execution, FinishedAt: completed, Usage: usage},
	}, ExecutionKey: insightKey(source, execution)}
}
