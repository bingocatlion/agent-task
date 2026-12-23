// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func projectFrozenInsightReport(projectID string, filter domain.AnalyticsFilter, archive []executionstorage.MySQLMongoHistoricalInsight,
	coverage executionstorage.MySQLMongoFrozenInsightCoverage,
) (domain.BusinessHistoricalInsightReport, error) {
	var zero domain.BusinessHistoricalInsightReport
	loc, err := time.LoadLocation(filter.TimeZone)
	if err != nil || len(archive) != coverage.ExecutionCount {
		return zero, errors.New("the Insight observations do not match their verified complete coverage")
	}
	result := domain.BusinessHistoricalInsightReport{
		Scope: domain.FrozenSourceInsightReportScope, ProjectID: projectID, From: filter.From.UTC(), To: filter.To.UTC(),
		Grain: filter.Grain, TimeZone: loc.String(), SourceCount: coverage.SourceCount,
		Trend: []domain.BusinessHistoricalInsightPoint{},
	}
	points := map[string]domain.BusinessHistoricalInsightPoint{}
	for _, entry := range archive {
		row := entry.Observation
		if row.ProjectID != projectID {
			return zero, errors.New("archived Insight execution is outside the verified project")
		}
		if !businessReportTimeInWindow(row.Value.FinishedAt, filter) {
			continue
		}
		date := analyticsreport.TrendBucket(row.Value.FinishedAt.In(loc), filter.Grain)
		point := points[date]
		point.Date = date
		for _, usage := range row.Value.Usage {
			if usage.InputTokens < 0 || usage.OutputTokens < 0 || usage.InputTokens > math.MaxInt64-usage.OutputTokens ||
				usage.InputTokens+usage.OutputTokens > math.MaxInt64-result.TotalTokens {
				return zero, errors.New("archived Insight usage contains unrepresentable token totals")
			}
			tokens := usage.InputTokens + usage.OutputTokens
			point.Tokens += tokens
			result.TotalTokens += tokens
		}
		point.Executions++
		result.ExecutionCount++
		points[date] = point
	}
	for _, point := range points {
		result.Trend = append(result.Trend, point)
	}
	slices.SortFunc(result.Trend, func(a, b domain.BusinessHistoricalInsightPoint) int { return strings.Compare(a.Date, b.Date) })
	return result, nil
}
