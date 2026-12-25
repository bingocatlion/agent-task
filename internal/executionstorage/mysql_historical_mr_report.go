// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
)

// ErrFrozenHistoricalMRArchive marks missing or inconsistent source evidence.
var ErrFrozenHistoricalMRArchive = errors.New("historical MR archive verification failed")

// ProjectFrozenHistoricalMRReport counts observations from a verified source
// archive. A ledger observation does not establish a current provider or Run
// attribution, so this projection always describes the frozen source scope.
func ProjectFrozenHistoricalMRReport(history MySQLMongoProjectHistory, filter domain.AnalyticsFilter) (domain.BusinessHistoricalMRReport, error) {
	var zero domain.BusinessHistoricalMRReport
	if history.ProjectID == "" || !HasMySQLMongoIssueRoster(history.IssueRosterVersion) || history.IssueIDs == nil {
		return zero, fmt.Errorf("%w: historical MR report requires a verified Issue roster", ErrFrozenHistoricalMRArchive)
	}
	location := time.UTC
	if filter.TimeZone != "" {
		var err error
		location, err = time.LoadLocation(filter.TimeZone)
		if err != nil {
			return zero, err
		}
	}
	grain := strings.ToLower(strings.TrimSpace(filter.Grain))
	if grain == "" {
		grain = "day"
	}
	switch grain {
	case "day", "week", "month", "all":
	default:
		return zero, errors.New("unsupported historical MR metric grain")
	}
	metrics := domain.BusinessHistoricalMRReport{
		Scope: domain.FrozenSourceMRReportScope, ProjectID: history.ProjectID,
		From: filter.From.UTC(), To: filter.To.UTC(), Grain: grain, TimeZone: location.String(), IssueCount: len(history.IssueIDs),
		Trend: []domain.BusinessHistoricalMRPoint{},
	}
	dates := make(map[string]int)
	for _, row := range history.MR {
		if _, found := slices.BinarySearch(history.IssueIDs, row.IssueID); row.ProjectID != history.ProjectID || !found {
			return zero, fmt.Errorf("%w: historical MR observation is outside the verified Issue roster", ErrFrozenHistoricalMRArchive)
		}
		mr := domain.MRDeliveryState{IssueID: row.IssueID}
		if row.State.Valid {
			mr.State = row.State.String
		}
		if row.MergedAt.Valid {
			mr.MergedAt = row.MergedAt.Time
		}
		switch analyticsreport.ClassifyBusinessMergeClock(mr, filter) {
		case analyticsreport.BusinessMergeMissingTime:
			metrics.MergedMRsMissingTime++
		case analyticsreport.BusinessMergeInWindow:
			metrics.MergedMRs++
			dates[analyticsreport.TrendBucket(mr.MergedAt.In(location), grain)]++
		}
	}
	for _, date := range slices.Sorted(maps.Keys(dates)) {
		metrics.Trend = append(metrics.Trend, domain.BusinessHistoricalMRPoint{Date: date, MergedMRs: dates[date]})
	}
	return metrics, nil
}
