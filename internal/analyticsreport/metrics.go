// Package analyticsreport computes aggregate metrics from domain evidence.
package analyticsreport

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// TrendBucket groups a timestamp in its supplied location.
func TrendBucket(at time.Time, grain string) string {
	switch strings.ToLower(strings.TrimSpace(grain)) {
	case "week":
		year, week := at.ISOWeek()
		return fmt.Sprintf("%d-W%02d", year, week)
	case "month", "all":
		return at.Format("2006-01")
	default:
		return at.Format("2006-01-02")
	}
}

// Percentile uses nearest rank without mutating the sample.
func Percentile(values []int64, pct int) int64 {
	if len(values) == 0 {
		return 0
	}
	copyValues := append([]int64(nil), values...)
	sort.Slice(copyValues, func(i, j int) bool { return copyValues[i] < copyValues[j] })
	index := (len(copyValues)*pct+99)/100 - 1
	if index < 0 {
		index = 0
	}
	if index >= len(copyValues) {
		index = len(copyValues) - 1
	}
	return copyValues[index]
}

// RunEndedAt prefers the latest terminal node timestamp to the run update time.
func RunEndedAt(run domain.Run, now time.Time) time.Time {
	switch run.Status {
	case "succeeded", "failed", "cancelled":
		end := time.Time{}
		for _, node := range run.Nodes {
			if node == nil || node.FinishedAt.IsZero() {
				continue
			}
			if end.IsZero() || node.FinishedAt.After(end) {
				end = node.FinishedAt
			}
		}
		if end.IsZero() {
			end = run.UpdatedAt
		}
		if end.IsZero() {
			return now
		}
		return end
	default:
		return now
	}
}
