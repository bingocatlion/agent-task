// SPDX-License-Identifier: GPL-3.0-only

package domain

import "time"

const FrozenSourceInsightReportScope = "frozen-source-project-insight-executions"

type BusinessHistoricalInsightReport struct {
	Scope          string                           `json:"scope"`
	ProjectID      string                           `json:"projectId"`
	From           time.Time                        `json:"from"`
	To             time.Time                        `json:"to"`
	Grain          string                           `json:"grain"`
	TimeZone       string                           `json:"timeZone"`
	SourceCount    int                              `json:"sourceCount"`
	ExecutionCount int                              `json:"executionCount"`
	TotalTokens    int64                            `json:"totalTokens"`
	Trend          []BusinessHistoricalInsightPoint `json:"trend"`
}

type BusinessHistoricalInsightPoint struct {
	Date       string `json:"date"`
	Executions int    `json:"executions"`
	Tokens     int64  `json:"tokens"`
}
