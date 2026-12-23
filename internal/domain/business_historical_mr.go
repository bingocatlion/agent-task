// SPDX-License-Identifier: GPL-3.0-only

package domain

import "time"

const FrozenSourceMRReportScope = "frozen-source-project-issue-linked-mr-ledger"

// BusinessHistoricalMRReport contains counts from one authorized frozen
// source project. IssueCount covers its original roster. The date window
// applies to the merged rows with an original merge timestamp.
type BusinessHistoricalMRReport struct {
	Scope                string                      `json:"scope"`
	ProjectID            string                      `json:"projectId"`
	From                 time.Time                   `json:"from"`
	To                   time.Time                   `json:"to"`
	Grain                string                      `json:"grain"`
	TimeZone             string                      `json:"timeZone"`
	IssueCount           int                         `json:"issueCount"`
	MergedMRs            int                         `json:"mergedMrs"`
	MergedMRsMissingTime int                         `json:"mergedMrsMissingTime"`
	Trend                []BusinessHistoricalMRPoint `json:"trend"`
}

type BusinessHistoricalMRPoint struct {
	Date      string `json:"date"`
	MergedMRs int    `json:"mergedMrs"`
}
