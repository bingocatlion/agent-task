// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"agentflow/internal/domain"
)

const (
	MySQLMongoIssueReportHistoryVersion = 2
	mysqlMongoIssueReportHistoryScope   = "source-project-current-issue-report-evidence"
	mysqlMongoIssueReportHistoryRow     = "issue_report_evidence"
	mysqlMongoMaxIssueReportPayload     = 1 << 20
)

// MySQLMongoHistoricalIssueReport is the frozen Issue contribution for a
// later report join. Its fields omit Issue contents, operation details, and
// URLs. Provider verification still determines whether an MR reached main.
type MySQLMongoHistoricalIssueReport struct {
	ID                     string
	ProjectID              string
	Status                 string
	CloseSource            string
	Kind                   string
	Source                 string
	TAPDID                 string
	AssigneeUserID         int64
	LatestTaskID           string
	CreatedAt              time.Time
	CompletedAt            time.Time
	ClarificationStartedAt time.Time
	DeliveryState          string
	DeliveryMRState        string
	DeliveryUpdatedAt      time.Time
	RepositoryIDs          []string
	Operations             []MySQLMongoHistoricalIssueOperation
	MRs                    []MySQLMongoHistoricalIssueMR
	UnresolvedMRReferences bool
}

type MySQLMongoHistoricalIssueOperation struct {
	Action string
	At     time.Time
}

type MySQLMongoHistoricalIssueMR struct {
	RepositoryID string
	MRProject    string
	MRIID        int
	State        string
	TargetBranch string
}

func projectMySQLMongoHistoricalIssueReport(id, projectID string, raw []byte) (MySQLMongoHistoricalIssueReport, error) {
	var issue domain.Issue
	if len(raw) == 0 || len(raw) > mysqlMongoMaxIssueReportPayload || json.Unmarshal(raw, &issue) != nil ||
		!validIssueRosterID(id) || !validIssueRosterID(projectID) || issue.ID != id || issue.ProjectID != projectID {
		return MySQLMongoHistoricalIssueReport{}, errors.New("MySQL Issue report evidence lacks exact original identity or project ownership")
	}
	report := MySQLMongoHistoricalIssueReport{
		ID: id, ProjectID: projectID, Status: issue.Status, CloseSource: issue.CloseSource, Kind: issue.Kind, Source: issue.Source,
		TAPDID: issue.RequirementTAPDID(), AssigneeUserID: issue.AssigneeUserID, LatestTaskID: issue.LatestTaskID,
		CreatedAt: issue.CreatedAt.UTC(), CompletedAt: issue.CompletedAt.UTC(), ClarificationStartedAt: issue.Clarification.StartedAt.UTC(),
		DeliveryState: issue.DeliveryState, DeliveryMRState: issue.DeliveryMRState, DeliveryUpdatedAt: issue.DeliveryUpdatedAt.UTC(),
		RepositoryIDs: issue.EffectiveRepositoryIDs(),
	}
	for _, op := range issue.Operations {
		report.Operations = append(report.Operations, MySQLMongoHistoricalIssueOperation{Action: op.Action, At: op.At.UTC()})
	}
	for _, ref := range issue.DeliveryMRList() {
		project, iid := ref.Project, ref.IID
		if ref.URL != "" {
			link, err := url.Parse(strings.TrimSpace(ref.URL))
			if err != nil || link.Scheme != "https" || link.Host == "" || link.User != nil || link.RawPath != "" {
				report.UnresolvedMRReferences = true
				continue
			}
			link.RawQuery, link.Fragment = "", ""
			urlProject, urlIID, _, ok := domain.ParseDeliveryMRURL(link.String())
			if !ok || (project != "" && project != urlProject) || (iid != 0 && iid != urlIID) {
				report.UnresolvedMRReferences = true
				continue
			}
			project, iid = urlProject, urlIID
		}
		mr := MySQLMongoHistoricalIssueMR{RepositoryID: ref.RepositoryID, MRProject: project, MRIID: iid, State: ref.State, TargetBranch: ref.TargetBranch}
		if !mr.valid() {
			report.UnresolvedMRReferences = true
			continue
		}
		report.MRs = append(report.MRs, mr)
	}
	return report, nil
}

func (mr MySQLMongoHistoricalIssueMR) valid() bool {
	return validMRHistoryIdentity(mr.MRProject) && mr.MRIID > 0 && len(mr.MRProject) <= 512 &&
		!strings.Contains(mr.MRProject, "://") && !strings.ContainsAny(mr.MRProject, "@?#\x00\r\n\t")
}

// collectIssueReportHistory is a separate opt-in proof version. In particular
// an already authorized address-only roster must replay the original bytes.
func (b *mysqlMongoProjectExportBuilder) collectIssueReportHistory(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	projectID := project.project.ID
	if !validIssueRosterID(projectID) {
		return errors.New("MySQL Issue report history requires an exact original project ID")
	}
	rows, err := project.tx.QueryContext(ctx, `SELECT id, project_id,
		CASE WHEN OCTET_LENGTH(payload) <= ? THEN payload END
		FROM issues
		WHERE project_id = ? OR CAST(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.projectId')) AS BINARY) = CAST(? AS BINARY)
		ORDER BY CAST(id AS BINARY) LIMIT ?`, mysqlMongoMaxIssueReportPayload, projectID, projectID, mysqlMongoMaxIssueRoster+1)
	if err != nil {
		return errors.New("could not read frozen MySQL Issue report history")
	}
	defer rows.Close()
	b.rootID = ""
	previous, count := "", 0
	for rows.Next() {
		var id string
		var owner sql.NullString
		var payload []byte
		if err := rows.Scan(&id, &owner, &payload); err != nil || count == mysqlMongoMaxIssueRoster ||
			id <= previous || owner != (sql.NullString{String: projectID, Valid: true}) {
			return errors.New("frozen MySQL Issue report history exceeds its coverage bound or has conflicting Issue ownership")
		}
		projection, err := projectMySQLMongoHistoricalIssueReport(id, projectID, payload)
		if err != nil {
			return err
		}
		if err := b.row(mysqlMongoIssueReportHistoryRow, id, projection); err != nil {
			return err
		}
		previous, count = id, count+1
	}
	if rows.Err() != nil || rows.Close() != nil {
		return errors.New("could not complete the frozen MySQL Issue report history scan")
	}
	if err := b.row(mysqlMongoIssueRosterFooter, projectID, MySQLMongoIssueReportHistoryVersion, mysqlMongoIssueReportHistoryScope, count); err != nil {
		return err
	}
	b.snapshot.Plan.IssueRosterVersion = MySQLMongoIssueReportHistoryVersion
	b.snapshot.Plan.Counts.IssueRosterRows = count
	return nil
}
