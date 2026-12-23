// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

const (
	MySQLMongoIssueRosterVersion = 1
	mysqlMongoIssueRosterScope   = "source-project-current-issue-addresses"
	mysqlMongoIssueRosterFooter  = "issue_roster_coverage"
	mysqlMongoIssueRosterRow     = "issue_roster_address"
	mysqlMongoMaxIssueRoster     = 10_000
)

// collectIssueRoster records only addresses in the frozen MySQL project.
// The shared snapshot commit checks that issues is an InnoDB base table.
// The JSON predicate catches canonical payloads claiming this project even
// when a conflicting relational project would exclude them from the index.
func (b *mysqlMongoProjectExportBuilder) collectIssueRoster(ctx context.Context, project *mysqlFrozenMigrationProject) error {
	projectID := project.project.ID
	if !validIssueRosterID(projectID) {
		return errors.New("MySQL Issue roster requires an exact original project ID")
	}
	rows, err := project.tx.QueryContext(ctx, `SELECT id, project_id,
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.id')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.id')), NULL),
		IF(JSON_TYPE(JSON_EXTRACT(payload, '$.projectId')) = 'STRING', JSON_UNQUOTE(JSON_EXTRACT(payload, '$.projectId')), NULL)
		FROM issues
		WHERE project_id = ? OR CAST(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.projectId')) AS BINARY) = CAST(? AS BINARY)
		ORDER BY CAST(id AS BINARY) LIMIT ?`, projectID, projectID, mysqlMongoMaxIssueRoster+1)
	if err != nil {
		return errors.New("could not read the scoped MySQL Issue roster")
	}
	defer rows.Close()
	b.rootID = ""
	count := 0
	previous := ""
	for rows.Next() {
		var id string
		var owningProject, payloadID, payloadProject sql.NullString
		if err := rows.Scan(&id, &owningProject, &payloadID, &payloadProject); err != nil {
			return errors.New("could not decode a scoped MySQL Issue roster row")
		}
		if count == mysqlMongoMaxIssueRoster {
			return errors.New("MySQL Issue roster exceeds its complete coverage bound")
		}
		if !validIssueRosterID(id) || id <= previous || !owningProject.Valid || owningProject.String != projectID ||
			!payloadID.Valid || payloadID.String != id || !payloadProject.Valid || payloadProject.String != projectID {
			return errors.New("MySQL Issue roster lacks exact original Issue identity or project ownership")
		}
		if err := b.row(mysqlMongoIssueRosterRow, id, projectID); err != nil {
			return err
		}
		previous = id
		count++
	}
	if rows.Err() != nil {
		return errors.New("could not complete the scoped MySQL Issue roster scan")
	}
	if err := b.row(mysqlMongoIssueRosterFooter, projectID, MySQLMongoIssueRosterVersion, mysqlMongoIssueRosterScope, count); err != nil {
		return err
	}
	b.snapshot.Plan.IssueRosterVersion = MySQLMongoIssueRosterVersion
	b.snapshot.Plan.Counts.IssueRosterRows = count
	return nil
}

func validIssueRosterID(id string) bool {
	return id != "" && strings.TrimSpace(id) == id && utf8.ValidString(id)
}

// HasMySQLMongoIssueRoster identifies the archives that attest to every
// original Issue address regardless of whether lifecycle evidence is present.
func HasMySQLMongoIssueRoster(version int) bool {
	return version == MySQLMongoIssueRosterVersion || version == MySQLMongoIssueReportHistoryVersion
}

func readMySQLMongoIssueRoster(projectID string, version, count int, rows []MySQLMongoProofRow) ([]MySQLMongoProofRow, []string, []MySQLMongoHistoricalIssueReport, error) {
	if version != 0 && !HasMySQLMongoIssueRoster(version) ||
		count < 0 || count > mysqlMongoMaxIssueRoster || version == 0 && count != 0 ||
		version != 0 && (len(rows) <= count || !validIssueRosterID(projectID)) {
		return nil, nil, nil, errors.New("invalid MongoDB migration Issue roster coverage")
	}
	first := len(rows)
	if version != 0 {
		first -= count + 1
	}
	for _, row := range rows[:first] {
		if row.Kind == mysqlMongoIssueRosterFooter || row.Kind == mysqlMongoIssueRosterRow || row.Kind == mysqlMongoIssueReportHistoryRow {
			return nil, nil, nil, errors.New("MongoDB migration journal has Issue roster evidence outside its declared archive")
		}
	}
	if version == 0 {
		return rows, nil, nil, nil
	}
	scope, kind := mysqlMongoIssueRosterScope, mysqlMongoIssueRosterRow
	var reports []MySQLMongoHistoricalIssueReport
	if version == MySQLMongoIssueReportHistoryVersion {
		scope, kind = mysqlMongoIssueReportHistoryScope, mysqlMongoIssueReportHistoryRow
		reports = make([]MySQLMongoHistoricalIssueReport, 0, count)
	}
	footer := rows[len(rows)-1]
	exact, err := json.Marshal([]any{version, scope, count})
	if err != nil || footer.Kind != mysqlMongoIssueRosterFooter || footer.ID != projectID || !bytes.Equal(footer.Encoded, exact) {
		return nil, nil, nil, errors.New("MongoDB migration journal lacks exact original Issue roster coverage")
	}
	projectCell, err := json.Marshal([]string{projectID})
	if err != nil {
		return nil, nil, nil, err
	}
	ids := make([]string, 0, count)
	previous := ""
	for _, row := range rows[first : len(rows)-1] {
		if row.Kind != kind || !validIssueRosterID(row.ID) || row.ID <= previous {
			return nil, nil, nil, errors.New("MongoDB migration journal has mismatched original Issue roster identity or scope")
		}
		if reports != nil {
			var tuple []MySQLMongoHistoricalIssueReport
			if err := json.Unmarshal(row.Encoded, &tuple); err != nil || len(tuple) != 1 || tuple[0].ID != row.ID || tuple[0].ProjectID != projectID {
				return nil, nil, nil, errors.New("MongoDB migration journal has mismatched frozen Issue report identity or scope")
			}
			exact, err := json.Marshal(tuple)
			if err != nil || !bytes.Equal(row.Encoded, exact) {
				return nil, nil, nil, errors.New("MongoDB migration journal has noncanonical frozen Issue report evidence")
			}
			for _, mr := range tuple[0].MRs {
				if !mr.valid() {
					return nil, nil, nil, errors.New("MongoDB migration journal has invalid frozen Issue MR reference")
				}
			}
			reports = append(reports, tuple[0])
		} else if !bytes.Equal(row.Encoded, projectCell) {
			return nil, nil, nil, errors.New("MongoDB migration journal has mismatched original Issue roster project")
		}
		ids = append(ids, row.ID)
		previous = row.ID
	}
	return rows[:first], ids, reports, nil
}
