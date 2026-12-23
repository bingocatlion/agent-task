// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	MySQLMongoMRHistoryVersion           = 1
	MySQLMongoMRLineageVersion           = 2
	MySQLMongoMRRepositoryAnchorsVersion = 3
	mysqlMongoMRRepositoryAnchorsScope   = "source-project-mr-and-repository-anchor-census"
	mysqlMongoMRLineageScope             = "source-project-issue-linked-mr-state-and-repository-reference"
	mysqlMongoMRHistoryScope             = "source-project-issue-linked-mr-state"
	mysqlMongoMRHistoryHeader            = "mr_history_coverage"
	mysqlMongoMRHistoryRow               = "mr_history_observation"
	mysqlMongoMaxMRHistoryRows           = 10_000
)

// mysqlMongoMRHistoryState holds the relational cells as stored. In particular,
// merging, polling, and registration timestamps have different meanings.
type mysqlMongoMRHistoryState struct {
	ProjectID    string
	IssueID      string
	MRProject    string
	MRIID        int64
	URL          sql.NullString
	State        sql.NullString
	TargetBranch sql.NullString
	RegisteredBy sql.NullInt64
	MergedAt     sql.NullTime
	CheckedAt    sql.NullTime
	CreatedAt    sql.NullTime
	UpdatedAt    sql.NullTime
}

func (s mysqlMongoMRHistoryState) key() string {
	return strconv.Itoa(len(s.MRProject)) + ":" + s.MRProject + ":" + strconv.FormatInt(s.MRIID, 10)
}

func (s mysqlMongoMRHistoryState) compare(other mysqlMongoMRHistoryState) int {
	return cmp.Or(cmp.Compare(s.MRProject, other.MRProject), cmp.Compare(s.MRIID, other.MRIID))
}

func (s mysqlMongoMRHistoryState) valid(projectID string) bool {
	if s.ProjectID != projectID || !validMRHistoryIdentity(projectID) ||
		!validMRHistoryIdentity(s.IssueID) || !validMRHistoryIdentity(s.MRProject) || s.MRIID <= 0 {
		return false
	}
	for _, field := range []sql.NullString{s.URL, s.State, s.TargetBranch} {
		if (!field.Valid && field.String != "") || !utf8.ValidString(field.String) {
			return false
		}
	}
	if !s.RegisteredBy.Valid && s.RegisteredBy.Int64 != 0 {
		return false
	}
	for _, cell := range []sql.NullTime{s.MergedAt, s.CheckedAt, s.CreatedAt, s.UpdatedAt} {
		if !cell.Valid && !cell.Time.IsZero() {
			return false
		}
	}
	return true
}

func validMRHistoryIdentity(id string) bool {
	return id != "" && strings.TrimSpace(id) == id && utf8.ValidString(id)
}

func (b *mysqlMongoProjectExportBuilder) collectMRHistory(ctx context.Context, project *mysqlFrozenMigrationProject, history MySQLMongoOfflineHistory) error {
	includeLineage := history.MRLineage || history.MRRepositoryAnchors
	// Retain the source's indexed project and Issue joins. Recheck both byte
	// identities below so permissive source collations cannot bind a case alias.
	rows, err := project.tx.QueryContext(ctx, `SELECT issue.project_id, issue.id, mr.issue_id,
		COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(issue.payload, '$.projectId')), 'null'), ''),
		mr.mr_project, mr.mr_iid, mr.mr_url, mr.state, mr.target_branch,
		mr.registered_by, mr.merged_at, mr.checked_at, mr.created_at, mr.updated_at
		FROM mr_delivery_states AS mr JOIN issues AS issue ON issue.id = mr.issue_id
		WHERE issue.project_id = ?
		ORDER BY CAST(mr.mr_project AS BINARY), mr.mr_iid
		LIMIT ?`, project.project.ID, mysqlMongoMaxMRHistoryRows+1)
	if err != nil {
		return errors.New("could not read the scoped MySQL MR history")
	}
	defer rows.Close()
	var previous mysqlMongoMRHistoryState
	var observations []mysqlMongoMRHistoryState
	count := 0
	b.rootID = ""
	for rows.Next() {
		var state mysqlMongoMRHistoryState
		var issueRef, issuePayloadProject string
		if err := rows.Scan(&state.ProjectID, &state.IssueID, &issueRef, &issuePayloadProject,
			&state.MRProject, &state.MRIID, &state.URL, &state.State, &state.TargetBranch, &state.RegisteredBy,
			&state.MergedAt, &state.CheckedAt, &state.CreatedAt, &state.UpdatedAt); err != nil {
			return errors.New("could not decode a scoped MySQL MR history row")
		}
		if count == mysqlMongoMaxMRHistoryRows || !state.valid(project.project.ID) ||
			issueRef != state.IssueID || (issuePayloadProject != "" && issuePayloadProject != state.ProjectID) ||
			(count != 0 && previous.compare(state) >= 0) {
			return errors.New("MySQL MR history exceeds its bound or lacks exact original Issue ownership")
		}
		if includeLineage {
			observations = append(observations, state)
		} else if err := b.row(mysqlMongoMRHistoryRow, state.key(), state); err != nil {
			return err
		}
		count++
		previous = state
	}
	if rows.Err() != nil {
		return errors.New("could not complete the scoped MySQL MR history scan")
	}
	if err := rows.Close(); err != nil {
		return errors.New("could not close the scoped MySQL MR history scan")
	}
	// The SELECT acquired a metadata lock that lasts through the snapshot.
	// A nontransactional ledger cannot contribute a repeatable, even empty,
	// archive to the other reads performed in this transaction.
	var transactional bool
	err = project.tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'mr_delivery_states'
			AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB')`).Scan(&transactional)
	if err != nil || !transactional {
		return errors.New("MySQL MR history requires an InnoDB source table")
	}
	version, scope := MySQLMongoMRHistoryVersion, mysqlMongoMRHistoryScope
	if includeLineage {
		version, scope = MySQLMongoMRLineageVersion, mysqlMongoMRLineageScope
		if history.MRRepositoryAnchors {
			version, scope = MySQLMongoMRRepositoryAnchorsVersion, mysqlMongoMRRepositoryAnchorsScope
		}
		if err := b.collectMRLineage(ctx, project, observations, history.MRRepositoryAnchors); err != nil {
			return err
		}
	}
	if err := b.row(mysqlMongoMRHistoryHeader, project.project.ID, version, scope, count); err != nil {
		return err
	}
	b.snapshot.Plan.MRHistoryVersion = version
	b.snapshot.Plan.Counts.MRHistoryRows = count
	return nil
}

// VerifyMySQLMongoMRHistoryProof validates the exact archive trailer from a
// separately read stage journal. The caller also verifies the source digest.
func VerifyMySQLMongoMRHistoryProof(projectID string, version, expected int, rows []MySQLMongoProofRow) error {
	return verifyMySQLMongoMRHistoryProof(projectID, version, expected, rows, nil)
}

func verifyMySQLMongoMRHistoryProof(projectID string, version, expected int, rows []MySQLMongoProofRow, collect func(mysqlMongoMRHistoryState, *MySQLMongoMRSourceLineage, *MySQLMongoMRRepositoryAnchor)) error {
	if version == 0 {
		for _, row := range rows {
			if row.Kind == mysqlMongoMRHistoryHeader || row.Kind == mysqlMongoMRHistoryRow {
				return errors.New("unexpected MR history in an unversioned MongoDB migration receipt")
			}
		}
		if expected == 0 {
			return nil
		}
	}
	var scope string
	switch version {
	case MySQLMongoMRHistoryVersion:
		scope = mysqlMongoMRHistoryScope
	case MySQLMongoMRLineageVersion:
		scope = mysqlMongoMRLineageScope
	case MySQLMongoMRRepositoryAnchorsVersion:
		scope = mysqlMongoMRRepositoryAnchorsScope
	default:
		return errors.New("invalid MongoDB migration MR history coverage")
	}
	if expected < 0 || expected > mysqlMongoMaxMRHistoryRows || len(rows) <= expected {
		return errors.New("invalid MongoDB migration MR history coverage")
	}
	first := len(rows) - expected - 1
	for _, row := range rows[:first] {
		if row.Kind == mysqlMongoMRHistoryHeader || row.Kind == mysqlMongoMRHistoryRow {
			return errors.New("MongoDB migration journal has MR history outside its declared archive")
		}
	}
	var previous mysqlMongoMRHistoryState
	for i, row := range rows[first : len(rows)-1] {
		if row.Kind != mysqlMongoMRHistoryRow {
			return errors.New("MongoDB migration journal has a mismatched MR history identity or scope")
		}
		state, lineage, anchor, err := readMySQLMongoMRHistoryObservation(version, row.Encoded)
		if err != nil {
			return err
		}
		if !state.valid(projectID) || state.key() != row.ID || (i != 0 && previous.compare(state) >= 0) {
			return errors.New("MongoDB migration journal has a mismatched MR history identity or scope")
		}
		previous = state
		if collect != nil {
			collect(state, lineage, anchor)
		}
	}
	coverage := rows[len(rows)-1]
	exact, err := json.Marshal([]any{version, scope, expected})
	if err != nil || coverage.Kind != mysqlMongoMRHistoryHeader || coverage.ID != projectID || !bytes.Equal(coverage.Encoded, exact) {
		return errors.New("MongoDB migration journal lacks exact original MR history coverage")
	}
	return nil
}

func readMySQLMongoMRHistoryObservation(version int, encoded []byte) (mysqlMongoMRHistoryState,
	*MySQLMongoMRSourceLineage, *MySQLMongoMRRepositoryAnchor, error,
) {
	var state mysqlMongoMRHistoryState
	var lineage *MySQLMongoMRSourceLineage
	var anchor *MySQLMongoMRRepositoryAnchor
	var payload []json.RawMessage
	invalid := errors.New("MongoDB migration journal has unexpected MR history cells")
	if json.Unmarshal(encoded, &payload) != nil || len(payload) != version || json.Unmarshal(payload[0], &state) != nil {
		return state, nil, nil, invalid
	}
	cells := []any{state}
	if version >= MySQLMongoMRLineageVersion {
		if json.Unmarshal(payload[1], &lineage) != nil || lineage == nil || !lineage.valid(state.MRProject) {
			return state, nil, nil, invalid
		}
		cells = append(cells, lineage)
	}
	if version == MySQLMongoMRRepositoryAnchorsVersion {
		if json.Unmarshal(payload[2], &anchor) != nil || anchor == nil || !anchor.matchesObservation(state, *lineage) {
			return state, nil, nil, invalid
		}
		cells = append(cells, anchor)
	}
	exact, err := json.Marshal(cells)
	if err != nil || !bytes.Equal(encoded, exact) {
		return state, nil, nil, invalid
	}
	return state, lineage, anchor, nil
}
