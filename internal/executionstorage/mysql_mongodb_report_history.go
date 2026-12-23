// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/insightstore"
)

// MySQLMongoHistoryProof identifies the source snapshot and archive coverage
// from the independently approved project stage.
type MySQLMongoHistoryProof struct {
	ProjectID               string
	ProjectVersion          int
	SourceSHA256            string
	MRVersion               int
	MRRowCount              int
	MRRepositoryAnchorCount int
	InsightVersion          int
	InsightRowCount         int
	IssueRosterVersion      int
	IssueRosterRowCount     int
}

// MySQLMongoProjectHistory preserves provenance independently of mutable
// target Issues and Insight sources. A zero version means there was no archive
// for that ledger. A nonzero version with zero rows is explicit empty coverage
// of that version's extraction scope.
type MySQLMongoProjectHistory struct {
	ProjectID           string
	SourceSHA256        string
	MRVersion           int
	MR                  []MySQLMongoHistoricalMR
	MRRepositoryAnchors []MySQLMongoMRRepositoryAnchor
	InsightVersion      int
	Insight             []MySQLMongoHistoricalInsight
	IssueRosterVersion  int
	// IssueIDs is the sorted roster at the source snapshot. All addresses are
	// owned by ProjectID, regardless of their current destination assignment.
	IssueIDs []string
	// IssueReports is non-nil only for verified report coverage. An empty
	// projection is meaningful only when the v2 roster footer proves it.
	IssueReports []MySQLMongoHistoricalIssueReport
}

// MySQLMongoHistoricalMR is an original Issue-linked row from MySQL.
// Its state and clocks describe the source ledger. They cannot stand in for a
// native provider poll, repository snapshot or confirmed delivery.
type MySQLMongoHistoricalMR struct {
	ProjectID    string
	IssueID      string
	MRProject    string
	MRIID        int64
	State        sql.NullString
	TargetBranch sql.NullString
	MergedAt     sql.NullTime
	CheckedAt    sql.NullTime
	Lineage      *MySQLMongoMRSourceLineage
}

// MySQLMongoHistoricalInsight preserves both same-source identity keys and
// the as-ingested user. A destination source with a new ID needs separate
// evidence of its relationship to this source before duplicate detection.
type MySQLMongoHistoricalInsight struct {
	Observation   insightstore.Execution
	ExecutionKey  string
	ContentSHA256 string
	ReceivedAt    time.Time
	URLOmitted    bool
}

// ReadMySQLMongoProjectHistory verifies the whole ordered source proof before
// decoding the archives. expected must come from the verified stage intent,
// outside the proof rows. Matching row shape alone cannot authorize the data.
func ReadMySQLMongoProjectHistory(expected MySQLMongoHistoryProof, rows []MySQLMongoProofRow) (MySQLMongoProjectHistory, error) {
	var zero MySQLMongoProjectHistory
	if expected.ProjectID == "" || strings.TrimSpace(expected.ProjectID) != expected.ProjectID ||
		!migrationDigestPattern.MatchString(expected.SourceSHA256) {
		return zero, errors.New("MongoDB migration history requires an exact approved source proof")
	}
	digest, err := HashMySQLMongoProjectRowsForVersion(expected.ProjectVersion, rows)
	if err != nil || digest != expected.SourceSHA256 {
		return zero, errors.New("MongoDB migration typed source proof differs from its receipt")
	}
	history := MySQLMongoProjectHistory{
		ProjectID: expected.ProjectID, SourceSHA256: expected.SourceSHA256,
		MRVersion: expected.MRVersion, InsightVersion: expected.InsightVersion,
		IssueRosterVersion: expected.IssueRosterVersion,
	}
	prefix, ids, issues, err := readMySQLMongoIssueRoster(expected.ProjectID, expected.IssueRosterVersion, expected.IssueRosterRowCount, rows)
	if err != nil {
		return zero, err
	}
	history.IssueIDs, history.IssueReports = ids, issues
	prefix, err = verifyMySQLMongoInsightHistoryProof(expected.ProjectID, expected.InsightVersion, expected.InsightRowCount, prefix,
		func(record mysqlMongoInsightHistoryExecution) {
			history.Insight = append(history.Insight, MySQLMongoHistoricalInsight{
				Observation: insightstore.Execution{ID: record.ID, SourceID: record.SourceID, ProjectID: record.ProjectID,
					UserID: record.UserID, Value: record.Execution},
				ExecutionKey: record.ExecutionKey, ContentSHA256: record.ContentSHA256,
				ReceivedAt: record.ReceivedAt, URLOmitted: record.URLOmitted,
			})
		})
	if err != nil {
		return zero, err
	}
	repositories := make(map[string]MySQLMongoMRRepositoryAnchor)
	remotes := make(map[string]string)
	var conflict bool
	err = verifyMySQLMongoMRHistoryProof(expected.ProjectID, expected.MRVersion, expected.MRRowCount, prefix,
		func(row mysqlMongoMRHistoryState, lineage *MySQLMongoMRSourceLineage, anchor *MySQLMongoMRRepositoryAnchor) {
			if anchor != nil {
				remote := anchor.Host + "/" + anchor.RemoteRepository
				if previous, found := repositories[anchor.RepositoryID]; found && previous != *anchor {
					conflict = true
				}
				if previous, found := remotes[remote]; found && previous != anchor.RepositoryID {
					conflict = true
				}
				repositories[anchor.RepositoryID], remotes[remote] = *anchor, anchor.RepositoryID
			}
			history.MR = append(history.MR, MySQLMongoHistoricalMR{
				ProjectID: row.ProjectID, IssueID: row.IssueID, MRProject: row.MRProject, MRIID: row.MRIID,
				State: row.State, TargetBranch: row.TargetBranch, MergedAt: row.MergedAt, CheckedAt: row.CheckedAt, Lineage: lineage,
			})
		})
	if err != nil {
		return zero, err
	}
	if history.MRVersion == MySQLMongoMRRepositoryAnchorsVersion {
		if conflict || len(repositories) != expected.MRRepositoryAnchorCount || !HasMySQLMongoIssueRoster(history.IssueRosterVersion) {
			return zero, errors.New("MongoDB migration MR repository anchors lack exact original scope")
		}
		for _, anchor := range repositories {
			history.MRRepositoryAnchors = append(history.MRRepositoryAnchors, anchor)
		}
		slices.SortFunc(history.MRRepositoryAnchors, func(a, b MySQLMongoMRRepositoryAnchor) int {
			return strings.Compare(a.RepositoryID, b.RepositoryID)
		})
	} else if expected.MRRepositoryAnchorCount != 0 {
		return zero, errors.New("MongoDB migration stage declares MR repository anchors without their proof version")
	}
	if history.IssueRosterVersion != 0 {
		for _, mr := range history.MR {
			if _, ok := slices.BinarySearch(ids, mr.IssueID); !ok {
				return zero, errors.New("MongoDB migration MR history lacks its original Issue in the verified roster")
			}
		}
	}
	return history, nil
}
