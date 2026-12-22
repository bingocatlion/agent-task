// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

const (
	sqliteInboxRunBudget   = 12
	sqliteInboxIssueBudget = 6
	sqliteInboxNodeBudget  = 16
	sqliteInboxMaxLineage  = 6 // engine maxSOPNesting
)

var ErrSQLiteActionInboxUnavailable = errors.New("SQLite execution inbox requires the audited schema")

// SQLiteActionInboxSeek walks stamped Runs first, then Issue IDs and each
// Issue's unstamped Runs. NodeID resumes within one eligible Run.
type SQLiteActionInboxSeek struct {
	Legacy  bool   `json:"legacy,omitempty"`
	IssueID string `json:"issueId,omitempty"`
	RunID   string `json:"runId,omitempty"`
	NodeID  string `json:"nodeId,omitempty"`
}

func (s SQLiteActionInboxSeek) Valid() bool {
	return len(s.IssueID) <= 191 && len(s.RunID) <= 191 && len(s.NodeID) <= 191 &&
		(s.NodeID == "" || s.RunID != "") && (s.Legacy || s.IssueID == "") &&
		(!s.Legacy || s.RunID == "" || s.IssueID != "")
}

type SQLiteActionInboxPage struct {
	Items []runstore.RunActionInboxItem
	Next  *SQLiteActionInboxSeek
}

func (r *RunsRepo) SQLiteActionInboxAvailable() bool { return r.sqliteActionInbox }

func (r *RunsRepo) ReadSQLiteActionInboxPage(ctx context.Context, projectID, kind string, after SQLiteActionInboxSeek,
	limit int, canApprove bool,
) (SQLiteActionInboxPage, error) {
	return r.readSQLiteActionInboxPage(ctx, projectID, kind, after, limit, canApprove, nil)
}

func (r *RunsRepo) ReadSQLiteActionInboxPageFor(ctx context.Context, projectID, kind string, after SQLiteActionInboxSeek,
	limit int, canApprove bool, actor domain.User,
) (SQLiteActionInboxPage, error) {
	return r.readSQLiteActionInboxPage(ctx, projectID, kind, after, limit, canApprove, &actor)
}

func (r *RunsRepo) readSQLiteActionInboxPage(ctx context.Context, projectID, kind string, after SQLiteActionInboxSeek,
	limit int, canApprove bool, actor *domain.User,
) (SQLiteActionInboxPage, error) {
	if !r.SQLiteActionInboxAvailable() {
		return SQLiteActionInboxPage{}, ErrSQLiteActionInboxUnavailable
	}
	return r.readRelationalActionInboxPage(ctx, projectID, kind, after, limit, canApprove, actor, sqliteInboxQueries,
		&sql.TxOptions{ReadOnly: true})
}

func (r *RunsRepo) readRelationalActionInboxPage(ctx context.Context, projectID, kind string, after SQLiteActionInboxSeek,
	limit int, canApprove bool, actor *domain.User, queries relationalInboxQueries, txOptions *sql.TxOptions,
) (SQLiteActionInboxPage, error) {
	page := SQLiteActionInboxPage{Items: make([]runstore.RunActionInboxItem, 0)}
	if projectID == "" || limit < 1 || limit > 8 || !after.Valid() ||
		kind != "" && kind != "execution_approval" && kind != "failed_run" {
		return page, errors.New("invalid relational execution inbox request")
	}
	if !canApprove && kind == "execution_approval" {
		return page, nil
	}
	scan := sqliteInboxScan{repo: r, projectID: projectID, kind: kind, canApprove: canApprove,
		remainingRuns: sqliteInboxRunBudget, remainingNodes: sqliteInboxNodeBudget, limit: limit, page: &page, queries: queries}
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		scan.tx = tx
		if queries.corruptAuthority != "" {
			var corrupt bool
			if err := tx.Raw(queries.corruptAuthority).Scan(&corrupt).Error; err != nil {
				return err
			}
			if corrupt {
				return queries.unavailable
			}
		}
		if queries.failureStore != nil && actor != nil && kind != "execution_approval" {
			var err error
			scan.canAcknowledge, err = queries.failureStore.canAcknowledge(tx, projectID, *actor)
			if err != nil {
				return err
			}
		}
		if after.Legacy {
			return scan.scanLegacy(after)
		}
		full, err := scan.scanRuns(after)
		if err == nil && !full {
			page.Next = &SQLiteActionInboxSeek{Legacy: true}
		}
		return err
	}, txOptions)
	if err == nil && page.Next != nil && !page.Next.Valid() {
		err = queries.unavailable
	}
	return page, err
}

type sqliteInboxScan struct {
	repo                          *RunsRepo
	tx                            *gorm.DB
	projectID, kind               string
	canApprove, canAcknowledge    bool
	remainingRuns, remainingNodes int
	limit                         int
	page                          *SQLiteActionInboxPage
	queries                       relationalInboxQueries
}

const sqliteInboxDirectSeek = "SELECT run_id FROM execution_inbox_direct WHERE project_id = ?"
const sqliteInboxLegacySeek = "SELECT run_id FROM execution_inbox_legacy WHERE issue_id = ?"
const sqliteInboxIssueSeek = "SELECT issue_id FROM execution_inbox_issue_scope WHERE project_id = ?"

const sqliteInboxCorruptAuthority = `SELECT EXISTS (
	SELECT 1 FROM runs INDEXED BY idx_execution_inbox_invalid_run
	WHERE status IN ('running', 'waiting', 'failed') AND COALESCE(kind, '') <> 'workspace'
	  AND execution_context IS NOT NULL AND NOT json_valid(execution_context) LIMIT 1
	) OR EXISTS (
	SELECT 1 FROM issues INDEXED BY idx_execution_inbox_invalid_issue
	WHERE COALESCE(project_id, '') = '' AND payload IS NOT NULL AND NOT json_valid(payload) LIMIT 1
	)`

func (s *sqliteInboxScan) scanLegacy(after SQLiteActionInboxSeek) error {
	query := s.queries.issueSeek
	args := []any{s.projectID}
	if after.IssueID != "" {
		query += " AND " + s.queries.issueOrderKey + " > ?"
		if after.RunID != "" {
			query = s.queries.issueSeek + " AND " + s.queries.issueOrderKey + " >= ?"
		}
		args = append(args, after.IssueID)
	}
	var issues []string
	if err := s.tx.Raw(query+" ORDER BY "+s.queries.issueOrderKey+" LIMIT ?", append(args, sqliteInboxIssueBudget+1)...).Scan(&issues).Error; err != nil {
		return err
	}
	for i, issue := range issues {
		if i == sqliteInboxIssueBudget {
			s.page.Next = &after
			return nil
		}
		if issue != after.IssueID {
			after = SQLiteActionInboxSeek{Legacy: true, IssueID: issue}
		}
		full, err := s.scanRuns(after)
		if err != nil || full {
			return err
		}
		after.RunID, after.NodeID = "", ""
	}
	return nil
}

func (s *sqliteInboxScan) scanRuns(after SQLiteActionInboxSeek) (bool, error) {
	query, scope := s.queries.directSeek, s.projectID
	if after.Legacy {
		query, scope = s.queries.legacySeek, after.IssueID
	}
	args := []any{scope}
	if after.RunID != "" {
		if after.NodeID == "" {
			query += " AND " + s.queries.runOrderKey + " < ?"
		} else {
			query += " AND " + s.queries.runOrderKey + " <= ?"
		}
		args = append(args, after.RunID)
	}
	var ids []string
	args = append(args, s.remainingRuns+1)
	if err := s.tx.Raw(query+" ORDER BY "+s.queries.runOrderKey+" DESC LIMIT ?", args...).Scan(&ids).Error; err != nil {
		return false, err
	}
	for _, id := range ids {
		if s.remainingRuns == 0 {
			s.page.Next = &after
			return true, nil
		}
		s.remainingRuns--
		if id != after.RunID {
			after.RunID, after.NodeID = id, ""
		}
		moreNodes, err := s.addRun(id, after.NodeID)
		if err != nil {
			return false, err
		}
		after.NodeID = moreNodes
		if moreNodes != "" || len(s.page.Items) == s.limit || s.remainingNodes == 0 || s.remainingRuns == 0 {
			s.page.Next = &after
			return true, nil
		}
	}
	return false, nil
}

type sqliteInboxHeader struct {
	ID, Status, IssueID, ParentID, ParentNodeID, Purpose, Mode, ExecutionPool, ExecutionMode string
	CancelRequested, PauseRequested                                                          bool
	Revision, Generation                                                                     int
	CreatedAt, UpdatedAt                                                                     time.Time
}

func readSQLiteInboxHeader(tx *gorm.DB, id string) (sqliteInboxHeader, error) {
	return readRelationalInboxHeader(tx, sqliteInboxRunHeader, id)
}

func readRelationalInboxHeader(tx *gorm.DB, query, id string) (sqliteInboxHeader, error) {
	var row sqliteInboxHeader
	err := tx.Raw(query, id).Scan(&row).Error
	return row, err
}

func (s *sqliteInboxScan) addRun(id, afterNode string) (string, error) {
	row, err := readRelationalInboxHeader(s.tx, s.queries.runHeader, id)
	if err != nil || row.ID == "" || row.Mode == "group" || row.Purpose == domain.RunPurposeEvolutionReplay {
		return "", err
	}
	approval := s.canApprove && s.kind != "failed_run" && (row.Status == "running" || row.Status == "waiting") &&
		!row.CancelRequested && !row.PauseRequested
	failed := s.kind != "execution_approval" && row.Status == "failed"
	if !approval && !failed {
		return "", nil
	}
	current, err := s.attached(row)
	if err != nil || !current {
		return "", err
	}
	item := runstore.RunActionInboxItem{ProjectID: s.projectID, RunID: row.ID, RunRevision: row.Revision, ExecutionGeneration: row.Generation,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, AllowedActions: []string{"open"}}
	if failed {
		return "", s.addFailure(item, row)
	}
	blocked, err := s.issueBlocked(row.IssueID)
	if err != nil || blocked {
		return "", err
	}
	return s.addApprovals(item, afterNode)
}

type sqliteInboxNode struct {
	NodeID, Status       string
	Attempt, ReworkCount int
	CurrentAttempt       bool
}

func (n sqliteInboxNode) expectation() *domain.NodeDecisionExpectation {
	return &domain.NodeDecisionExpectation{Status: n.Status, Attempt: n.Attempt, ReworkCount: n.ReworkCount}
}

func (s *sqliteInboxScan) addFailure(item runstore.RunActionInboxItem, row sqliteInboxHeader) error {
	var node sqliteInboxNode
	if store := s.queries.failureStore; store != nil {
		failure, failedNode, err := store.read(s.tx, row)
		if err != nil {
			return err
		}
		s.remainingNodes--
		node = failedNode
		if failure.ID != "" {
			key := runFailureKey{projectID: s.projectID, runID: row.ID, failureID: failure.ID, node: node}
			if receipt, err := store.receipt(s.tx, key); err != nil || receipt != nil {
				return err
			}
			item.FailureID = failure.ID
			if s.canAcknowledge {
				item.AllowedActions = append(item.AllowedActions, "acknowledge_failure")
			}
		}
	} else {
		if err := s.tx.Raw(s.queries.failureNode, row.ID).Scan(&node).Error; err != nil {
			return err
		}
		s.remainingNodes--
	}
	item.Kind, item.Summary = "failed_run", "运行失败，请查看运行详情。"
	if node.NodeID != "" {
		item.NodeID, item.Expected = node.NodeID, node.expectation()
		item.Summary = "节点执行失败，请查看节点详情。"
	} else if row.ExecutionPool == domain.ExecutionPoolProjectAuto && row.ExecutionMode == "" {
		item.Summary = "运行未能分配执行机器，请查看运行详情。"
	}
	s.page.Items = append(s.page.Items, item)
	return nil
}

const sqliteInboxApprovalSeek = `SELECT node_id, status, attempt, rework_count, COALESCE(current_attempt, 0) AS current_attempt
	FROM execution_inbox_approval_nodes WHERE run_id = ? AND node_id > ? ORDER BY node_id LIMIT ?`

func (s *sqliteInboxScan) addApprovals(item runstore.RunActionInboxItem, afterNode string) (string, error) {
	var nodes []sqliteInboxNode
	if err := s.tx.Raw(s.queries.approvalSeek, item.RunID, afterNode, s.remainingNodes+1).Scan(&nodes).Error; err != nil {
		return "", err
	}
	item.Kind, item.Summary = "execution_approval", "节点等待人工审批。"
	item.AllowedActions = append(item.AllowedActions, "approve")
	for i, node := range nodes {
		s.remainingNodes--
		if node.CurrentAttempt {
			item.NodeID, item.Expected = node.NodeID, node.expectation()
			s.page.Items = append(s.page.Items, item)
		}
		if i+1 < len(nodes) && (s.remainingNodes == 0 || len(s.page.Items) == s.limit) {
			return node.NodeID, nil
		}
	}
	return "", nil
}

func (s *sqliteInboxScan) issueBlocked(id string) (bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return false, nil
	}
	var raw string
	if err := s.tx.Raw(s.queries.issueBlocked, id).Scan(&raw).Error; err != nil || raw == "" {
		return false, err
	}
	var issue domain.Issue
	err := json.Unmarshal([]byte(raw), &issue)
	return issue.ExecutionBlockedReason() != "", err
}

func (s *sqliteInboxScan) attached(row sqliteInboxHeader) (bool, error) {
	return s.attachedUsing(row, func(id string) (runAccessRow, error) {
		var access runAccessRow
		err := s.repo.runAccessQueryFor(s.tx).Where("r.id = ?", id).Scan(&access).Error
		return access, err
	}, s.queries.parentLink)
}

func (s *sqliteInboxScan) attachedUsing(row sqliteInboxHeader, readAccess func(string) (runAccessRow, error), parentLink string) (bool, error) {
	for depth := 0; row.ParentID != ""; depth++ {
		if depth >= sqliteInboxMaxLineage || row.ParentNodeID == "" {
			return false, nil
		}
		access, err := readAccess(row.ParentID)
		if err != nil || access.ID == "" || access.access().ProjectID != s.projectID {
			return false, err
		}
		var link struct{ ChildID, ParentID, ParentNodeID string }
		if err := s.tx.Raw(parentLink, row.ParentNodeID, row.ParentID).Scan(&link).Error; err != nil || link.ChildID != row.ID {
			return false, err
		}
		row.ID, row.ParentID, row.ParentNodeID = row.ParentID, link.ParentID, link.ParentNodeID
	}
	return true, nil
}

type runFailureEpisode struct {
	ID         string
	Generation int
}

type runFailureKey struct {
	projectID, runID, failureID string
	node                        sqliteInboxNode
}

func (k runFailureKey) args() []any {
	return []any{k.projectID, k.runID, k.failureID, k.node.NodeID, k.node.Attempt, k.node.ReworkCount}
}

type relationalFailureStore struct {
	read           func(*gorm.DB, sqliteInboxHeader) (runFailureEpisode, sqliteInboxNode, error)
	receipt        func(*gorm.DB, runFailureKey) (*runstore.RunFailureReceipt, error)
	canAcknowledge func(*gorm.DB, string, domain.User) (bool, error)
}

type relationalInboxQueries struct {
	directSeek, legacySeek, issueSeek, runOrderKey, issueOrderKey  string
	runHeader, approvalSeek, failureNode, issueBlocked, parentLink string
	corruptAuthority                                               string
	unavailable                                                    error
	failureStore                                                   *relationalFailureStore
}

const sqliteInboxRunHeader = `SELECT id, status, COALESCE(revision, 0) AS revision,
		COALESCE(execution_generation, 0) AS generation, cancel_requested, pause_requested, created_at, updated_at,
		json_extract(snapshot, '$.collaborationMode') AS mode, json_extract(execution_context, '$.purpose') AS purpose,
		json_extract(execution_context, '$.issueId') AS issue_id, json_extract(execution_context, '$.parentRunId') AS parent_id,
		json_extract(execution_context, '$.parentNodeId') AS parent_node_id,
		json_extract(execution_context, '$.executionPool') AS execution_pool,
		json_extract(execution_context, '$.executionMode') AS execution_mode
		FROM runs WHERE id = ?`

const sqliteInboxIssueBlocked = `SELECT json_object('status', json_extract(payload, '$.status'),
		'closeSource', json_extract(payload, '$.closeSource'), 'source', json_extract(payload, '$.source'),
		'deliveryState', json_extract(payload, '$.deliveryState'), 'externalRef',
		json_object('externalState', json_extract(payload, '$.externalRef.externalState')))
		FROM issues WHERE id = ?`

const sqliteInboxParentLink = `SELECT json_extract(n.payload, '$.childRunId') AS child_id,
			json_extract(r.execution_context, '$.parentRunId') AS parent_id, json_extract(r.execution_context, '$.parentNodeId') AS parent_node_id
			FROM runs r JOIN run_nodes n ON n.run_id = r.id AND n.node_id = ? WHERE r.id = ?`

var sqliteInboxQueries = relationalInboxQueries{
	directSeek: sqliteInboxDirectSeek, legacySeek: sqliteInboxLegacySeek, issueSeek: sqliteInboxIssueSeek,
	runOrderKey: "run_id", issueOrderKey: "issue_id", runHeader: sqliteInboxRunHeader, approvalSeek: sqliteInboxApprovalSeek,
	issueBlocked: sqliteInboxIssueBlocked, parentLink: sqliteInboxParentLink,
	corruptAuthority: sqliteInboxCorruptAuthority, unavailable: ErrSQLiteActionInboxUnavailable,
	failureStore: &relationalFailureStore{
		read: readSQLiteFailure, receipt: readSQLiteFailureReceipt, canAcknowledge: canAcknowledgeRunFailure,
	},
}
