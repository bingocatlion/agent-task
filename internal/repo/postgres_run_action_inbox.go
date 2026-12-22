// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/domain"
)

var ErrPostgresActionInboxUnavailable = errors.New("PostgreSQL execution inbox requires the audited release schema")

// The relational sources share the same logical seek shape. Their HTTP cursors
// are bound to separate backend namespaces.
type PostgresActionInboxSeek = SQLiteActionInboxSeek
type PostgresActionInboxPage = SQLiteActionInboxPage

func (r *RunsRepo) PostgresActionInboxAvailable() bool { return r.postgresActionInbox }

func (r *RunsRepo) ReadPostgresActionInboxPage(ctx context.Context, projectID, kind string, after PostgresActionInboxSeek,
	limit int, canApprove bool,
) (PostgresActionInboxPage, error) {
	return r.readPostgresActionInboxPage(ctx, projectID, kind, after, limit, canApprove, nil)
}

func (r *RunsRepo) ReadPostgresActionInboxPageFor(ctx context.Context, projectID, kind string, after PostgresActionInboxSeek,
	limit int, canApprove bool, actor domain.User,
) (PostgresActionInboxPage, error) {
	return r.readPostgresActionInboxPage(ctx, projectID, kind, after, limit, canApprove, &actor)
}

func (r *RunsRepo) readPostgresActionInboxPage(ctx context.Context, projectID, kind string, after PostgresActionInboxSeek,
	limit int, canApprove bool, actor *domain.User,
) (PostgresActionInboxPage, error) {
	if !r.PostgresActionInboxAvailable() {
		return PostgresActionInboxPage{}, ErrPostgresActionInboxUnavailable
	}
	queries := postgresInboxQueries
	if r.PostgresFailureAcknowledgementsAvailable() {
		queries.failureStore = &relationalFailureStore{
			read: readPostgresFailure, receipt: readPostgresFailureReceipt, canAcknowledge: canAcknowledgePostgresRunFailure,
		}
	}
	return r.readRelationalActionInboxPage(ctx, projectID, kind, after, limit, canApprove, actor, queries,
		&sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
}

const (
	postgresInboxRunOrderKey   = `id COLLATE "C"`
	postgresInboxIssueOrderKey = `id COLLATE "C"`
	postgresInboxDirectSeek    = `SELECT id FROM mantis_execution.runs
		WHERE mantis_execution.execution_inbox_run_candidate(status, kind)
		AND mantis_execution.execution_inbox_run_project(execution_context) COLLATE "C" = ?`
	postgresInboxLegacySeek = `SELECT id FROM mantis_execution.runs
		WHERE mantis_execution.execution_inbox_run_candidate(status, kind)
		AND mantis_execution.execution_inbox_run_project(execution_context) = ''
		AND mantis_execution.execution_inbox_run_issue(execution_context) COLLATE "C" = ?`
	postgresInboxIssueSeek = `SELECT id FROM mantis_execution.issues
		WHERE mantis_execution.execution_inbox_issue_project(project_id, payload) COLLATE "C" = ?`
)

const postgresInboxRunHeader = `SELECT id, status, COALESCE(revision, 0) AS revision,
	COALESCE(execution_generation, 0) AS generation, COALESCE(cancel_requested,false) AS cancel_requested,
	COALESCE(pause_requested,false) AS pause_requested, created_at, updated_at,
	snapshot ->> 'collaborationMode' AS mode, execution_context ->> 'purpose' AS purpose,
	mantis_execution.execution_inbox_run_issue(execution_context) AS issue_id,
	execution_context ->> 'parentRunId' AS parent_id, execution_context ->> 'parentNodeId' AS parent_node_id,
	execution_context ->> 'executionPool' AS execution_pool, execution_context ->> 'executionMode' AS execution_mode
	FROM mantis_execution.runs WHERE id = ?`

// Old rows can carry missing or incoherent metadata. Only a JSON integer in
// the Go int64 range may form a decision expectation. A bad row consumes the
// scan budget without presenting a mutable approval.
const postgresInboxRework = `CASE
	WHEN payload -> 'reworkCount' IS NULL OR payload -> 'reworkCount' = 'null'::jsonb THEN 0
	WHEN jsonb_typeof(payload -> 'reworkCount') = 'number' AND payload ->> 'reworkCount' ~ '^(0|[1-9][0-9]{0,18})$'
		AND (length(payload ->> 'reworkCount') < 19 OR (payload ->> 'reworkCount') COLLATE "C" <= '9223372036854775807')
	THEN (payload ->> 'reworkCount')::bigint END`

const postgresInboxApprovalSeek = `SELECT node_id, status, attempt, COALESCE(rework.n,0) AS rework_count,
	COALESCE(jsonb_typeof(payload -> 'status') = 'string' AND payload ->> 'status' = status
		AND jsonb_typeof(payload -> 'attempt') = 'number' AND payload ->> 'attempt' = attempt::text
		AND rework.n IS NOT NULL
		AND NOT (COALESCE(payload #>> '{approval,attempt}', '-1') = attempt::text
			AND COALESCE(payload #>> '{approval,reworkCount}', '0') = rework.n::text),false) AS current_attempt
	FROM mantis_execution.run_nodes
	CROSS JOIN LATERAL (SELECT ` + postgresInboxRework + ` AS n) rework
	WHERE run_id COLLATE "C" = ? AND status = 'waiting_approval' AND attempt > 0 AND node_id COLLATE "C" > ?
	ORDER BY node_id COLLATE "C" LIMIT ?`

const postgresInboxFailureNode = `SELECT node_id, status, COALESCE(attempt,0) AS attempt,
	COALESCE(` + postgresInboxRework + `,0) AS rework_count
	FROM mantis_execution.run_nodes
	WHERE run_id COLLATE "C" = ? AND status = 'failed' ORDER BY node_id COLLATE "C" LIMIT 1`

const postgresInboxIssueBlocked = `SELECT jsonb_build_object(
	'status', payload -> 'status', 'closeSource', payload -> 'closeSource', 'source', payload -> 'source',
	'deliveryState', payload -> 'deliveryState', 'externalRef', jsonb_build_object('externalState', payload #> '{externalRef,externalState}'))::text
	FROM mantis_execution.issues WHERE id = ?`

const postgresInboxParentLink = `SELECT n.payload ->> 'childRunId' AS child_id, r.execution_context ->> 'parentRunId' AS parent_id,
	r.execution_context ->> 'parentNodeId' AS parent_node_id
	FROM mantis_execution.runs r JOIN mantis_execution.run_nodes n ON n.run_id = r.id AND n.node_id = ? WHERE r.id = ?`

var postgresInboxQueries = relationalInboxQueries{
	directSeek: postgresInboxDirectSeek, legacySeek: postgresInboxLegacySeek, issueSeek: postgresInboxIssueSeek,
	runOrderKey: postgresInboxRunOrderKey, issueOrderKey: postgresInboxIssueOrderKey,
	runHeader: postgresInboxRunHeader, approvalSeek: postgresInboxApprovalSeek, failureNode: postgresInboxFailureNode,
	issueBlocked: postgresInboxIssueBlocked, parentLink: postgresInboxParentLink,
	unavailable: ErrPostgresActionInboxUnavailable,
}
