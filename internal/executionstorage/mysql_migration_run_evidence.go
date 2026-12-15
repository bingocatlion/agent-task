// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// MySQLMigrationRunEvidence reports retained records from one scoped, terminal
// dispatch. The structured node receipt is independent of the decision timeline:
// old events, telemetry and artifact names never supply approver identity.
type MySQLMigrationRunEvidence struct {
	Key       string                   `json:"key"`
	RunID     string                   `json:"runId"`
	Approvals []MySQLMigrationApproval `json:"approvals"`
	Decisions []MySQLMigrationDecision `json:"decisions"`
	Artifacts []MySQLMigrationArtifact `json:"artifacts"`
}

type MySQLMigrationApproval struct {
	NodeID      string `json:"nodeId"`
	UserID      int64  `json:"userId,string"`
	Attempt     int    `json:"attempt"`
	ReworkCount int    `json:"reworkCount"`
}

type MySQLMigrationDecision struct {
	Source   string `json:"source"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	NodeID   string `json:"nodeId"`
	Sequence int64  `json:"sequence,string"`
}

func readMySQLMigrationRunEvidence(ctx context.Context, tx *sql.Tx, dispatches []MySQLDispatchAuditKey) ([]MySQLMigrationRunEvidence, error) {
	runs := make([]MySQLMigrationRunEvidence, 0)
	for _, dispatch := range dispatches {
		if dispatch.Run == nil {
			continue
		}
		approvals, err := readMySQLMigrationApprovals(ctx, tx, dispatch.RunID)
		if err != nil {
			return nil, fmt.Errorf("audit approvals for MySQL run %q: %w", dispatch.RunID, err)
		}
		decisions, err := readMySQLMigrationDecisions(ctx, tx, dispatch.RunID)
		if err != nil {
			return nil, fmt.Errorf("audit decisions for MySQL run %q: %w", dispatch.RunID, err)
		}
		artifacts, err := readMySQLMigrationArtifacts(ctx, tx, dispatch.RunID)
		if err != nil {
			return nil, fmt.Errorf("audit artifacts for MySQL run %q: %w", dispatch.RunID, err)
		}
		runs = append(runs, MySQLMigrationRunEvidence{
			Key: dispatch.Key, RunID: dispatch.RunID, Approvals: approvals, Decisions: decisions, Artifacts: artifacts,
		})
	}
	return runs, nil
}

func readMySQLMigrationApprovals(ctx context.Context, tx *sql.Tx, runID string) ([]MySQLMigrationApproval, error) {
	rows, err := tx.QueryContext(ctx, `SELECT run_id, node_id, JSON_TYPE(JSON_EXTRACT(payload, '$.approval')),
		JSON_OBJECT('nodeId', JSON_EXTRACT(payload, '$.nodeId'), 'userId', JSON_EXTRACT(payload, '$.approval.userId'),
			'attempt', JSON_EXTRACT(payload, '$.approval.attempt'), 'reworkCount', JSON_EXTRACT(payload, '$.approval.reworkCount'))
		FROM run_nodes WHERE run_id = ? AND JSON_TYPE(JSON_EXTRACT(payload, '$.approval')) <> 'NULL'
		ORDER BY CAST(node_id AS BINARY)`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	approvals := make([]MySQLMigrationApproval, 0)
	for rows.Next() {
		var storedRunID, nodeID, approvalType string
		var raw []byte
		if err := rows.Scan(&storedRunID, &nodeID, &approvalType, &raw); err != nil {
			return nil, err
		}
		var payload struct {
			NodeID      string `json:"nodeId"`
			UserID      *int64 `json:"userId"`
			Attempt     *int   `json:"attempt"`
			ReworkCount *int   `json:"reworkCount"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil || approvalType != "OBJECT" || storedRunID != runID || nodeID == "" ||
			payload.NodeID != nodeID || payload.UserID == nil || *payload.UserID < 0 || payload.Attempt == nil || *payload.Attempt < 0 ||
			payload.ReworkCount == nil || *payload.ReworkCount < 0 {
			return nil, errors.New("invalid or out-of-scope structured approval receipt")
		}
		approvals = append(approvals, MySQLMigrationApproval{
			NodeID: nodeID, UserID: *payload.UserID, Attempt: *payload.Attempt, ReworkCount: *payload.ReworkCount,
		})
	}
	return approvals, rows.Err()
}

const mysqlMigrationDecisionTypesSQL = `('gate.approved', 'gate.rejected', 'node.passed')`

type mysqlMigrationDecisionIdentity struct {
	ID       *string `json:"id"`
	RunID    *string `json:"runId"`
	NodeID   *string `json:"nodeId"`
	Type     *string `json:"type"`
	Sequence *int64  `json:"sequence"`
}

func readMySQLMigrationDecisions(ctx context.Context, tx *sql.Tx, runID string) ([]MySQLMigrationDecision, error) {
	// The legacy build wrote both sources with different IDs and sequences. Keep
	// each original independently; timestamps and nearby receipts do not link them.
	const eventSQL = `SELECT run_id, seq, COALESCE(event_id, ''), type, COALESCE(node_id, ''),
		JSON_OBJECT('id', JSON_EXTRACT(payload, '$.id'), 'runId', JSON_EXTRACT(payload, '$.runId'),
			'nodeId', JSON_EXTRACT(payload, '$.nodeId'), 'type', JSON_EXTRACT(payload, '$.type'))
		FROM run_events WHERE run_id = ? AND type IN ` + mysqlMigrationDecisionTypesSQL + ` ORDER BY seq`
	const telemetrySQL = `SELECT run_id, seq, '', '', '',
		JSON_OBJECT('id', JSON_EXTRACT(payload, '$.id'), 'runId', JSON_EXTRACT(payload, '$.runId'),
			'nodeId', JSON_EXTRACT(payload, '$.nodeId'), 'type', JSON_EXTRACT(payload, '$.name'),
			'sequence', JSON_EXTRACT(payload, '$.sequence'))
		FROM run_telemetry WHERE run_id = ? AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.name')) IN ` + mysqlMigrationDecisionTypesSQL + `
		AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.category')) = 'verification'
		AND JSON_UNQUOTE(JSON_EXTRACT(payload, '$.phase')) = 'finish' ORDER BY seq`
	events, err := readMySQLMigrationDecisionSource(ctx, tx, runID, "run_events", eventSQL)
	if err != nil {
		return nil, fmt.Errorf("read retained run events: %w", err)
	}
	telemetry, err := readMySQLMigrationDecisionSource(ctx, tx, runID, "run_telemetry", telemetrySQL)
	if err != nil {
		return nil, fmt.Errorf("read retained run telemetry: %w", err)
	}
	return append(events, telemetry...), nil
}

func readMySQLMigrationDecisionSource(ctx context.Context, tx *sql.Tx, runID, source, query string) ([]MySQLMigrationDecision, error) {
	rows, err := tx.QueryContext(ctx, query, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	decisions := make([]MySQLMigrationDecision, 0)
	for rows.Next() {
		decision := MySQLMigrationDecision{Source: source}
		var storedRunID string
		var raw []byte
		if err := rows.Scan(&storedRunID, &decision.Sequence, &decision.ID, &decision.Type, &decision.NodeID, &raw); err != nil {
			return nil, err
		}
		var packed mysqlMigrationDecisionIdentity
		if err := json.Unmarshal(raw, &packed); err != nil || storedRunID != runID || decision.Sequence < 0 ||
			(packed.RunID != nil && *packed.RunID != runID) {
			return nil, errors.New("invalid or out-of-scope retained decision identity")
		}
		if source == "run_telemetry" {
			if packed.ID == nil || packed.RunID == nil || packed.Type == nil || packed.Sequence == nil || *packed.Sequence != decision.Sequence {
				return nil, errors.New("decision telemetry has missing or conflicting identity")
			}
			decision.ID, decision.Type = *packed.ID, *packed.Type
			if packed.NodeID != nil {
				decision.NodeID = *packed.NodeID
			}
		} else if (packed.ID != nil && *packed.ID != decision.ID) || (packed.Type != nil && *packed.Type != decision.Type) ||
			(packed.NodeID != nil && *packed.NodeID != decision.NodeID) {
			return nil, errors.New("physical and packed decision event identities conflict")
		}
		if decision.ID == "" || strings.TrimSpace(decision.ID) != decision.ID ||
			(decision.Type != "gate.approved" && decision.Type != "gate.rejected" && decision.Type != "node.passed") {
			return nil, errors.New("invalid retained decision event ID or type")
		}
		decisions = append(decisions, decision)
	}
	return decisions, rows.Err()
}
