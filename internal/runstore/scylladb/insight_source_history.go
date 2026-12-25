// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

const (
	insightSourceHistoryPageSize = 64
	insightSourceHistoryMaxRows  = 512
	insightSourceHistoryMaxBytes = 16 << 20
)

var errInsightSourceHistoryUnavailable = apperr.New(apperr.Unavailable, "Insight 来源历史完整性不可验证").
	With("code", "insight_source_history_unavailable")

// InsightSourceHistoryRepo verifies one specifically authorized source. A
// source history supplies no evidence about other sources in the project.
type InsightSourceHistoryRepo struct {
	writer *InsightExecutionWriter
	scopes *BusinessReportScopesRepo
}

func NewInsightSourceHistoryRepo(writer *InsightExecutionWriter, scopes *BusinessReportScopesRepo) (*InsightSourceHistoryRepo, error) {
	if writer == nil || writer.sources == nil || writer.sources.projects == nil || !writer.sources.tracksHistory || scopes == nil || scopes.assignments == nil ||
		writer.sources.session != scopes.assignments.session ||
		writer.sources.projects.projects != scopes.assignments.projects {
		return nil, errInsightSourceHistoryUnavailable
	}
	return &InsightSourceHistoryRepo{writer: writer, scopes: scopes}, nil
}

// ReadInsightSourceHistory brackets the complete source history and its
// receipts with both source and project authorization witnesses. Revoked or
// expired credentials cannot ingest again, but previously accepted facts
// remain visible in this scoped historical read.
func (r *InsightSourceHistoryRepo) ReadInsightSourceHistory(ctx context.Context, selection string, actor projectstore.BusinessReportActor,
	projectID, sourceID string,
) ([]insightstore.Execution, error) {
	selection, err := normalizeBusinessReportSelection(selection)
	if err != nil {
		return nil, err
	}
	if !validProjectID(projectID) || !validProjectID(sourceID) {
		return nil, apperr.New(apperr.Invalid, "项目或 Insight 来源标识无效")
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	scope, err := r.scopes.readScope(ctx, selection, actor)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(scope.scope.Projects, func(project domain.Project) bool { return project.ID == projectID }) {
		return nil, errBusinessReportDenied
	}
	before, err := r.readScopedSourceHead(ctx, projectID, sourceID)
	if err != nil {
		return nil, err
	}
	budget := insightHistoryBudget{remainingRows: insightSourceHistoryMaxRows, remainingBytes: insightSourceHistoryMaxBytes}
	out, err := r.readHistoryRows(ctx, before, &budget)
	if err != nil {
		return nil, err
	}
	after, err := r.readScopedSourceHead(ctx, projectID, sourceID)
	if err != nil || after.operation != before.operation || *after.historyCount != *before.historyCount ||
		!bytes.Equal(after.payload, before.payload) || after.hash != before.hash {
		return nil, errInsightSourceHistoryUnavailable
	}
	if err := r.scopes.revalidateBusinessReportScope(ctx, selection, actor, scope); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *InsightSourceHistoryRepo) readScopedSourceHead(ctx context.Context, projectID, sourceID string) (insightSourceRecord, error) {
	clock := insightSourceClock{includeHistory: true}
	row, err := r.writer.sources.readSourceWithClock(ctx, sourceID, &clock)
	if errors.Is(err, insightstore.ErrNotFound) || err == nil && (!row.published || row.source.ProjectID != projectID) {
		return insightSourceRecord{}, insightstore.ErrNotFound
	}
	if err != nil || row.historyComplete == nil || !*row.historyComplete || row.historyCount == nil ||
		*row.historyCount < 0 || *row.historyCount > insightSourceHistoryMaxRows {
		return insightSourceRecord{}, errInsightSourceHistoryUnavailable
	}
	return row, nil
}

type insightHistoryBudget struct {
	remainingRows  int64
	remainingBytes int
}

type insightHistoryReceipt struct {
	operation gocql.UUID
	digest    string
}

func (r *InsightSourceHistoryRepo) readHistoryRows(ctx context.Context, head insightSourceRecord, budget *insightHistoryBudget) ([]insightstore.Execution, error) {
	source := r.writer.sources
	count := *head.historyCount
	if count > budget.remainingRows {
		return nil, errInsightSourceHistoryUnavailable
	}
	budget.remainingRows -= count
	// CQL clustering uses immutable operation IDs. Fill by sequence to prove
	// that every accepted sequence exists exactly once regardless of page order.
	out := make([]insightstore.Execution, count)
	records := make(map[string]insightHistoryReceipt, count)
	executions := make(map[string]insightHistoryReceipt, count)
	query := "SELECT entry_id FROM " + source.authority + " WHERE source_id=? AND entry_kind=?"
	rows := source.session.QueryWithContext(ctx, query, head.source.ID, insightExecutionFact).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(insightSourceHistoryPageSize).Iter()
	defer rows.Close()
	var id, prev string
	var seen int64
	for rows.Scan(&id) {
		op, err := gocql.ParseUUID(id)
		if err != nil || id != op.String() || id <= prev || seen >= count {
			return nil, errInsightSourceHistoryUnavailable
		}
		prev = id
		fact, err := r.writer.readExecutionFact(ctx, head, op)
		if err != nil || fact.sequence == nil || *fact.sequence <= 0 || *fact.sequence > count ||
			out[*fact.sequence-1].ID != "" || len(fact.payload) > budget.remainingBytes {
			return nil, errInsightSourceHistoryUnavailable
		}
		budget.remainingBytes -= len(fact.payload)
		proof := insightHistoryReceipt{operation: op, digest: insightExecutionFingerprint(*fact.sequence, fact.payload)}
		records[fact.value.ID] = proof
		executions[fact.value.ExternalExecutionID] = proof
		out[*fact.sequence-1] = insightstore.Execution{ID: insightHistoricalExecutionID(head.source.ID, fact.value.ID),
			SourceID: head.source.ID, ProjectID: head.source.ProjectID, UserID: fact.userID, Value: fact.value}
		seen++
	}
	if err := rows.Close(); err != nil || seen != count || int64(len(records)) != count || int64(len(executions)) != count {
		return nil, errInsightSourceHistoryUnavailable
	}
	if err := r.verifyReceiptDirectory(ctx, head.source, insightExecutionRecordID, records); err != nil {
		return nil, err
	}
	if err := r.verifyReceiptDirectory(ctx, head.source, insightExecutionRemoteID, executions); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *InsightSourceHistoryRepo) verifyReceiptDirectory(ctx context.Context, head domain.InsightSource, kind int,
	expected map[string]insightHistoryReceipt,
) error {
	source := r.writer.sources
	query := "SELECT entry_id,project_id,operation_id,payload FROM " + source.authority + " WHERE source_id=? AND entry_kind=?"
	rows := source.session.QueryWithContext(ctx, query, head.ID, kind).Consistency(gocql.LocalQuorum).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).PageSize(insightSourceHistoryPageSize).Iter()
	defer rows.Close()
	var id, project, prev string
	var op gocql.UUID
	var digest []byte
	var seen int
	for rows.Scan(&id, &project, &op, &digest) {
		proof, ok := expected[id]
		if id <= prev || project != head.ProjectID || !ok || op != proof.operation || string(digest) != proof.digest {
			return errInsightSourceHistoryUnavailable
		}
		prev = id
		seen++
	}
	if err := rows.Close(); err != nil || seen != len(expected) {
		return errInsightSourceHistoryUnavailable
	}
	return nil
}

// Preserve the execution identity derivation shared by the SQL and MongoDB
// stores. The source ID cannot contain the separator.
func insightHistoricalExecutionID(sourceID, recordID string) string {
	return insightPayloadDigest([]byte(sourceID + "\x00" + recordID))
}
