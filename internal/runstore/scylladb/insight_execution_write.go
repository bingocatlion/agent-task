// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

const (
	insightExecutionFact     = 1
	insightExecutionRecordID = 2
	insightExecutionRemoteID = 3
	insightExecutionMaxBytes = 1 << 20
)

var (
	_ insightstore.ExecutionWriter = (*InsightExecutionWriter)(nil)

	errInsightExecutionWriteUnavailable = apperr.New(apperr.Unavailable, "Insight 执行写入无法确认").
						With("code", "insight_execution_write_unavailable")
)

// InsightExecutionWriter accepts one normalized observation per command. Its
// source partition is sufficient for source authorization and both uniqueness
// checks. It provides no project-wide read or analytics completeness proof.
type InsightExecutionWriter struct {
	sources *InsightSourcesRepo
}

func OpenInsightExecutionWriter(ctx context.Context, session *gocql.Session, keyspace string,
	sources *InsightSourcesRepo,
) (*InsightExecutionWriter, error) {
	if session == nil || sources == nil || sources.session != session || sources.authority != qualifiedTable(keyspace, insightSourceTable) {
		return nil, errInsightExecutionWriteUnavailable
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || audit.Version == 0 || audit.Version != audit.TargetVersion || audit.Version != len(audit.History) ||
		!isInsightExecutionWriteCatalogRelease(audit.History[audit.Version-1]) {
		return nil, errInsightExecutionWriteUnavailable
	}
	return &InsightExecutionWriter{sources: sources}, nil
}

type insightExecutionWrite struct {
	value   domain.InsightExecution
	payload []byte
	userID  int64
}

func (r *InsightExecutionWriter) CommitInsightExecution(ctx context.Context, sourceID, tokenHash string,
	value domain.InsightExecution,
) (bool, error) {
	hash := canonicalSHA256(tokenHash)
	if hash == "" || !validProjectID(sourceID) {
		return false, insightstore.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	source, clock, err := r.activeSource(ctx, sourceID, hash)
	if err != nil {
		return false, err
	}
	if !utf8.ValidString(value.ID) || !utf8.ValidString(value.ExternalExecutionID) {
		return false, apperr.New(apperr.Invalid, "Insight 执行标识须为有效 UTF-8")
	}
	if reason := insightstore.NormalizeExecution(&value, time.UnixMilli(clock.nowMS)); reason != "" {
		return false, apperr.New(apperr.Invalid, reason)
	}
	payload, err := json.Marshal(value)
	if err != nil || len(payload) > insightExecutionMaxBytes {
		return false, apperr.New(apperr.Invalid, "Insight 执行记录过大或无法编码")
	}
	userID := source.source.UserMappings[value.ExternalUserID]
	if value.ExternalUserID != "" && userID <= 0 {
		return false, insightstore.ErrNotFound
	}
	if _, err := r.sources.insightProject(ctx, source.source.ProjectID); err != nil {
		return false, err
	}
	if clock.intakeExpiryMS == nil {
		if err := r.prepareIntakeExpiry(ctx, source); err != nil {
			return false, err
		}
	}
	input := insightExecutionWrite{value: value, payload: payload, userID: userID}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return false, errInsightExecutionWriteUnavailable
	}
	if applied, err := r.writeExecution(ctx, source, input, operation); err == nil && applied {
		return false, nil
	}

	// A cancelled or timed-out LWT may have committed. An exact proof with
	// our operation ID represents that original commit, even if the source
	// was revoked after it. An ordinary replay requires fresh authorization.
	proof, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer finish()
	committed, evidenceErr := r.lookupExecution(proof, source, input)
	if evidenceErr == nil && committed == operation {
		return false, nil
	}
	if _, _, err := r.activeSource(proof, sourceID, hash); err != nil {
		return false, err
	}
	if evidenceErr != nil {
		return false, evidenceErr
	}
	if committed != (gocql.UUID{}) {
		return true, nil
	}
	return false, errInsightExecutionWriteUnavailable
}

func (r *InsightExecutionWriter) activeSource(ctx context.Context, id, hash string) (insightSourceRecord, insightSourceClock, error) {
	var clock insightSourceClock
	row, err := r.sources.readSourceWithClock(ctx, id, &clock)
	if err != nil {
		return insightSourceRecord{}, clock, err
	}
	if clock.nowMS <= 0 || clock.intakeExpiryMS != nil && *clock.intakeExpiryMS != row.source.ExpiresAt.UnixMilli() {
		return insightSourceRecord{}, clock, errInsightExecutionWriteUnavailable
	}
	// The stored source keeps full precision for management. At execution
	// admission the CQL server clock is in milliseconds. Flooring the expiry
	// rejects the final sub-millisecond interval instead of admitting it late.
	if !row.published || row.hash != hash || row.source.RevokedAt != nil || clock.nowMS >= row.source.ExpiresAt.UnixMilli() {
		return insightSourceRecord{}, clock, insightstore.ErrNotFound
	}
	return row, clock, nil
}

func (r *InsightExecutionWriter) prepareIntakeExpiry(ctx context.Context, source insightSourceRecord) error {
	query := "UPDATE " + r.sources.authority + " SET intake_expires_ms=? WHERE source_id=? AND entry_kind=0 AND entry_id=''" +
		" IF operation_id=? AND published=true AND revoked_ns=0 AND token_hash=? AND expires_ns=? AND intake_expires_ms=null"
	applied, err := assignmentCAS(r.sources.session, ctx, query, source.source.ExpiresAt.UnixMilli(), source.source.ID,
		source.operation, source.hash, source.source.ExpiresAt.UnixNano())
	if err == nil && applied {
		return nil
	}
	proof, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer finish()
	_, clock, err := r.activeSource(proof, source.source.ID, source.hash)
	if err != nil {
		return err
	}
	if clock.intakeExpiryMS == nil {
		return errInsightExecutionWriteUnavailable
	}
	return nil
}

func (r *InsightExecutionWriter) writeExecution(ctx context.Context, source insightSourceRecord, input insightExecutionWrite, op gocql.UUID) (bool, error) {
	session, table := r.sources.session, r.sources.authority
	id, project := source.source.ID, source.source.ProjectID
	batch := newBusinessCatalogBatch(session, ctx)
	batch.Query("UPDATE "+table+" SET intake_expires_ms=? WHERE source_id=? AND entry_kind=0 AND entry_id=''"+
		" IF operation_id=? AND project_id=? AND token_hash=? AND published=true AND revoked_ns=0 AND expires_ns=?"+
		" AND intake_expires_ms>toUnixTimestamp(now())",
		source.source.ExpiresAt.UnixMilli(), id, source.operation, project, source.hash, source.source.ExpiresAt.UnixNano())
	batch.Query("INSERT INTO "+table+" (source_id,entry_kind,entry_id,project_id,operation_id,payload,execution_user_id,execution_received_ms)"+
		" VALUES (?,?,?,?,?,?,?,toUnixTimestamp(now())) IF NOT EXISTS", id, insightExecutionFact, op.String(), project, op, input.payload, input.userID)
	receipt := "INSERT INTO " + table + " (source_id,entry_kind,entry_id,project_id,operation_id) VALUES (?,?,?,?,?) IF NOT EXISTS"
	batch.Query(receipt, id, insightExecutionRecordID, input.value.ID, project, op)
	batch.Query(receipt, id, insightExecutionRemoteID, input.value.ExternalExecutionID, project, op)
	return applyBusinessCatalogBatch(session, batch)
}

func (r *InsightExecutionWriter) readReceipt(ctx context.Context, source insightSourceRecord, kind int, id string) (gocql.UUID, error) {
	var project string
	var operation gocql.UUID
	query := "SELECT project_id,operation_id FROM " + r.sources.authority + " WHERE source_id=? AND entry_kind=? AND entry_id=?"
	err := assignmentRead(r.sources.session, ctx, query, source.source.ID, kind, id).Scan(&project, &operation)
	if errors.Is(err, gocql.ErrNotFound) {
		return gocql.UUID{}, nil
	}
	if err != nil || operation == (gocql.UUID{}) || project != source.source.ProjectID {
		return gocql.UUID{}, errInsightExecutionWriteUnavailable
	}
	return operation, nil
}

func (r *InsightExecutionWriter) lookupExecution(ctx context.Context, source insightSourceRecord, input insightExecutionWrite) (gocql.UUID, error) {
	op, err := r.readReceipt(ctx, source, insightExecutionRecordID, input.value.ID)
	if err != nil {
		return gocql.UUID{}, err
	}
	byRecord := op != (gocql.UUID{})
	if !byRecord {
		op, err = r.readReceipt(ctx, source, insightExecutionRemoteID, input.value.ExternalExecutionID)
		if err != nil || op == (gocql.UUID{}) {
			return gocql.UUID{}, err
		}
	}
	fact, err := r.readExecutionFact(ctx, source, op)
	if err != nil {
		return gocql.UUID{}, err
	}
	if byRecord && fact.value.ID != input.value.ID || !byRecord && fact.value.ExternalExecutionID != input.value.ExternalExecutionID {
		return gocql.UUID{}, errInsightExecutionWriteUnavailable
	}
	if fact.value.ID != input.value.ID || fact.value.ExternalExecutionID != input.value.ExternalExecutionID ||
		fact.userID != input.userID || !bytes.Equal(fact.payload, input.payload) {
		return gocql.UUID{}, insightstore.ErrConflict
	}
	return op, nil
}

func (r *InsightExecutionWriter) readExecutionFact(ctx context.Context, source insightSourceRecord, op gocql.UUID) (insightExecutionWrite, error) {
	var fact insightExecutionWrite
	var project string
	var operation gocql.UUID
	var user, received *int64
	query := "SELECT project_id,operation_id,payload,execution_user_id,execution_received_ms FROM " + r.sources.authority +
		" WHERE source_id=? AND entry_kind=? AND entry_id=?"
	err := assignmentRead(r.sources.session, ctx, query, source.source.ID, insightExecutionFact, op.String()).
		Scan(&project, &operation, &fact.payload, &user, &received)
	if err != nil || project != source.source.ProjectID || operation != op || user == nil || received == nil || *received <= 0 ||
		len(fact.payload) > insightExecutionMaxBytes || json.Unmarshal(fact.payload, &fact.value) != nil ||
		insightstore.NormalizeExecution(&fact.value, time.UnixMilli(*received)) != "" ||
		source.source.UserMappings[fact.value.ExternalUserID] != *user || fact.value.ExternalUserID != "" && *user <= 0 {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	fact.userID = *user
	record, err := r.readReceipt(ctx, source, insightExecutionRecordID, fact.value.ID)
	if err != nil || record != op {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	execution, err := r.readReceipt(ctx, source, insightExecutionRemoteID, fact.value.ExternalExecutionID)
	if err != nil || execution != op {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	return fact, nil
}
