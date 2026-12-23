// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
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
		!hasInsightExecutionWriteCatalogRelease(audit.History[audit.Version-1]) ||
		hasInsightSourceHistoryCatalogRelease(audit.History[audit.Version-1]) != sources.tracksHistory ||
		hasInsightProjectHistoryCatalogRelease(audit.History[audit.Version-1]) != (sources.roster != nil) {
		return nil, errInsightExecutionWriteUnavailable
	}
	return &InsightExecutionWriter{sources: sources}, nil
}

type insightExecutionWrite struct {
	value    domain.InsightExecution
	payload  []byte
	userID   int64
	sequence *int64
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
	for range maxProjectCASAttempts {
		applied, casErr := r.writeExecution(ctx, source, input, operation)
		if casErr == nil && applied {
			return false, nil
		}

		// An uncertain LWT may have applied before a later revocation.
		// Only proof of our original operation can bypass fresh authorization.
		proof, finish := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		committed, evidenceErr := r.lookupExecution(proof, source, input)
		if evidenceErr == nil && committed == operation {
			finish()
			return false, nil
		}
		current, _, err := r.activeSource(proof, sourceID, hash)
		finish()
		if err != nil {
			return false, err
		}
		if evidenceErr != nil {
			return false, evidenceErr
		}
		if committed != (gocql.UUID{}) {
			return true, nil
		}
		// A different accepted observation may have advanced the source
		// sequence. Retry only a known losing CAS with free identifiers.
		if casErr != nil || !r.sources.tracksHistory || current.operation != source.operation ||
			*current.historyCount <= *source.historyCount {
			break
		}
		source = current
	}
	return false, errInsightExecutionWriteUnavailable
}

func (r *InsightExecutionWriter) activeSource(ctx context.Context, id, hash string) (insightSourceRecord, insightSourceClock, error) {
	clock := insightSourceClock{includeHistory: r.sources.tracksHistory}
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
	if r.sources.tracksHistory && (row.historyCount == nil || row.historyComplete == nil || *row.historyCount < 0) {
		return insightSourceRecord{}, clock, errInsightExecutionWriteUnavailable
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
	updateCols, updateArgs := "intake_expires_ms=?", []any{source.source.ExpiresAt.UnixMilli()}
	condition := " IF operation_id=? AND project_id=? AND token_hash=? AND published=true AND revoked_ns=0 AND expires_ns=?" +
		" AND intake_expires_ms>toUnixTimestamp(now())"
	conditionArgs := []any{id, source.operation, project, source.hash, source.source.ExpiresAt.UnixNano()}
	factCols, factValues := "source_id,entry_kind,entry_id,project_id,operation_id,payload,execution_user_id,execution_received_ms",
		"?,?,?,?,?,?,?,toUnixTimestamp(now())"
	factArgs := []any{id, insightExecutionFact, op.String(), project, op, input.payload, input.userID}
	var fingerprint string
	if r.sources.tracksHistory {
		if source.historyCount == nil || source.historyComplete == nil || *source.historyCount < 0 || *source.historyCount == math.MaxInt64 {
			return false, errInsightExecutionWriteUnavailable
		}
		sequence := *source.historyCount + 1
		updateCols += ",history_count=?"
		updateArgs = append(updateArgs, sequence)
		condition += " AND history_count=? AND history_complete=?"
		conditionArgs = append(conditionArgs, *source.historyCount, *source.historyComplete)
		factCols += ",history_sequence"
		factValues += ",?"
		factArgs = append(factArgs, sequence)
		fingerprint = insightExecutionFingerprint(sequence, input.payload)
	}
	batch.Query("UPDATE "+table+" SET "+updateCols+" WHERE source_id=? AND entry_kind=0 AND entry_id=''"+condition,
		append(updateArgs, conditionArgs...)...)
	batch.Query("INSERT INTO "+table+" ("+factCols+") VALUES ("+factValues+") IF NOT EXISTS", factArgs...)
	if r.sources.tracksHistory {
		digest := []byte(fingerprint)
		receipt := "INSERT INTO " + table + " (source_id,entry_kind,entry_id,project_id,operation_id,payload) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
		batch.Query(receipt, id, insightExecutionRecordID, input.value.ID, project, op, digest)
		batch.Query(receipt, id, insightExecutionRemoteID, input.value.ExternalExecutionID, project, op, digest)
	} else {
		receipt := "INSERT INTO " + table + " (source_id,entry_kind,entry_id,project_id,operation_id) VALUES (?,?,?,?,?) IF NOT EXISTS"
		batch.Query(receipt, id, insightExecutionRecordID, input.value.ID, project, op)
		batch.Query(receipt, id, insightExecutionRemoteID, input.value.ExternalExecutionID, project, op)
	}
	return applyBusinessCatalogBatch(session, batch)
}

func insightPayloadDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func insightExecutionFingerprint(sequence int64, payload []byte) string {
	frame := binary.BigEndian.AppendUint64(nil, uint64(sequence))
	hash := sha256.New()
	_, _ = hash.Write(frame)
	_, _ = hash.Write(payload)
	return hex.EncodeToString(hash.Sum(nil))
}

func (r *InsightExecutionWriter) readReceipt(ctx context.Context, source insightSourceRecord, kind int, id string) (gocql.UUID, error) {
	operation, _, err := r.readReceiptProof(ctx, source, kind, id)
	return operation, err
}

func (r *InsightExecutionWriter) readReceiptProof(ctx context.Context, source insightSourceRecord, kind int, id string) (gocql.UUID, []byte, error) {
	var project string
	var operation gocql.UUID
	var digest []byte
	query := "SELECT project_id,operation_id,payload FROM " + r.sources.authority + " WHERE source_id=? AND entry_kind=? AND entry_id=?"
	err := assignmentRead(r.sources.session, ctx, query, source.source.ID, kind, id).Scan(&project, &operation, &digest)
	if errors.Is(err, gocql.ErrNotFound) {
		return gocql.UUID{}, nil, nil
	}
	if err != nil || operation == (gocql.UUID{}) || project != source.source.ProjectID {
		return gocql.UUID{}, nil, errInsightExecutionWriteUnavailable
	}
	return operation, digest, nil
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
	columns := "project_id,operation_id,payload,execution_user_id,execution_received_ms"
	dest := []any{&project, &operation, &fact.payload, &user, &received}
	if r.sources.tracksHistory {
		columns += ",history_sequence"
		dest = append(dest, &fact.sequence)
	}
	query := "SELECT " + columns + " FROM " + r.sources.authority + " WHERE source_id=? AND entry_kind=? AND entry_id=?"
	err := assignmentRead(r.sources.session, ctx, query, source.source.ID, insightExecutionFact, op.String()).Scan(dest...)
	if err != nil || project != source.source.ProjectID || operation != op || user == nil || received == nil || *received <= 0 ||
		len(fact.payload) > insightExecutionMaxBytes || json.Unmarshal(fact.payload, &fact.value) != nil ||
		insightstore.NormalizeExecution(&fact.value, time.UnixMilli(*received)) != "" ||
		source.source.UserMappings[fact.value.ExternalUserID] != *user || fact.value.ExternalUserID != "" && *user <= 0 {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	fact.userID = *user
	record, recordDigest, err := r.readReceiptProof(ctx, source, insightExecutionRecordID, fact.value.ID)
	if err != nil || record != op {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	execution, executionDigest, err := r.readReceiptProof(ctx, source, insightExecutionRemoteID, fact.value.ExternalExecutionID)
	if err != nil || execution != op {
		return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
	}
	if fact.sequence == nil {
		if len(recordDigest) != 0 || len(executionDigest) != 0 {
			return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
		}
	} else {
		digest := insightExecutionFingerprint(*fact.sequence, fact.payload)
		if *fact.sequence <= 0 || string(recordDigest) != digest || string(executionDigest) != digest {
			return insightExecutionWrite{}, errInsightExecutionWriteUnavailable
		}
	}
	return fact, nil
}
