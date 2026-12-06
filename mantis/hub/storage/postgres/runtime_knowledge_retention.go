// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type postgresRetentionBatch struct {
	RequestID    string `json:"-"`
	FileVersions int
	Objects      []graphblob.RetentionTarget
}

type retentionTransactions func(context.Context, func(transactionStarter) error) error

func (s *Schema) withGraphRetentionTransactions(ctx context.Context, consume func(transactionStarter) error) error {
	return s.withGraphMaintenanceConnection(ctx, true, func(conn *pgx.Conn) error { return consume(conn) })
}

// applyRuntimeKnowledgeRetention holds the graph maintenance lock during each writable batch.
func (s *Schema) applyRuntimeKnowledgeRetention(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeKnowledgeRetention) (storage.RuntimeKnowledgeRetentionResult, error) {
	return s.applyRuntimeKnowledgeRetentionOn(ctx, key, token, in, s.withGraphRetentionTransactions)
}

func (s *Schema) applyRuntimeKnowledgeRetentionOn(ctx context.Context, key storage.ProjectKey, token string,
	in storage.RuntimeKnowledgeRetention, withTransactions retentionTransactions,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	var result storage.RuntimeKnowledgeRetentionResult
	fingerprint, err := in.Fingerprint()
	if err != nil {
		return result, err
	}
	command := storage.KnowledgeRetentionReceiptKey(key.Project, in.RequestID)
	readReceipt := func(tx pgx.Tx) (*storage.RuntimeKnowledgeRetentionResult, error) {
		if _, err := requireRuntimeOwner(ctx, tx, key.Tenant, token); err != nil {
			return nil, err
		}
		return findRuntimeRetentionReceipt(ctx, commandReceipts{tx, key.Tenant}, command, fingerprint)
	}
	if command.RequestID != "" {
		var prior *storage.RuntimeKnowledgeRetentionResult
		err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
			var err error
			prior, err = readReceipt(tx)
			return err
		})
		if err != nil {
			return result, err
		}
		if prior != nil {
			return *prior, nil
		}
	}
	var preparationUnknown bool
	err = withTransactions(ctx, func(conn transactionStarter) error {
		var batch *postgresRetentionBatch
		err := taskTransaction(ctx, conn, pgx.ReadCommitted, func(tx pgx.Tx) error {
			var err error
			batch, result, err = s.prepareRuntimeRetention(ctx, tx, key, token, in, fingerprint)
			return err
		})
		if err != nil || batch == nil {
			preparationUnknown = errors.Is(err, errUnknownTaskCommit)
			return err
		}
		return taskTransaction(ctx, conn, pgx.ReadCommitted, func(tx pgx.Tx) error {
			var err error
			result, err = s.finishRuntimeRetention(ctx, tx, key, token, fingerprint, *batch)
			return err
		})
	})
	if preparationUnknown && command.RequestID != "" {
		type preparation struct {
			result storage.RuntimeKnowledgeRetentionResult
			batch  *postgresRetentionBatch
		}
		readPreparation := func(tx pgx.Tx) (preparation, error) {
			var saved preparation
			prior, err := readReceipt(tx)
			if err != nil {
				return saved, err
			}
			if prior != nil {
				saved.result = *prior
				return saved, nil
			}
			saved.batch, err = findPendingRuntimeRetention(ctx, tx, key, in.RequestID, fingerprint)
			if err == nil && saved.batch == nil {
				return saved, errUnknownTaskCommit
			}
			return saved, err
		}
		saved, readErr := recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, preparation{}, err, readPreparation)
		if readErr != nil || saved.batch == nil {
			return saved.result, readErr
		}
		// The first session may have disconnected. Confirm the same journal again
		// under a fresh maintenance lock before deleting any objects.
		err = withTransactions(ctx, func(conn transactionStarter) error {
			return taskTransaction(ctx, conn, pgx.ReadCommitted, func(tx pgx.Tx) error {
				current, err := readPreparation(tx)
				if err != nil || current.batch == nil {
					result = current.result
					return err
				}
				result, err = s.finishRuntimeRetention(ctx, tx, key, token, fingerprint, *current.batch)
				return err
			})
		})
	}
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, result, err, func(tx pgx.Tx) (storage.RuntimeKnowledgeRetentionResult, error) {
		prior, err := readReceipt(tx)
		if err != nil {
			return storage.RuntimeKnowledgeRetentionResult{}, err
		}
		if prior == nil {
			return storage.RuntimeKnowledgeRetentionResult{}, errUnknownTaskCommit
		}
		return *prior, nil
	})
}

func findRuntimeRetentionReceipt(ctx context.Context, receipts commandReceipts, key storage.CommandKey,
	fingerprint string,
) (*storage.RuntimeKnowledgeRetentionResult, error) {
	prior, found, err := receipts.Find(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	if prior.Fingerprint != fingerprint {
		return nil, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	var result storage.RuntimeKnowledgeRetentionResult
	if err := json.Unmarshal(prior.Body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// prepareRuntimeRetention commits version deletion and the original graph candidates before external deletion.
func (s *Schema) prepareRuntimeRetention(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string,
	in storage.RuntimeKnowledgeRetention, fingerprint string,
) (*postgresRetentionBatch, storage.RuntimeKnowledgeRetentionResult, error) {
	var result storage.RuntimeKnowledgeRetentionResult
	if err := requireReturnWritable(ctx, tx); err != nil {
		return nil, result, err
	}
	actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
	if err != nil {
		return nil, result, err
	}
	receipts := commandReceipts{tx: tx, tenant: key.Tenant}
	command := storage.KnowledgeRetentionReceiptKey(key.Project, in.RequestID)
	if command.RequestID != "" {
		prior, err := findRuntimeRetentionReceipt(ctx, receipts, command, fingerprint)
		if err != nil {
			return nil, result, err
		}
		if prior != nil {
			return nil, *prior, nil
		}
	}
	pending, err := findPendingRuntimeRetention(ctx, tx, key, in.RequestID, fingerprint)
	if err != nil || pending != nil {
		return pending, result, err
	}

	candidates, err := s.expiredRuntimeGraphObjects(ctx, tx, key, now.Add(-time.Duration(in.BlobMinAgeHours)*time.Hour), in.Limit)
	if err != nil {
		return nil, result, err
	}
	targets, err := s.reserveRuntimeRetentionTargets(candidates)
	if err != nil {
		return nil, result, err
	}
	count, err := retainRuntimeFileVersions(ctx, tx, key, in.MemoryFileRetentionInput, now)
	if err != nil {
		return nil, result, err
	}
	if len(targets) == 0 {
		result.FileVersions = count
		return nil, result, saveRuntimeRetentionResult(ctx, tx, key, actor.ID, command, fingerprint, result, now)
	}
	batch := &postgresRetentionBatch{RequestID: in.RequestID, FileVersions: count, Objects: targets}
	body, err := json.Marshal(batch)
	if err != nil {
		return nil, result, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.knowledge_retention_batches (tenant_id,project_id,request_id,fingerprint,body)
		VALUES($1,$2,$3,$4,$5)`, key.Tenant, key.Project, batch.RequestID, fingerprint, body); err != nil {
		return nil, result, err
	}
	_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, "knowledge_retention_prepared", "", now)
	return batch, result, err
}

func findPendingRuntimeRetention(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, request, fingerprint string) (*postgresRetentionBatch, error) {
	var pending postgresRetentionBatch
	var savedFingerprint string
	var body []byte
	err := tx.QueryRow(ctx, `SELECT request_id, fingerprint, body FROM mantis.knowledge_retention_batches
		WHERE tenant_id=$1 AND project_id=$2`, key.Tenant, key.Project).Scan(&pending.RequestID, &savedFingerprint, &body)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(body, &pending); err != nil {
		return nil, err
	}
	if savedFingerprint != fingerprint || pending.RequestID != request {
		return nil, claimFault("CONFLICT", "A knowledge retention batch is in progress. Retry the original request.")
	}
	return &pending, nil
}

// reserveRuntimeRetentionTargets verifies the configured adapter can durably reconcile the candidates.
func (s *Schema) reserveRuntimeRetentionTargets(candidates []runtimeGraphCandidate) ([]graphblob.RetentionTarget, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if _, ok := s.graphBlobs.(graphblob.JournalStore); !ok {
		return nil, errors.New("graph blob store does not support resumable retention")
	}
	targets := make([]graphblob.RetentionTarget, 0, len(candidates))
	for _, candidate := range candidates {
		target, err := graphblob.ReserveRetentionTarget(candidate.repository, candidate.file)
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

// finishRuntimeRetention revalidates the current references and commits the final receipt once.
func (s *Schema) finishRuntimeRetention(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token, fingerprint string,
	batch postgresRetentionBatch,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	var result storage.RuntimeKnowledgeRetentionResult
	if err := requireReturnWritable(ctx, tx); err != nil {
		return result, err
	}
	actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
	if err != nil {
		return result, err
	}
	blobs, ok := s.graphBlobs.(graphblob.JournalStore)
	if !ok {
		return result, errors.New("graph blob store does not support resumable retention")
	}
	reference := func(repository string) storage.RuntimeRepositoryRef {
		return storage.RuntimeRepositoryRef{ProjectKey: key, RepositoryID: repository}
	}
	graphs, err := graphblob.ReconcileRetention(ctx, blobs, batch.Objects,
		func(repository string) string { return runtimeGraphDirectory(reference(repository)) },
		func(ctx context.Context, repository, digest string) (bool, error) {
			return runtimeGraphReferenced(ctx, tx, reference(repository), digest)
		})
	if err != nil {
		return result, err
	}
	removed, err := tx.Exec(ctx, `DELETE FROM mantis.knowledge_retention_batches
		WHERE tenant_id=$1 AND project_id=$2 AND request_id=$3 AND fingerprint=$4`, key.Tenant, key.Project, batch.RequestID, fingerprint)
	if err != nil {
		return result, err
	}
	if removed.RowsAffected() != 1 {
		return result, errors.New("pending knowledge retention batch disappeared")
	}
	result = storage.RuntimeKnowledgeRetentionResult{FileVersions: batch.FileVersions, GraphObjects: graphs}
	return result, saveRuntimeRetentionResult(ctx, tx, key, actor.ID,
		storage.KnowledgeRetentionReceiptKey(key.Project, batch.RequestID), fingerprint, result, now)
}

// saveRuntimeRetentionResult stores the shared receipt format in the same commit as the completion event.
func saveRuntimeRetentionResult(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor string, command storage.CommandKey,
	fingerprint string, result storage.RuntimeKnowledgeRetentionResult, now time.Time,
) error {
	if command.RequestID != "" {
		body, err := json.Marshal(result)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: key.Tenant}
		if err := receipts.Save(ctx, command, storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
			return err
		}
	}
	if result.FileVersions != 0 || result.GraphObjects != 0 {
		_, err := appendTaskEvent(ctx, tx, key, "", actor, "knowledge_retention_applied", "", now)
		return err
	}
	return nil
}

// requireCompletedKnowledgeRetention keeps incomplete graph batches out of portable storage images.
func requireCompletedKnowledgeRetention(ctx context.Context, db catalog) error {
	var pending bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.knowledge_retention_batches)`).Scan(&pending)
	if err == nil && pending {
		return errors.New("finish pending knowledge retention batches before backup or cutover")
	}
	return err
}

// checkKnowledgeRetentionBatches rejects an incomplete retention table before recording its SQL version.
func checkKnowledgeRetentionBatches(ctx context.Context, db catalog) error {
	var correct bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=5 FROM pg_attribute WHERE attrelid=to_regclass('mantis.knowledge_retention_batches')
			AND attnotnull AND NOT attisdropped AND (
				(attname IN ('tenant_id','project_id','request_id','fingerprint') AND atttypid='text'::regtype)
				OR (attname='body' AND atttypid='bytea'::regtype)))
		AND EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('mantis.knowledge_retention_batches')
			AND contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id)')
		AND EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('mantis.knowledge_retention_batches')
			AND contype='f' AND convalidated AND confrelid=to_regclass('mantis.projects')
			AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, project_id) REFERENCES %projects(tenant_id, id)')`).Scan(&correct)
	if err == nil && !correct {
		return errors.New("PostgreSQL SQL 045 knowledge retention batch table is incomplete")
	}
	return err
}
