// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/sqlite"
)

type pendingKnowledgeRetention struct {
	RequestID    string
	FileVersions int
	Objects      []graphblob.RetentionTarget
}

type knowledgeRetentionStart struct {
	pending *pendingKnowledgeRetention
	result  storage.RuntimeKnowledgeRetentionResult
}

func (s *Store) applyKnowledgeRetention(ctx context.Context, actor Actor, in KnowledgeRetentionInput) (KnowledgeRetentionReport, error) {
	var out KnowledgeRetentionReport
	policy := in.runtimePolicy()
	fingerprint, err := policy.Fingerprint()
	if err != nil {
		return out, err
	}
	key := storage.KnowledgeRetentionReceiptKey(in.Project, in.RequestID)
	if key.RequestID != "" {
		prior, err := authorizedRead(ctx, s, actor, func(tx *sql.Tx) (*storage.RuntimeKnowledgeRetentionResult, error) {
			return findKnowledgeRetentionReceipt(ctx, tx, key, fingerprint)
		})
		if err != nil {
			return out, err
		}
		if prior != nil {
			return knowledgeRetentionReport(in.Project, *prior), nil
		}
	}
	return withGraphMaintenance(ctx, s, func() (KnowledgeRetentionReport, error) {
		if err := s.graphProtectionReady(ctx); err != nil {
			return out, err
		}
		return s.commitKnowledgeRetention(ctx, actor, in, key, fingerprint)
	})
}

func knowledgeRetentionReport(project string, result storage.RuntimeKnowledgeRetentionResult) KnowledgeRetentionReport {
	return KnowledgeRetentionReport{Project: project, Applied: true, FileVersions: result.FileVersions, GraphObjects: result.GraphObjects}
}

func (s *Store) commitKnowledgeRetention(ctx context.Context, actor Actor, in KnowledgeRetentionInput,
	key storage.CommandKey, fingerprint string,
) (KnowledgeRetentionReport, error) {
	var out KnowledgeRetentionReport
	readReceipt := func(tx *sql.Tx) (*storage.RuntimeKnowledgeRetentionResult, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, key.Project); err != nil {
			return nil, err
		}
		return findKnowledgeRetentionReceipt(ctx, tx, key, fingerprint)
	}
	start, err := commandTx(ctx, s.db, key.RequestID, func(tx *sql.Tx) (knowledgeRetentionStart, error) {
		return s.startKnowledgeRetention(ctx, tx, actor, in, key, fingerprint)
	})
	start, err = recoverSQLiteCommandReceipt(ctx, s.db, key.RequestID, start, err, func(tx *sql.Tx, _ error) (knowledgeRetentionStart, error) {
		var saved knowledgeRetentionStart
		prior, err := readReceipt(tx)
		if err != nil {
			return saved, err
		}
		if prior != nil {
			saved.result = *prior
			return saved, nil
		}
		saved.pending, err = findPendingKnowledgeRetention(ctx, tx, key, fingerprint)
		if err == nil && saved.pending == nil {
			err = sql.ErrNoRows
		}
		return saved, err
	})
	if err != nil {
		return out, err
	}
	result := start.result
	if start.pending != nil {
		result, err = commandTx(ctx, s.db, key.RequestID, func(tx *sql.Tx) (storage.RuntimeKnowledgeRetentionResult, error) {
			return s.finishKnowledgeRetention(ctx, tx, actor, key, fingerprint, *start.pending)
		})
		result, err = recoverSQLiteCommandReceipt(ctx, s.db, key.RequestID, result, err,
			func(tx *sql.Tx, _ error) (storage.RuntimeKnowledgeRetentionResult, error) {
				prior, err := readReceipt(tx)
				if err != nil {
					return storage.RuntimeKnowledgeRetentionResult{}, err
				}
				if prior == nil {
					return storage.RuntimeKnowledgeRetentionResult{}, sql.ErrNoRows
				}
				return *prior, nil
			})
		if err != nil {
			return out, err
		}
	}
	return knowledgeRetentionReport(in.Project, result), nil
}

func findKnowledgeRetentionReceipt(ctx context.Context, tx *sql.Tx, key storage.CommandKey,
	fingerprint string,
) (*storage.RuntimeKnowledgeRetentionResult, error) {
	prior, found, err := sqlite.Receipts(tx).Find(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	if prior.Fingerprint != fingerprint {
		return nil, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	var result storage.RuntimeKnowledgeRetentionResult
	if err := json.Unmarshal(prior.Body, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func findPendingKnowledgeRetention(ctx context.Context, tx *sql.Tx, key storage.CommandKey,
	fingerprint string,
) (*pendingKnowledgeRetention, error) {
	saved, found, err := sqlite.ReadPendingKnowledgeRetention(ctx, tx, key.Project)
	if err != nil || !found {
		return nil, err
	}
	var pending pendingKnowledgeRetention
	if err := json.Unmarshal(saved.Body, &pending); err != nil {
		return nil, err
	}
	if pending.RequestID != key.RequestID || saved.Fingerprint != fingerprint {
		return nil, fault("CONFLICT", "A knowledge retention batch is in progress. Retry the original request.")
	}
	return &pending, nil
}

func (s *Store) startKnowledgeRetention(ctx context.Context, tx *sql.Tx, actor Actor, in KnowledgeRetentionInput,
	key storage.CommandKey, fingerprint string,
) (knowledgeRetentionStart, error) {
	var start knowledgeRetentionStart
	if key.RequestID != "" {
		prior, err := findKnowledgeRetentionReceipt(ctx, tx, key, fingerprint)
		if err != nil {
			return start, err
		}
		if prior != nil {
			return knowledgeRetentionStart{result: *prior}, nil
		}
	}
	if err := sqlite.RequireCutoverWritable(ctx, tx); err != nil {
		return start, err
	}
	pendingBatch, err := findPendingKnowledgeRetention(ctx, tx, key, fingerprint)
	if err != nil || pendingBatch != nil {
		return knowledgeRetentionStart{pending: pendingBatch}, err
	}

	versions, graphs, err := s.planKnowledgeRetention(ctx, tx, in)
	if err != nil {
		return start, err
	}
	targets, err := reserveRetentionObjects(graphs)
	if err != nil {
		return start, err
	}
	if len(targets) > 0 {
		if _, ok := s.graphBlobs.(graphblob.JournalStore); !ok {
			return start, errors.New("graph blob store does not support resumable retention")
		}
	}
	if err := sqlite.DeleteMemoryFileVersions(ctx, tx, in.Project, versions); err != nil {
		return start, err
	}
	now := s.now().UnixMilli()
	if len(targets) == 0 {
		start.result.FileVersions = len(versions)
		return start, saveKnowledgeRetentionResult(ctx, tx, actor, key, fingerprint, start.result, now)
	}

	pending := pendingKnowledgeRetention{RequestID: key.RequestID, FileVersions: len(versions), Objects: targets}
	body, err := json.Marshal(pending)
	if err != nil {
		return start, err
	}
	if err := sqlite.SavePendingKnowledgeRetention(ctx, tx, in.Project, storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return start, err
	}
	return knowledgeRetentionStart{pending: &pending}, event(ctx, tx, in.Project, "", actor.ID, "knowledge_retention_prepared", "", now)
}

func reserveRetentionObjects(graphs []expiredGraphObject) ([]graphblob.RetentionTarget, error) {
	out := make([]graphblob.RetentionTarget, 0, len(graphs))
	for _, graph := range graphs {
		target, err := graphblob.ReserveRetentionTarget(graph.repo, graph.candidate)
		if err != nil {
			return nil, err
		}
		out = append(out, target)
	}
	return out, nil
}

func (s *Store) finishKnowledgeRetention(ctx context.Context, tx *sql.Tx, actor Actor, key storage.CommandKey, fingerprint string,
	pending pendingKnowledgeRetention,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	var out storage.RuntimeKnowledgeRetentionResult
	if err := sqlite.RequireCutoverWritable(ctx, tx); err != nil {
		return out, err
	}
	blobs, ok := s.graphBlobs.(graphblob.JournalStore)
	if !ok {
		return out, errors.New("graph blob store does not support resumable retention")
	}
	removed, err := graphblob.ReconcileRetention(ctx, blobs, pending.Objects, nil,
		func(ctx context.Context, repo, digest string) (bool, error) {
			return sqlite.GraphObjectReferenced(ctx, tx, repo, digest)
		})
	if err != nil {
		return out, err
	}
	if err := sqlite.ClearPendingKnowledgeRetention(ctx, tx, key.Project); err != nil {
		return out, err
	}
	out.FileVersions, out.GraphObjects = pending.FileVersions, removed
	return out, saveKnowledgeRetentionResult(ctx, tx, actor, key, fingerprint, out, s.now().UnixMilli())
}

func saveKnowledgeRetentionResult(ctx context.Context, tx *sql.Tx, actor Actor, key storage.CommandKey, fingerprint string,
	result storage.RuntimeKnowledgeRetentionResult, now int64,
) error {
	if key.RequestID != "" {
		body, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if err := sqlite.Receipts(tx).Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
			return err
		}
	}
	if result.FileVersions != 0 || result.GraphObjects != 0 {
		return event(ctx, tx, key.Project, "", actor.ID, "knowledge_retention_applied", "", now)
	}
	return nil
}
