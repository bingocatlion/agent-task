// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	assetCatalogTable      = "mantis_execution_asset_catalog"
	assetCatalogFileTable  = "mantis_execution_asset_files"
	assetCatalogPartition  = "execution"
	assetKindAgent         = 1
	assetKindRule          = 2
	assetKindSkill         = 3
	assetKindMCP           = 4
	assetKindAgentHistory  = 5
	assetCatalogAttempts   = 12
	assetCatalogPageSize   = 64
	assetCatalogRowBytes   = 4 << 20
	assetCatalogBatchBytes = 8 << 20
	assetCatalogBatchRows  = 128
)

var (
	_                            assetstore.WorkflowAgentScopes = (*AssetsRepo)(nil)
	ErrAssetCatalogCommitUnknown                                = errors.New("ScyllaDB asset catalog commit could not be confirmed")
	errAssetCatalogInvalid                                      = errors.New("invalid ScyllaDB asset catalog record")
)

// AssetsRepo keeps metadata and cross-asset sharing decisions in one CQL
// partition. Immutable file snapshots live separately from that authority.
type AssetsRepo struct {
	session           *gocql.Session
	table, fileChunks string
	sandboxes         *SandboxRepo
}

func OpenAssetsRepo(ctx context.Context, session *gocql.Session, keyspace string, sandboxes *SandboxRepo) (*AssetsRepo, error) {
	if sandboxes == nil || sandboxes.session != session || sandboxes.profiles != qualifiedTable(keyspace, sandboxTable) {
		return nil, errors.New("ScyllaDB assets require the sandbox catalog in the same keyspace")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < catalogAssetStoreVersion || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB assets require a current audited catalog")
	}
	return &AssetsRepo{session: session, table: qualifiedTable(keyspace, assetCatalogTable),
		fileChunks: qualifiedTable(keyspace, assetCatalogFileTable), sandboxes: sandboxes}, nil
}

func (r *AssetsRepo) LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error) {
	// Workflow writes validate their sandbox against a direct authority read.
	snapshot, found, err := r.sandboxes.SandboxForDelete(ctx, id)
	return snapshot.Profile, found, err
}

type assetCatalogKey struct {
	kind        int
	id, variant string
}

type assetCatalogRecord struct {
	key            assetCatalogKey
	payload, files []byte
}

type assetCatalogHead struct {
	revision  int64
	operation gocql.UUID
	now       time.Time
}

type assetCatalogChange struct {
	record  assetCatalogRecord
	deleted bool
}

type assetCatalogMutation struct {
	repo    *AssetsRepo
	ctx     context.Context
	head    assetCatalogHead
	changes map[assetCatalogKey]assetCatalogChange
}

func validAssetCatalogKey(key assetCatalogKey) bool {
	if !validProjectID(key.id) {
		return false
	}
	if key.kind == assetKindAgentHistory {
		return key.variant != "" && len(key.variant) <= 191 && strings.TrimSpace(key.variant) == key.variant
	}
	return key.kind >= assetKindAgent && key.kind <= assetKindMCP && key.variant == ""
}

func validAssetCatalogRecord(record assetCatalogRecord) bool {
	return validAssetCatalogKey(record.key) && len(record.payload) > 0 && len(record.payload)+len(record.files) <= assetCatalogRowBytes
}

func (r *AssetsRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *AssetsRepo) readAssetCatalogHead(ctx context.Context) (assetCatalogHead, error) {
	var head assetCatalogHead
	var millis int64
	query := "SELECT revision,operation_id,toUnixTimestamp(now()) FROM " + r.table + " WHERE catalog=? AND kind=0 AND asset_id='' AND variant=''"
	err := r.query(ctx, query, assetCatalogPartition).Consistency(gocql.LocalSerial).Scan(&head.revision, &head.operation, &millis)
	if errors.Is(err, gocql.ErrNotFound) {
		return assetCatalogHead{now: time.Now().UTC()}, nil
	}
	if err != nil {
		return assetCatalogHead{}, err
	}
	if head.revision <= 0 || head.operation == (gocql.UUID{}) || millis <= 0 {
		return assetCatalogHead{}, errAssetCatalogInvalid
	}
	head.now = time.UnixMilli(millis).UTC()
	return head, nil
}

func (r *AssetsRepo) readAsset(ctx context.Context, key assetCatalogKey) (assetCatalogRecord, bool, error) {
	if !validAssetCatalogKey(key) {
		return assetCatalogRecord{}, false, nil
	}
	record := assetCatalogRecord{key: key}
	var rev int64
	var op gocql.UUID
	query := "SELECT revision,operation_id,payload,files FROM " + r.table + " WHERE catalog=? AND kind=? AND asset_id=? AND variant=?"
	err := r.query(ctx, query, assetCatalogPartition, key.kind, key.id, key.variant).Consistency(gocql.LocalSerial).
		Scan(&rev, &op, &record.payload, &record.files)
	if errors.Is(err, gocql.ErrNotFound) {
		return assetCatalogRecord{}, false, nil
	}
	if err != nil {
		return assetCatalogRecord{}, false, err
	}
	if rev <= 0 || op == (gocql.UUID{}) || !validAssetCatalogRecord(record) {
		return assetCatalogRecord{}, false, errAssetCatalogInvalid
	}
	return record, true, nil
}

func (tx *assetCatalogMutation) read(key assetCatalogKey) (assetCatalogRecord, bool, error) {
	if change, ok := tx.changes[key]; ok {
		return change.record, !change.deleted, nil
	}
	return tx.repo.readAsset(tx.ctx, key)
}

func (tx *assetCatalogMutation) put(record assetCatalogRecord) {
	tx.changes[record.key] = assetCatalogChange{record: record}
}

func (tx *assetCatalogMutation) delete(key assetCatalogKey) {
	tx.changes[key] = assetCatalogChange{record: assetCatalogRecord{key: key}, deleted: true}
}

func sameAssetCatalogHead(a, b assetCatalogHead) bool {
	return a.revision == b.revision && a.operation == b.operation
}

func (r *AssetsRepo) viewAssets(ctx context.Context, read func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range assetCatalogAttempts {
		first, err := r.readAssetCatalogHead(ctx)
		if err != nil {
			return err
		}
		result := read(ctx)
		last, err := r.readAssetCatalogHead(ctx)
		if err != nil {
			return err
		}
		if sameAssetCatalogHead(first, last) {
			return result
		}
	}
	return assetstore.ErrChanged
}

func (r *AssetsRepo) listAssets(ctx context.Context, kind int, idFilter string) ([]assetCatalogRecord, error) {
	var records []assetCatalogRecord
	err := r.viewAssets(ctx, func(ctx context.Context) error {
		var err error
		records, err = r.assetRows(ctx, kind, idFilter, "", "", 0)
		return err
	})
	return records, err
}

func (r *AssetsRepo) assetRows(ctx context.Context, kind int, id, lower, upper string, limit int) ([]assetCatalogRecord, error) {
	query := "SELECT asset_id,variant,revision,operation_id,payload,files FROM " + r.table + " WHERE catalog=? AND kind=?"
	args := []any{assetCatalogPartition, kind}
	if id != "" {
		query += " AND asset_id=?"
		args = append(args, id)
	}
	if limit > 0 {
		query += " AND variant>=? AND variant<? ORDER BY variant DESC LIMIT ?"
		args = append(args, lower, upper, limit)
	}
	iter := r.query(ctx, query, args...).Consistency(gocql.LocalQuorum).PageSize(assetCatalogPageSize).Iter()
	rows := make([]assetCatalogRecord, 0)
	for {
		record := assetCatalogRecord{key: assetCatalogKey{kind: kind}}
		var revision int64
		var op gocql.UUID
		if !iter.Scan(&record.key.id, &record.key.variant, &revision, &op, &record.payload, &record.files) {
			break
		}
		if revision <= 0 || op == (gocql.UUID{}) || !validAssetCatalogRecord(record) {
			_ = iter.Close()
			return nil, errAssetCatalogInvalid
		}
		rows = append(rows, record)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return rows, nil
}

// mutateAssets reruns the callback against a fresh catalog revision on a
// definite CAS conflict. Callbacks must only stage metadata in tx.
func (r *AssetsRepo) mutateAssets(ctx context.Context, mutate func(*assetCatalogMutation) error) error {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range assetCatalogAttempts {
		head, err := r.readAssetCatalogHead(ctx)
		if err != nil {
			return err
		}
		tx := &assetCatalogMutation{repo: r, ctx: ctx, head: head, changes: map[assetCatalogKey]assetCatalogChange{}}
		result := mutate(tx)
		if result != nil || len(tx.changes) == 0 {
			last, err := r.readAssetCatalogHead(ctx)
			if err != nil {
				return err
			}
			if sameAssetCatalogHead(head, last) {
				return result
			}
			continue
		}
		if applied, err := r.commitAssets(ctx, tx); err != nil || applied {
			return err
		}
	}
	return assetstore.ErrChanged
}

func (r *AssetsRepo) commitAssets(ctx context.Context, tx *assetCatalogMutation) (bool, error) {
	if tx.head.revision == math.MaxInt64 {
		return false, errAssetCatalogInvalid
	}
	keys := make([]assetCatalogKey, 0, len(tx.changes))
	total := 0
	for key, change := range tx.changes {
		if !validAssetCatalogKey(key) || !change.deleted && !validAssetCatalogRecord(change.record) {
			return false, errAssetCatalogInvalid
		}
		total += len(change.record.payload) + len(change.record.files)
		keys = append(keys, key)
	}
	if len(keys) > assetCatalogBatchRows || total > assetCatalogBatchBytes {
		return false, apperr.New(apperr.Invalid, "asset change exceeds the supported atomic metadata size")
	}
	slices.SortFunc(keys, func(a, b assetCatalogKey) int {
		if order := cmp.Compare(a.kind, b.kind); order != 0 {
			return order
		}
		if order := cmp.Compare(a.id, b.id); order != 0 {
			return order
		}
		return cmp.Compare(a.variant, b.variant)
	})
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	revision := tx.head.revision + 1
	batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	if tx.head.revision == 0 {
		batch.Query("INSERT INTO "+r.table+" (catalog,kind,asset_id,variant,revision,operation_id) VALUES (?,0,'','',?,?) IF NOT EXISTS", assetCatalogPartition, revision, op)
	} else {
		batch.Query("UPDATE "+r.table+" SET revision=?,operation_id=? WHERE catalog=? AND kind=0 AND asset_id='' AND variant='' IF revision=? AND operation_id=?",
			revision, op, assetCatalogPartition, tx.head.revision, tx.head.operation)
	}
	for _, key := range keys {
		change := tx.changes[key]
		if change.deleted {
			batch.Query("DELETE FROM "+r.table+" WHERE catalog=? AND kind=? AND asset_id=? AND variant=?", assetCatalogPartition, key.kind, key.id, key.variant)
			continue
		}
		batch.Query("INSERT INTO "+r.table+" (catalog,kind,asset_id,variant,revision,operation_id,payload,files) VALUES (?,?,?,?,?,?,?,?)",
			assetCatalogPartition, key.kind, key.id, key.variant, revision, op, change.record.payload, change.record.files)
	}
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	observed, readErr := r.readAssetCatalogHead(proof)
	if readErr == nil && observed.revision == revision && observed.operation == op {
		return true, nil
	}
	return false, errors.Join(ErrAssetCatalogCommitUnknown, err)
}
