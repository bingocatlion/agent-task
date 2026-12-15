// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

const (
	repositoryTransferPlanned   = "planned"
	repositoryTransferCommitted = "committed"
	repositoryTransferAborted   = "aborted"
)

var errRepositoryTransferState = errors.New("invalid ScyllaDB repository transfer state")

type repositoryTransfer struct {
	SourceProject    string
	SourceScope      gocql.UUID
	SourceVersion    int64
	SourceOperation  gocql.UUID
	SourceCreatedAt  time.Time
	SourceUpdatedAt  time.Time
	DestinationScope gocql.UUID
	Destination      domain.Repository
}

// The project marker identifies one durable directory receipt. It stays
// unambiguous for repository IDs that contain separators or Unicode.
func repositoryTransferMarker(repositoryID, moveID string) string {
	return "v1." + base64.RawURLEncoding.EncodeToString([]byte(repositoryID)) + "." + moveID
}

func parseRepositoryTransferMarker(marker string) (repositoryID, moveID string, valid bool) {
	if len(marker) > 300 {
		return "", "", false
	}
	parts := strings.Split(marker, ".")
	if len(parts) != 3 || parts[0] != "v1" || !validRepositoryTransferID(parts[2]) {
		return "", "", false
	}
	id, err := base64.RawURLEncoding.DecodeString(parts[1])
	return string(id), parts[2], err == nil && validProjectID(string(id)) && repositoryTransferMarker(string(id), parts[2]) == marker
}

func validRepositoryTransferID(id string) bool {
	uuid, err := gocql.ParseUUID(id)
	return err == nil && uuid != (gocql.UUID{}) && uuid.String() == id
}

func decodeRepositoryTransfer(row repositoryDirectoryRow) (repositoryTransfer, error) {
	var plan repositoryTransfer
	if !validProjectID(row.id) || !validRepositoryTransferID(row.recordID) || row.moveID != row.recordID ||
		row.version < 1 || row.op == (gocql.UUID{}) || json.Unmarshal(row.payload, &plan) != nil ||
		!validProjectID(plan.SourceProject) || !validProjectID(row.projectID) || plan.SourceProject == row.projectID ||
		plan.SourceScope == (gocql.UUID{}) || plan.DestinationScope != row.scope || row.scope == (gocql.UUID{}) ||
		plan.SourceScope == plan.DestinationScope || plan.SourceVersion < 1 || plan.SourceOperation == (gocql.UUID{}) ||
		plan.SourceCreatedAt.IsZero() || plan.SourceUpdatedAt.IsZero() || plan.Destination.ID != row.id ||
		plan.Destination.ProjectID != row.projectID || !plan.Destination.CreatedAt.Equal(plan.SourceCreatedAt) ||
		!plan.Destination.UpdatedAt.After(plan.SourceUpdatedAt) || repositorystore.Validate(plan.Destination, true) != nil {
		return repositoryTransfer{}, errRepositoryTransferState
	}
	switch row.phase {
	case repositoryTransferPlanned, repositoryTransferCommitted, repositoryTransferAborted:
		return plan, nil
	default:
		return repositoryTransfer{}, errRepositoryTransferState
	}
}

func repositoryTransferConflict() error {
	return apperr.New(apperr.Conflict, "仓库正在变更，请刷新后重试")
}

func (r *RepositoriesRepo) transferRepository(ctx context.Context, next, previous domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	receipt, plan, err := r.beginRepositoryTransfer(ctx, next, previous, actor)
	if err != nil {
		return domain.Repository{}, err
	}
	if err := r.stageRepositoryTransfer(ctx, receipt, plan, actor); err != nil {
		r.tryFinishRepositoryTransfer(ctx, receipt)
		return domain.Repository{}, err
	}
	result, err := r.publishRepositoryTransfer(ctx, receipt, plan, actor)
	if err != nil {
		if observed := r.tryFinishRepositoryTransfer(ctx, receipt); observed.phase == repositoryTransferCommitted {
			return plan.Destination, nil
		}
		return domain.Repository{}, err
	}
	// Publication is durable. Each side can finish the guarded cleanup after
	// a process exit. Cleanup failure does not undo an accepted transfer.
	r.tryFinishRepositoryTransfer(ctx, result)
	return plan.Destination, nil
}

func (r *RepositoriesRepo) beginRepositoryTransfer(ctx context.Context, next, previous domain.Repository,
	actor repositorystore.Actor,
) (repositoryDirectoryRow, repositoryTransfer, error) {
	var empty repositoryDirectoryRow
	if next.ID != previous.ID || !validProjectID(previous.ProjectID) || !validProjectID(next.ProjectID) || previous.ProjectID == next.ProjectID {
		return empty, repositoryTransfer{}, apperr.New(apperr.Invalid, "无效的仓库转移项目")
	}
	source, found, err := r.readRepositoryProject(ctx, previous.ProjectID)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	if !found {
		return empty, repositoryTransfer{}, apperr.New(apperr.Invalid, "project not found")
	}
	if err := repositoryProjectActor(source, actor); err != nil {
		return empty, repositoryTransfer{}, err
	}
	destination, found, err := r.readRepositoryProject(ctx, next.ProjectID)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	if !found {
		return empty, repositoryTransfer{}, apperr.New(apperr.Invalid, "project not found")
	}
	if err := repositoryProjectActor(destination, actor); err != nil {
		return empty, repositoryTransfer{}, err
	}
	// A normal retry must resolve an older mover's surviving markers.
	// Check permission in both projects before triggering any recovery.
	source, catalog, err := r.repositoryProjectForWrite(ctx, previous.ProjectID, actor)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	if _, _, err := r.repositoryProjectForWrite(ctx, next.ProjectID, actor); err != nil {
		return empty, repositoryTransfer{}, err
	}
	head, found, err := r.currentRepositoryDirectory(ctx, next.ID)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	if !found || head.projectID != source.id || head.phase != repositoryHeadActive {
		return empty, repositoryTransfer{}, repositoryTransferConflict()
	}
	current, found := repositoryEntry(catalog, head)
	if !found || !sameRepositoryDefinition(current, previous) {
		return empty, repositoryTransfer{}, repositoryTransferConflict()
	}
	next, err = prepareRepositoryDefinition(next, current, actor)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	scope, err := gocql.RandomUUID()
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	move, err := gocql.RandomUUID()
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	plan := repositoryTransfer{SourceProject: source.id, SourceScope: head.scope, SourceVersion: head.version,
		SourceOperation: head.op, SourceCreatedAt: current.CreatedAt, SourceUpdatedAt: current.UpdatedAt,
		DestinationScope: scope, Destination: next}
	body, err := json.Marshal(plan)
	if err != nil {
		return empty, repositoryTransfer{}, errRepositoryTransferState
	}
	receipt := repositoryDirectoryRow{id: next.ID, recordID: move.String(), projectID: next.ProjectID,
		scope: scope, version: 1, op: op, moveID: move.String(), phase: repositoryTransferPlanned, payload: body}
	applied, err := r.writeRepositoryDirectory(ctx, repositoryDirectoryRow{}, receipt)
	if err != nil {
		return empty, repositoryTransfer{}, err
	}
	if !applied {
		return empty, repositoryTransfer{}, repositoryTransferConflict()
	}
	return receipt, plan, nil
}

func (p repositoryTransfer) matchesSourceHead(head repositoryDirectoryRow) bool {
	return head.projectID == p.SourceProject && head.phase == repositoryHeadActive && head.scope == p.SourceScope &&
		head.version == p.SourceVersion && head.op == p.SourceOperation
}

func (r *RepositoriesRepo) transferReceipt(ctx context.Context, repositoryID, moveID string) (repositoryDirectoryRow, repositoryTransfer, error) {
	receipt, found, err := r.readRepositoryDirectory(ctx, repositoryID, moveID)
	if err != nil {
		return repositoryDirectoryRow{}, repositoryTransfer{}, err
	}
	if !found {
		return repositoryDirectoryRow{}, repositoryTransfer{}, errRepositoryTransferState
	}
	plan, err := decodeRepositoryTransfer(receipt)
	return receipt, plan, err
}

func (r *RepositoriesRepo) publishRepositoryTransfer(ctx context.Context, receipt repositoryDirectoryRow,
	plan repositoryTransfer, actor repositorystore.Actor,
) (repositoryDirectoryRow, error) {
	if receipt.phase != repositoryTransferPlanned || receipt.version == math.MaxInt64 || plan.SourceVersion == math.MaxInt64 {
		return repositoryDirectoryRow{}, repositoryTransferConflict()
	}
	if err := r.verifyStagedRepositoryTransfer(ctx, receipt, plan, actor); err != nil {
		return repositoryDirectoryRow{}, err
	}
	result := receipt
	result.version++
	result.phase = repositoryTransferCommitted
	var err error
	result.op, err = gocql.RandomUUID()
	if err != nil {
		return repositoryDirectoryRow{}, err
	}
	batch := r.session.Batch(gocql.LoggedBatch).WithContext(ctx).
		SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	batch.Query("UPDATE "+r.directory+" SET project_id=?,scope_id=?,row_version=?,operation_id=?,move_id=?"+
		" WHERE repository_id=? AND record_id=? IF row_version=? AND operation_id=? AND phase=?", result.projectID,
		result.scope, plan.SourceVersion+1, result.op, result.recordID, receipt.id, repositoryHeadRecord, plan.SourceVersion, plan.SourceOperation, repositoryHeadActive)
	batch.Query("UPDATE "+r.directory+" SET row_version=?,operation_id=?,phase=?"+
		" WHERE repository_id=? AND record_id=? IF row_version=? AND operation_id=? AND phase=?", result.version, result.op, result.phase,
		receipt.id, receipt.recordID, receipt.version, receipt.op, repositoryTransferPlanned)
	applied, rows, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	if err == nil && applied {
		return result, nil
	}
	// A serial receipt read can recover precisely this batch across a lost
	// acknowledgement. A different worker's abort never becomes a success.
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, _, readErr := r.transferReceipt(check, receipt.id, receipt.recordID)
	if readErr == nil && observed.version == result.version && observed.op == result.op && observed.phase == repositoryTransferCommitted {
		return observed, nil
	}
	if err == nil || readErr == nil && observed.phase == repositoryTransferAborted {
		return repositoryDirectoryRow{}, repositoryTransferConflict()
	}
	return repositoryDirectoryRow{}, errors.New("ScyllaDB 仓库转移提交结果暂未确认")
}
