// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

var _ storage.TaskReviews = (*TenantStore)(nil)

type runtimeWritebackReceipt struct {
	Fingerprint string
	Record      storage.TaskWritebackRecord
}

func writebackReceiptKey(in storage.TaskWritebackAccess, id string) string {
	return "receipt/writeback/" + in.Project + "/" + in.Change + "/" + id
}

func (s *TenantStore) readWritebackProject(ctx context.Context, in storage.TaskWritebackAccess) (_ Snapshot, resultErr error) {
	if !validProject(in.ProjectKey) || !storage.ValidRuntimeIdentifier(in.Change) {
		return Snapshot{}, runtimeFault("VALIDATION", "A valid project and change are required.")
	}
	snap, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return Snapshot{}, err
	}
	defer func() {
		if resultErr != nil {
			snap.finishSnapshotRead(ctx, &resultErr)
		}
	}()
	_, err = ownerProject(ctx, snap, in.ProjectKey, in.Credential)
	return snap, err
}

func (s *TenantStore) PendingWriteback(ctx context.Context, in storage.TaskWritebackAccess) (_ []storage.ApprovedTask, resultErr error) {
	snap, err := s.readWritebackProject(ctx, in)
	if err != nil {
		return nil, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	plan, found, err := record[runtimePlan](ctx, snap, runtimePlanKey(in.Project, in.Change))
	if err != nil || !found {
		return nil, err
	}
	source, err := runtimePlanSource(ctx, snap, in, plan)
	if err != nil {
		return nil, err
	}
	var pending []storage.ApprovedTask
	for _, key := range plan.Keys {
		item, row, found, err := approvedChecklistTask(ctx, snap, in, key)
		if err != nil {
			return nil, err
		}
		if row.ID == "" {
			return nil, ErrNodeIntegrity
		}
		if found && row.SyncStatus != "synced" {
			item.Source = source
			pending = append(pending, item)
		}
	}
	return pending, nil
}

func runtimePlanSource(ctx context.Context, snap Snapshot, in storage.TaskWritebackAccess, plan runtimePlan) (*storage.TaskPlanSource, error) {
	if plan.RepositoryID == "" {
		return nil, nil
	}
	repo, found, err := readRuntimeRepository(ctx, snap, in.Project, plan.RepositoryID)
	if err != nil {
		return nil, err
	}
	if !found || !storage.ValidSHA256(plan.Digest) {
		return nil, ErrNodeIntegrity
	}
	return &storage.TaskPlanSource{RepositoryID: repo.ID, Remote: repo.Remote, SourceSHA256: plan.Digest,
		Path: repoidentity.ChecklistPath(repo.OpenSpecRoot, in.Change)}, nil
}

func approvedChecklistTask(ctx context.Context, snap Snapshot, in storage.TaskWritebackAccess, key string) (storage.ApprovedTask, storage.RuntimeTask, bool, error) {
	var item storage.ApprovedTask
	index, found, err := record[checklistTask](ctx, snap, checklistTaskKey(in.Project, in.Change, key))
	if err != nil || !found {
		return item, storage.RuntimeTask{}, false, err
	}
	row, err := loadTaskRecord(ctx, snap, in.Project, index.ID)
	if err != nil {
		return item, row, false, err
	}
	if row.Source != "openspec" || row.Change != in.Change || row.Key != key || !storage.ValidSHA256(index.Fingerprint) {
		return item, row, false, ErrNodeIntegrity
	}
	if row.Status != "done" || row.Revision == 0 {
		return item, row, false, nil
	}
	item = storage.ApprovedTask{TaskID: row.ID, SpecKey: key, Fingerprint: index.Fingerprint, Revision: row.Revision}
	if row.SyncStatus == "synced" {
		return item, row, true, nil
	}
	intent, found, err := record[reviewWritebackIntent](ctx, snap, reviewWritebackKey(in.Project, in.Change, row.ID))
	if err == nil && (!found || intent.TaskID != row.ID || intent.Revision != row.Revision || intent.SpecKey != key || intent.Change != in.Change) {
		err = ErrNodeIntegrity
	}
	return item, row, err == nil, err
}

func (s *TenantStore) RecordWriteback(ctx context.Context, in storage.TaskWritebackReport) (storage.TaskWritebackReceipt, error) {
	var empty storage.TaskWritebackReceipt
	if err := storage.ValidateTaskWritebackReport(in); err != nil {
		return empty, err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return empty, err
	}
	fingerprint := contentRef(raw)
	key := writebackReceiptKey(in.TaskWritebackAccess, in.ConfirmationID)
	out, err := runRuntimeMutation(ctx, s, in.Tenant, func(tx *runtimeMutation) (storage.TaskWritebackReceipt, error) {
		project, err := ownerProject(ctx, tx.snapshot, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		prior, found, err := record[runtimeWritebackReceipt](ctx, tx.snapshot, key)
		if err != nil {
			return empty, err
		}
		if found {
			return previousWritebackReceipt(prior, fingerprint)
		}
		return tx.recordWriteback(ctx, project, in, key, fingerprint)
	})
	if !errors.Is(err, ErrCommitUnknown) {
		return out, err
	}
	saved, err := s.readWritebackReceipt(ctx, in.TaskWritebackAccess, in.ConfirmationID)
	if err == nil {
		return previousWritebackReceipt(saved, fingerprint)
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && (fault.Code == "UNAUTHORIZED" || fault.Code == "FORBIDDEN") {
		return empty, err
	}
	return empty, runtimeFault("COMMIT_UNKNOWN", "Replay the original writeback report with the same confirmation ID.")
}

func previousWritebackReceipt(prior runtimeWritebackReceipt, fingerprint string) (storage.TaskWritebackReceipt, error) {
	if prior.Fingerprint != fingerprint {
		return storage.TaskWritebackReceipt{}, runtimeFault("CONFLICT", "Confirmation ID was used for a different writeback report.")
	}
	return prior.Record.Receipt, nil
}

func (tx *runtimeMutation) recordWriteback(ctx context.Context, project runtimeProject, in storage.TaskWritebackReport, key, fingerprint string) (storage.TaskWritebackReceipt, error) {
	var empty storage.TaskWritebackReceipt
	plan, found, err := record[runtimePlan](ctx, tx.snapshot, runtimePlanKey(in.Project, in.Change))
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, runtimeFault("CONFLICT", "The writeback report no longer matches an approved plan.")
	}
	source, err := runtimePlanSource(ctx, tx.snapshot, in.TaskWritebackAccess, plan)
	if err != nil {
		return empty, err
	}
	if (source == nil && (in.RepositoryID != "" || in.Path != "")) ||
		(source != nil && (in.RepositoryID != source.RepositoryID || in.Path != source.Path)) {
		return empty, runtimeFault("CONFLICT", "The writeback report must match the change's repository and checklist path.")
	}
	at, err := leaseTime(ctx, tx.snapshot)
	if err != nil {
		return empty, err
	}
	for _, item := range in.Tasks {
		if (source == nil && item.Source != nil) || (source != nil && (item.Source == nil || *source != *item.Source)) {
			return empty, runtimeFault("CONFLICT", "The checklist source changed after the pending tasks were read.")
		}
		if err := tx.updateChecklistSync(ctx, &project, in, item, at); err != nil {
			return empty, err
		}
	}
	receipt := storage.TaskWritebackReceipt{Acknowledged: len(in.Tasks), Outcome: in.Outcome, FileSHA256: in.FileSHA256, RecordedAt: at}
	value := runtimeWritebackReceipt{Fingerprint: fingerprint, Record: storage.TaskWritebackRecord{Report: in, Receipt: receipt}}
	tx.fenceLeaseTime(at, time.Time{})
	if err := tx.put("project/"+project.ID, project); err != nil {
		return empty, err
	}
	return receipt, tx.put(key, value)
}

func (tx *runtimeMutation) updateChecklistSync(ctx context.Context, project *runtimeProject, in storage.TaskWritebackReport, want storage.ApprovedTask, at time.Time) error {
	have, row, found, err := approvedChecklistTask(ctx, tx.snapshot, in.TaskWritebackAccess, want.SpecKey)
	if err != nil {
		return err
	}
	want.Source = nil // The report's source was already checked against the plan.
	if !found || have != want {
		return runtimeFault("CONFLICT", "The writeback report no longer matches an approved submission.")
	}
	conflict := in.Outcome == "conflict"
	if row.SyncStatus == "synced" || (conflict && row.SyncStatus == "conflict") {
		return nil
	}
	if row.Version == math.MaxInt64 {
		return ErrNodeIntegrity
	}
	row.Version++
	kind := "spec_sync_conflict"
	row.SyncStatus = "conflict"
	if !conflict {
		row.SyncStatus, kind = "synced", "spec_synced"
		tx.changes = append(tx.changes, Mutation{Key: reviewWritebackKey(in.Project, in.Change, row.ID), Delete: true})
	}
	if err := tx.put(taskRecordKey(in.Project, row.ID), row); err != nil {
		return err
	}
	return tx.event(project, storage.RuntimeProjectEvent{TaskID: row.ID, Actor: runtimeOwner, Kind: kind, Status: row.Status, At: at})
}

func (s *TenantStore) ReadWritebackReceipt(ctx context.Context, in storage.TaskWritebackAccess, id string) (storage.TaskWritebackRecord, error) {
	prior, err := s.readWritebackReceipt(ctx, in, id)
	return prior.Record, err
}

func (s *TenantStore) readWritebackReceipt(ctx context.Context, in storage.TaskWritebackAccess, id string) (_ runtimeWritebackReceipt, resultErr error) {
	var empty runtimeWritebackReceipt
	if !storage.ValidRuntimeIdentifier(id) {
		return empty, runtimeFault("VALIDATION", "A valid confirmation ID is required.")
	}
	snap, err := s.readWritebackProject(ctx, in)
	if err != nil {
		return empty, err
	}
	defer snap.finishSnapshotRead(ctx, &resultErr)
	prior, found, err := record[runtimeWritebackReceipt](ctx, snap, writebackReceiptKey(in, id))
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, runtimeFault("NOT_FOUND", "Writeback confirmation not found for this change.")
	}
	return prior, nil
}
