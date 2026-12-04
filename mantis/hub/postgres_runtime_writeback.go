// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) writebackAccess(actor Actor, project, change string) (storage.TaskWritebackAccess, error) {
	if err := ownerOnly(actor); err != nil {
		return storage.TaskWritebackAccess{}, err
	}
	if err := projectAccess(actor, project); err != nil {
		return storage.TaskWritebackAccess{}, err
	}
	return storage.TaskWritebackAccess{ProjectKey: s.projectKey(project), Change: change, Credential: actor.runtimeCredential}, nil
}

func (s *PostgresRuntime) Pending(ctx context.Context, actor Actor, project, change string) ([]PendingTask, error) {
	access, err := s.writebackAccess(actor, project, change)
	if err != nil {
		return nil, err
	}
	items, err := s.schema.TaskReviews().PendingWriteback(ctx, access)
	if err != nil {
		return nil, err
	}
	return storage.PendingChecklistTasks(items), nil
}

func (s *PostgresRuntime) Acknowledge(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.recordWriteback(ctx, actor, in, "confirmed")
}

func (s *PostgresRuntime) RecordWritebackConflict(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.recordWriteback(ctx, actor, in, "conflict")
}

func (s *PostgresRuntime) recordWriteback(ctx context.Context, actor Actor, in SyncInput, outcome string) (int, error) {
	access, err := s.writebackAccess(actor, in.Project, in.Change)
	if err != nil {
		return 0, err
	}
	report := in.WritebackReport(access, outcome)
	receipt, err := s.schema.TaskReviews().RecordWriteback(ctx, report)
	return receipt.Acknowledged, err
}

func (s *PostgresRuntime) GetWritebackReceipt(ctx context.Context, actor Actor, project, change, id string) (WritebackRecord, error) {
	access, err := s.writebackAccess(actor, project, change)
	if err != nil {
		return WritebackRecord{}, err
	}
	stored, err := s.schema.TaskReviews().ReadWritebackReceipt(ctx, access, id)
	if err != nil {
		return WritebackRecord{}, err
	}
	return WritebackRecord{SyncInput: stored.Report.SyncInput(), Outcome: stored.Receipt.Outcome, RecordedAt: stored.Receipt.RecordedAt}, nil
}
