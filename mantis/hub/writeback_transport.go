// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
)

type checklistWriteback interface {
	Pending(context.Context, Actor, string, string) ([]PendingTask, error)
	Acknowledge(context.Context, Actor, SyncInput) (int, error)
	RecordWritebackConflict(context.Context, Actor, SyncInput) (int, error)
	GetWritebackReceipt(context.Context, Actor, string, string, string) (WritebackRecord, error)
}

func registerWritebackRoutes(m *http.ServeMux, s checklistWriteback) {
	const changeRoute = "GET " + APIPrefix + "/projects/{project}/changes/{change}/"
	m.HandleFunc(changeRoute+"pending", read(func(ctx context.Context, actor Actor, r *http.Request) ([]PendingTask, error) {
		return s.Pending(ctx, actor, r.PathValue("project"), r.PathValue("change"))
	}))
	m.HandleFunc("POST "+APIPrefix+"/openspec/ack", action(func(ctx context.Context, actor Actor, in SyncInput) (SyncReceipt, error) {
		n, err := s.Acknowledge(ctx, actor, in)
		return SyncReceipt{Acknowledged: n, ConfirmationID: in.ConfirmationID, FileSHA256: in.FileSHA256}, err
	}))
	m.HandleFunc("POST "+APIPrefix+"/openspec/conflict", action(func(ctx context.Context, actor Actor, in SyncInput) (SyncReceipt, error) {
		n, err := s.RecordWritebackConflict(ctx, actor, in)
		return SyncReceipt{Acknowledged: n, ConfirmationID: in.ConfirmationID, FileSHA256: in.FileSHA256}, err
	}))
	m.HandleFunc(changeRoute+"writeback-receipts/{id}", read(func(ctx context.Context, actor Actor, r *http.Request) (WritebackRecord, error) {
		return s.GetWritebackReceipt(ctx, actor, r.PathValue("project"), r.PathValue("change"), r.PathValue("id"))
	}))
}

func registerWritebackTools(r *mcpRegistry, s checklistWriteback) {
	tool(r, ownerTool, "spec_sync_pending", "List the approved checklist entries and their workspace verification coordinates.", func(ctx context.Context, a Actor, in changeRef) ([]PendingTask, error) {
		return s.Pending(ctx, a, in.Project, in.Change)
	})
	tool(r, ownerTool, "mark_spec_synced", "Confirm the actual tasks.md writeback using its source and approval revision.", s.Acknowledge)
}
