// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (r *RunsRepo) AcquireWorkspaceEditor(runID string, userID int64) error {
	if userID <= 0 {
		return errors.New("请先登录")
	}
	_, err := r.mutateRun(runID, func(ctx context.Context, _ runSnapshot, run domain.Run) (domain.Run, error) {
		if !run.HumanEditable() {
			return domain.Run{}, errors.New("工作区已清理或正在取消，无法编辑")
		}
		return run, r.clearLegacyWorkspaceEditor(ctx, run)
	})
	return err
}

func (r *RunsRepo) WithWorkspaceEditor(runID string, userID int64, write func(domain.Run) error) error {
	return r.withWorkspaceWriter(runID, userID, false, write)
}

func (r *RunsRepo) WithMainBotWorkspace(runID string, userID int64, write func(domain.Run) error) error {
	return r.withWorkspaceWriter(runID, userID, true, write)
}

func (r *RunsRepo) withWorkspaceWriter(runID string, userID int64, mainBot bool, write func(domain.Run) error) error {
	if userID <= 0 {
		return errors.New("请先登录")
	}
	if write == nil {
		return errors.New("workspace writer is required")
	}
	started := false
	_, err := r.mutateRun(runID, func(_ context.Context, _ runSnapshot, run domain.Run) (domain.Run, error) {
		allowed := run.HumanEditable()
		if mainBot {
			stopped := run.WorkspaceCleanedAt.IsZero() && (run.Status == "succeeded" || run.Status == "failed" ||
				run.Status == "cancelled" || (run.Status == "waiting" && run.PauseRequested && !run.CancelRequested))
			allowed = stopped || run.LiveWorkspace()
		}
		if !allowed {
			return domain.Run{}, errors.New("请先停止 LOOP 执行后再编辑工作区")
		}
		if started {
			return domain.Run{}, runstore.ErrWorkspaceInUse
		}
		// The callback can write a file or contact a Runner. Once it is
		// called an aborted Mongo transaction must never rerun it.
		started = true
		return run, write(run)
	})
	return err
}

func (r *RunsRepo) ReleaseWorkspaceEditor(runID string, _ int64, beforeRelease ...func(domain.Run) error) error {
	started := false
	_, err := r.mutateRun(runID, func(ctx context.Context, _ runSnapshot, run domain.Run) (domain.Run, error) {
		if started {
			return domain.Run{}, runstore.ErrWorkspaceInUse
		}
		started = len(beforeRelease) != 0
		for _, finish := range beforeRelease {
			if err := finish(run); err != nil {
				return domain.Run{}, err
			}
		}
		return run, r.clearLegacyWorkspaceEditor(ctx, run)
	})
	return err
}

func (r *RunsRepo) clearLegacyWorkspaceEditor(ctx context.Context, run domain.Run) error {
	if run.WorkspaceEditorID == 0 && run.WorkspaceEditUntil.IsZero() {
		return nil
	}
	run.WorkspaceEditorID, run.WorkspaceEditUntil = 0, time.Time{}
	run.Revision++
	return r.writeSnapshot(ctx, run, bson.D{{Key: "write_revision", Value: run.Revision}})
}
