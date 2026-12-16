// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
)

// RecoveryFence must hold the exclusive, externally issued lease throughout
// use, rechecking owner, registration, sealed sources and the current pointer.
// No general Runner session, migration reader or 056 Worker implements it.
type RecoveryFence interface {
	WithRunnerRecovery(context.Context, domain.RunnerRecoveryGrant, func(context.Context) error) error
}

const recoveryReceiptName = ".mantis-recovery.json"

func recoveryHash(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

// RecoverCheckpoint uses a dedicated outbound control connection. It never
// enters the task loop, accepts ordinary workspace commands or mints a lease.
// The caller supplies a trusted local fence, never one from the peer.
func (d *Daemon) RecoverCheckpoint(ctx context.Context, g domain.RunnerRecoveryGrant, fence RecoveryFence) error {
	h := g.Head
	if fence == nil || !h.Valid() || h.Size > runtime.WorkspaceCheckpointArchiveMaxBytes || !validBoundRunID(h.RunID) || !validBoundRunID(h.RunnerID) || !domain.ValidRunnerWorkspaceIdentity(g.OperationSHA256) || !domain.ValidRunnerWorkspaceIdentity(g.SessionSHA256) || d.cfg.DefaultWorkspaceRoot == "" {
		return errBoundWorkspaceIdentity
	}
	ctx, cancel := context.WithDeadline(ctx, time.UnixMilli(g.UntilMS))
	defer cancel()
	d.registerMu.Lock()
	defer d.registerMu.Unlock()
	d.mu.Lock()
	st := d.state
	d.mu.Unlock()
	if ctx.Err() != nil || st.RunnerID != h.RunnerID || st.SessionToken == "" || recoveryHash([]byte(st.SessionToken)) != g.SessionSHA256 || st.ExpiresAt.UnixMilli() < g.UntilMS {
		return errBoundWorkspaceIdentity
	}
	gate := d.workspaceGate(h.RunID)
	if !gate.TryLock() {
		return errBoundWorkspaceIdentity
	}
	defer gate.Unlock()
	if d.updateReady.Load() || d.workspaceTerminals.HasRunScope(h.RunID) {
		return errBoundWorkspaceIdentity
	}
	entered, finished := false, false
	err := fence.WithRunnerRecovery(ctx, g, func(lease context.Context) error {
		if entered || lease == nil || lease.Err() != nil || ctx.Err() != nil {
			return errBoundWorkspaceIdentity
		}
		entered = true
		stop := context.AfterFunc(lease, cancel)
		defer stop()
		err := d.recoverOnOriginalRunner(ctx, lease, st, g)
		finished = err == nil
		return err
	})
	if err == nil && !finished {
		return errBoundWorkspaceIdentity
	}
	return err
}

func (d *Daemon) recoverOnOriginalRunner(ctx, lease context.Context, st daemonState, g domain.RunnerRecoveryGrant) error {
	return withRecoveryStage(d.cfg.DefaultWorkspaceRoot, g.Head, func(runs, stage *os.Root) error {
		return d.recoverOnControl(ctx, lease, st, g, runs, stage)
	})
}

func withRecoveryStage(configured string, h domain.RunnerRecoveryHead, use func(*os.Root, *os.Root) error) error {
	base, bi, err := openBoundPath(nil, configured)
	if err != nil {
		return err
	}
	defer base.Close()
	runs, ri, err := openBoundPath(base, "runs")
	if err != nil {
		return err
	}
	defer runs.Close()
	private, _, err := openBoundPath(base, boundCleanupDirectory)
	if err != nil {
		return err
	}
	defer private.Close()
	stage, si, err := openBoundPath(private, h.CleanupTask)
	if err != nil {
		return err
	}
	defer stage.Close()
	lock, err := lockBoundWorkspaceCleanup(stage)
	if err != nil {
		return err
	}
	defer lock.Close()
	raw, err := readBoundCleanupWitness(stage)
	var witness boundCleanupWitness
	expected := boundCleanupScope{Runner: h.RunnerID, Task: h.CleanupTask, Run: h.RunID, Workspace: "runs/" + h.RunID, Identity: h.OriginalIdentity, Generation: h.CleanupGeneration}
	if err != nil || recoveryHash(raw) != h.CleanupWitness || json.Unmarshal(raw, &witness) != nil || witness.Version != 1 || witness.Scope != expected ||
		witness.Original == "" || witness.Base != boundWorkspaceFileKey(bi) || witness.Runs != boundWorkspaceFileKey(ri) || witness.Stage != boundWorkspaceFileKey(si) || !runnerRootStillCurrent(configured, runs) {
		return errBoundWorkspaceIdentity
	}
	if _, err := stage.Lstat(detachedRunName); !errors.Is(err, fs.ErrNotExist) {
		return errBoundWorkspaceIdentity
	}
	return use(runs, stage)
}

func (d *Daemon) recoverOnControl(ctx, lease context.Context, st daemonState, g domain.RunnerRecoveryGrant, runs, stage *os.Root) error {
	h := g.Head
	configured := d.cfg.DefaultWorkspaceRoot
	if _, err := runs.Lstat(h.RunID); !errors.Is(err, fs.ErrNotExist) {
		return errBoundWorkspaceIdentity
	}
	client := NewClient(d.cfg.ServerURL)
	client.SetSession(st.SessionToken)
	conn, err := client.OpenControl(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	conn.SetReadLimit(2 * runtime.WorkspaceCheckpointChunkBytes)
	if err := conn.WriteJSON(controlMessage{Type: "hello", RequestID: g.Scope()}); err != nil {
		return err
	}
	// Use a private sibling on the same filesystem. Only the final exclusive
	// rename publishes the workspace, nonce and operation receipt together.
	temp, err := os.MkdirTemp(stage.Name(), ".restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temp)
	staging, _, err := openBoundPath(nil, temp)
	if err != nil {
		return err
	}
	defer staging.Close()
	if err := staging.Mkdir(detachedRunName, 0700); err != nil {
		return err
	}
	run, info, err := openBoundPath(staging, detachedRunName)
	if err != nil {
		return err
	}
	defer run.Close()
	target := filepath.Join(run.Name(), boundWorkspaceChild)
	var transfers runtime.CheckpointTransfers
	defer transfers.Close()
	for {
		var frame controlMessage
		if err := conn.ReadJSON(&frame); err != nil {
			return err
		}
		req := frame.WorkspaceRequest
		if frame.Type != "workspace.request" || frame.RequestID == "" || req == nil || !matchesRecoveryRequest(*req, g) || ctx.Err() != nil || lease.Err() != nil {
			return errBoundWorkspaceIdentity
		}
		response := transfers.Handle(ctx, target, *req)
		done := req.Operation == domain.RunnerWorkspaceOperationCheckpointCommit
		if done && response.Status == 200 {
			if err := saveWorkspaceNonce(run); err != nil {
				return err
			}
			identity, err := workspaceIdentity(run, info)
			if err != nil {
				return err
			}
			receipt := domain.RunnerRecoveryReceipt{Scope: g.Scope(), WorkspaceIdentity: identity}
			data, err := json.Marshal(receipt)
			if err != nil {
				return err
			}
			f, err := run.OpenFile(recoveryReceiptName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			_, writeErr := f.Write(data)
			if err := errors.Join(writeErr, f.Sync(), f.Close(), syncCleanupDir(run)); err != nil {
				return err
			}
			if !runnerRootStillCurrent(configured, runs) || d.workspaceTerminals.HasRunScope(h.RunID) || d.updateReady.Load() || ctx.Err() != nil || lease.Err() != nil || time.Now().UnixMilli() >= g.UntilMS {
				return errBoundWorkspaceIdentity
			}
			if err := restoreDetachedWorkspace(runs, staging, h.RunID); err != nil {
				return err
			}
			if err := errors.Join(syncCleanupDir(runs), syncCleanupDir(staging), verifyRunnerWorkspace(configured, h.RunID, identity)); err != nil {
				return err
			}
			response.Payload = data
		}
		if err := conn.WriteJSON(controlMessage{Type: "workspace.response", RequestID: frame.RequestID, WorkspaceResponse: &response}); err != nil {
			return err
		}
		if response.Status != 200 {
			return errBoundWorkspaceIdentity
		}
		if done {
			return nil
		}
	}
}

func matchesRecoveryRequest(req domain.RunnerWorkspaceRequest, g domain.RunnerRecoveryGrant) bool {
	info := req.CheckpointTransfer
	if req.RunID != g.Head.RunID || req.WorkspaceLayout != domain.RunnerWorkspaceLayoutShared || req.WorkspaceRunID != "" || req.NativeCheckpointScope != g.Scope() || info == nil {
		return false
	}
	switch req.Operation {
	case domain.RunnerWorkspaceOperationCheckpointUpload:
		return info.NativeArchiveID == g.Head.ArchiveID && info.Size == g.Head.Size && info.SHA256 == g.Head.SHA256
	case domain.RunnerWorkspaceOperationCheckpointAppend, domain.RunnerWorkspaceOperationCheckpointCommit, domain.RunnerWorkspaceOperationCheckpointClose:
		return info.ID != ""
	}
	return false
}
