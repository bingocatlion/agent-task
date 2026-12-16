// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
)

const recoveryPublication = "publication.json"

type PublicationFence interface {
	RecoveryFence
	CheckPublication(context.Context) error
}

// RecoverOnHost is for an isolated recovery controller on the original host.
// The key is provisioned independently of any normal Daemon registration.
// Replay only verifies the signed result and live identity, even after expiry.
func RecoverOnHost(ctx context.Context, root string, seed []byte, g domain.RunnerRecoveryGrant, fence PublicationFence, src io.Reader) (domain.SignedRunnerRecovery, error) {
	var result domain.SignedRunnerRecovery
	h := g.Head
	if ctx.Err() != nil || !filepath.IsAbs(root) || fence == nil || src == nil || len(seed) != ed25519.SeedSize || !h.Valid() || !domain.ValidRunnerWorkspaceIdentity(g.OperationSHA256) || !validBoundRunID(h.RunnerID) || !validBoundRunID(h.RunID) || h.Size > runtime.WorkspaceCheckpointArchiveMaxBytes {
		return result, errBoundWorkspaceIdentity
	}
	key := ed25519.NewKeyFromSeed(seed)
	public := key.Public().(ed25519.PublicKey)
	if domain.RecoverySession(public) != g.SessionSHA256 {
		return result, errBoundWorkspaceIdentity
	}
	err := withRecoveryStage(root, h, func(runs, stage *os.Root) error {
		if _, err := runs.Lstat(h.RunID); err == nil {
			run, _, err := openBoundPath(runs, h.RunID)
			if err != nil {
				return err
			}
			defer run.Close()
			fi, err := run.Lstat(recoveryReceiptName)
			if err != nil || !fi.Mode().IsRegular() || fi.Size() > 2048 {
				return errBoundWorkspaceIdentity
			}
			data, err := readRecoveryRecord(run, recoveryReceiptName)
			if err != nil {
				return errBoundWorkspaceIdentity
			}
			saved, err := readRecoveryRecord(stage, recoveryPublication)
			if err != nil || string(saved) != string(data) {
				return errBoundWorkspaceIdentity
			}
			if json.Unmarshal(data, &result) != nil || !result.ValidFor(g) {
				return errBoundWorkspaceIdentity
			}
			return errors.Join(syncCleanupDir(runs), verifyRunnerWorkspace(root, h.RunID, result.WorkspaceIdentity))
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if _, err := stage.Lstat(recoveryPublication); !errors.Is(err, fs.ErrNotExist) {
			return errBoundWorkspaceIdentity
		}
		return fence.WithRunnerRecovery(ctx, g, func(lease context.Context) error {
			if lease == nil || lease.Err() != nil || ctx.Err() != nil || time.Now().UnixMilli() >= g.UntilMS {
				return errBoundWorkspaceIdentity
			}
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
			digest := sha256.New()
			limited := &io.LimitedReader{R: io.TeeReader(src, digest), N: h.Size + 1}
			if err := runtime.RestoreWorkspaceCheckpointFrom(filepath.Join(run.Name(), boundWorkspaceChild), limited); err != nil {
				return err
			}
			if _, err := io.Copy(io.Discard, limited); err != nil || limited.N != 1 || hex.EncodeToString(digest.Sum(nil)) != h.SHA256 {
				return errBoundWorkspaceIdentity
			}
			if err := saveWorkspaceNonce(run); err != nil {
				return err
			}
			identity, err := workspaceIdentity(run, info)
			if err != nil {
				return err
			}
			result.RunnerRecoveryReceipt = domain.RunnerRecoveryReceipt{Scope: g.Scope(), WorkspaceIdentity: identity}
			result.PublicKey = hex.EncodeToString(public)
			result.Signature = hex.EncodeToString(ed25519.Sign(key, result.SigningMessage()))
			data, err := json.Marshal(result)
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
			if err := fence.CheckPublication(lease); err != nil {
				return err
			}
			// Record the exact identity before the visibility boundary. On
			// uncertain failure, absence of the destination cannot authorize
			// a second physical identity for this operation.
			marker, err := stage.OpenFile(recoveryPublication, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			_, writeErr = marker.Write(data)
			if err := errors.Join(writeErr, marker.Sync(), marker.Close(), syncCleanupDir(stage)); err != nil {
				return err
			}
			if !runnerRootStillCurrent(root, runs) || lease.Err() != nil || ctx.Err() != nil || time.Now().UnixMilli() >= g.UntilMS {
				return errBoundWorkspaceIdentity
			}
			if err := restoreDetachedWorkspace(runs, staging, h.RunID); err != nil {
				return err
			}
			return errors.Join(syncCleanupDir(runs), syncCleanupDir(staging), verifyRunnerWorkspace(root, h.RunID, identity))
		})
	})
	if err != nil || !result.ValidFor(g) {
		if err == nil {
			err = errBoundWorkspaceIdentity
		}
		return domain.SignedRunnerRecovery{}, err
	}
	return result, nil
}

func readRecoveryRecord(root *os.Root, name string) ([]byte, error) {
	f, err := openBoundWorkspaceMarker(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&0077 != 0 || fi.Size() > 2048 {
		return nil, errBoundWorkspaceIdentity
	}
	return io.ReadAll(io.LimitReader(f, 2049))
}
