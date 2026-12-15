// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"strings"

	"agentflow/internal/domain"
)

const (
	boundCleanupDirectory   = ".mantis-native-cleanup"
	boundCleanupWitnessFile = "witness.json"
)

type boundCleanupScope struct {
	Runner, Task, Run, Workspace, Identity string
	Generation                             int
}

type boundCleanupWitness struct {
	Version                     int
	Scope                       boundCleanupScope
	Base, Runs, Stage, Original string
}

// recoverBoundRunnerWorkspace persists the exact detachment before recursively
// removing anything. The witness is outside both the sandbox mount and the
// detached tree. An expired attempt can never use absence of the live path
// alone as evidence of cleanup.
func recoverBoundRunnerWorkspace(ctx context.Context, configured string, task domain.RunnerTask, closeSandbox func()) (string, error) {
	if !validBoundRunID(task.RunID) || !validBoundRunID(task.RunnerID) || !validBoundRunID(task.ID) ||
		!strings.HasPrefix(task.ID, "rt-scc-") || !domain.ValidRunnerWorkspaceIdentity(strings.TrimPrefix(task.ID, "rt-scc-")) ||
		!domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) || task.Workspace != "runs/"+task.RunID ||
		task.WorkspaceCleanupGeneration <= 0 || task.Attempt <= 0 {
		return "", errBoundWorkspaceIdentity
	}
	base, baseInfo, err := openBoundPath(nil, configured)
	if err != nil {
		return "", errBoundWorkspaceIdentity
	}
	defer base.Close()
	runs, runsInfo, err := openBoundPath(base, "runs")
	if err != nil {
		return "", errBoundWorkspaceIdentity
	}
	defer runs.Close()
	witnesses, _, err := openPrivateCleanupDir(base, boundCleanupDirectory)
	if err != nil {
		return "", err
	}
	defer witnesses.Close()
	stage, stageInfo, err := openPrivateCleanupDir(witnesses, task.ID)
	if err != nil {
		return "", err
	}
	defer stage.Close()
	lock, err := lockBoundWorkspaceCleanup(stage)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	witness := boundCleanupWitness{Version: 1, Scope: boundCleanupScope{
		Runner: task.RunnerID, Task: task.ID, Run: task.RunID, Workspace: task.Workspace,
		Identity: task.ExpectedWorkspaceIdentity, Generation: task.WorkspaceCleanupGeneration,
	}, Base: boundWorkspaceFileKey(baseInfo), Runs: boundWorkspaceFileKey(runsInfo), Stage: boundWorkspaceFileKey(stageInfo)}
	if witness.Base == "" || witness.Runs == "" || witness.Stage == "" || !runnerRootStillCurrent(configured, runs) {
		return "", errBoundWorkspaceIdentity
	}
	raw, err := readBoundCleanupWitness(stage)
	if errors.Is(err, fs.ErrNotExist) {
		raw, err = prepareBoundCleanupWitness(ctx, configured, runs, stage, witness, closeSandbox)
	}
	if err != nil {
		return "", err
	}
	var saved boundCleanupWitness
	if json.Unmarshal(raw, &saved) != nil || saved.Original == "" {
		return "", errBoundWorkspaceIdentity
	}
	witness.Original = saved.Original
	if saved != witness {
		return "", errBoundWorkspaceIdentity
	}
	// A preceding process may have published the directory entry but exited
	// before syncing it. Confirm durability before removing the detached tree.
	if err := errors.Join(syncCleanupDir(runs), syncCleanupDir(stage)); err != nil {
		return "", err
	}
	if err := removeWitnessedWorkspace(ctx, configured, runs, stage, saved); err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func openPrivateCleanupDir(parent *os.Root, name string) (*os.Root, fs.FileInfo, error) {
	if err := parent.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, nil, err
	}
	root, info, err := openBoundPath(parent, name)
	if err != nil {
		return nil, nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		_ = root.Close()
		return nil, nil, errBoundWorkspaceIdentity
	}
	if err := syncCleanupDir(parent); err != nil {
		_ = root.Close()
		return nil, nil, err
	}
	return root, info, nil
}

func syncCleanupDir(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func readBoundCleanupWitness(stage *os.Root) ([]byte, error) {
	info, err := stage.Lstat(boundCleanupWitnessFile)
	if err != nil {
		return nil, err
	}
	const witnessLimit = 4096
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() <= 0 || info.Size() > witnessLimit {
		return nil, errBoundWorkspaceIdentity
	}
	file, err := openBoundWorkspaceMarker(stage, boundCleanupWitnessFile)
	if err != nil {
		return nil, errBoundWorkspaceIdentity
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, errBoundWorkspaceIdentity
	}
	data, err := io.ReadAll(io.LimitReader(file, witnessLimit+1))
	if err != nil || int64(len(data)) != info.Size() {
		return nil, errBoundWorkspaceIdentity
	}
	return data, nil
}

func prepareBoundCleanupWitness(ctx context.Context, configured string, runs, stage *os.Root, witness boundCleanupWitness, closeSandbox func()) ([]byte, error) {
	runID := witness.Scope.Run
	original, originalInfo, identity, err := openBoundWorkspace(runs, runID)
	if err == nil {
		defer original.Close()
		if identity != witness.Scope.Identity {
			return nil, errBoundWorkspaceIdentity
		}
		closeSandbox()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := detachCleanupWorkspace(runs, stage, runID); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, errBoundWorkspaceIdentity
	}
	// A process can exit after rename and before publishing the witness. At
	// that boundary only the intact original identity inside this operation's
	// private staging directory permits continuing. An empty directory does not.
	staged, info, identity, err := openBoundWorkspace(stage, detachedRunName)
	if err != nil || identity != witness.Scope.Identity || originalInfo != nil && !os.SameFile(info, originalInfo) ||
		!runnerRootStillCurrent(configured, runs) {
		if staged != nil {
			_ = staged.Close()
		}
		if originalInfo != nil {
			return nil, errors.Join(errBoundWorkspaceIdentity, restoreDetachedWorkspace(runs, stage, runID))
		}
		return nil, errBoundWorkspaceIdentity
	}
	defer staged.Close()
	witness.Original = boundWorkspaceFileKey(info)
	if witness.Original == "" {
		return nil, errBoundWorkspaceIdentity
	}
	if err := errors.Join(syncCleanupDir(runs), syncCleanupDir(stage)); err != nil {
		return nil, err
	}
	data, err := json.Marshal(witness)
	if err != nil {
		return nil, err
	}
	temp := ".witness-" + newWorkspaceNonce()
	file, err := stage.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stage.Remove(temp) }()
	if _, err := file.Write(data); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return nil, err
	}
	if err := stage.Rename(temp, boundCleanupWitnessFile); err != nil {
		return nil, err
	}
	return data, syncCleanupDir(stage)
}

func detachCleanupWorkspace(runs, stage *os.Root, runID string) error {
	from, err := runs.Open(".")
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := stage.Open(".")
	if err != nil {
		return err
	}
	defer to.Close()
	return restoreBoundWorkspaceAt(int(from.Fd()), runID, int(to.Fd()), detachedRunName)
}

func removeWitnessedWorkspace(ctx context.Context, configured string, runs, stage *os.Root, witness boundCleanupWitness) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := runs.Lstat(witness.Scope.Run); !errors.Is(err, fs.ErrNotExist) || !runnerRootStillCurrent(configured, runs) {
		return errBoundWorkspaceIdentity
	}
	original, info, err := openBoundPath(stage, detachedRunName)
	if err == nil {
		defer original.Close()
		if boundWorkspaceFileKey(info) != witness.Original {
			return errBoundWorkspaceIdentity
		}
		if err := removeDetachedWorkspace(stage, original); err != nil {
			return err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return errBoundWorkspaceIdentity
	}
	if _, err := runs.Lstat(witness.Scope.Run); !errors.Is(err, fs.ErrNotExist) || !runnerRootStillCurrent(configured, runs) {
		return errBoundWorkspaceIdentity
	}
	return syncCleanupDir(stage)
}
