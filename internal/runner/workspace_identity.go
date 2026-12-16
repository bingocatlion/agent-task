// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"time"

	"agentflow/internal/domain"
)

const boundWorkspaceChild = "workspace"

var errBoundWorkspaceIdentity = errors.New("the original Runner workspace could not be verified")

func validBoundRunID(runID string) bool {
	return domain.SafeWorkspaceRelPath(runID) && !strings.Contains(runID, "/") && strings.TrimSpace(runID) == runID
}

func openBoundPath(parent *os.Root, name string) (*os.Root, fs.FileInfo, error) {
	stat, open := os.Lstat, os.OpenRoot
	if parent != nil {
		stat, open = parent.Lstat, parent.OpenRoot
	}
	before, err := stat(name)
	if err != nil {
		return nil, nil, err
	}
	if !before.IsDir() {
		return nil, nil, errBoundWorkspaceIdentity
	}
	root, err := open(name)
	if err != nil {
		return nil, nil, err
	}
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(before, actual) {
		_ = root.Close()
		return nil, nil, errBoundWorkspaceIdentity
	}
	after, err := stat(name)
	if err != nil || !after.IsDir() || !os.SameFile(actual, after) {
		_ = root.Close()
		return nil, nil, errBoundWorkspaceIdentity
	}
	return root, before, nil
}

func openBoundRuns(configured string, create bool) (*os.Root, error) {
	if create {
		if err := os.MkdirAll(configured, 0o700); err != nil {
			return nil, err
		}
	}
	base, _, err := openBoundPath(nil, configured)
	if err != nil {
		return nil, err
	}
	defer base.Close()
	if create {
		if err := base.Mkdir("runs", 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
	}
	runs, _, err := openBoundPath(base, "runs")
	return runs, err
}

func newWorkspaceNonce() string {
	var nonce [sha256.Size]byte
	rand.Read(nonce[:])
	return hex.EncodeToString(nonce[:])
}

func saveWorkspaceNonce(run *os.Root) error {
	f, err := run.OpenFile(domain.RunnerWorkspaceIdentityMarker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.WriteString(f, newWorkspaceNonce())
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func readWorkspaceNonce(run *os.Root) (string, error) {
	name := domain.RunnerWorkspaceIdentityMarker
	before, err := run.Lstat(name)
	if err != nil || !before.Mode().IsRegular() || before.Size() != sha256.Size*2 {
		return "", errBoundWorkspaceIdentity
	}
	f, err := openBoundWorkspaceMarker(run, name)
	if err != nil {
		return "", errBoundWorkspaceIdentity
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(before, actual) {
		return "", errBoundWorkspaceIdentity
	}
	nonce, err := io.ReadAll(io.LimitReader(f, sha256.Size*2+1))
	if err != nil || !domain.ValidRunnerWorkspaceIdentity(string(nonce)) {
		return "", errBoundWorkspaceIdentity
	}
	return string(nonce), nil
}

func openBoundWorkspace(parent *os.Root, name string) (*os.Root, fs.FileInfo, string, error) {
	run, info, err := openBoundPath(parent, name)
	if err != nil {
		return nil, nil, "", err
	}
	identity, err := workspaceIdentity(run, info)
	if err != nil {
		_ = run.Close()
		return nil, nil, "", err
	}
	return run, info, identity, nil
}

func workspaceIdentity(run *os.Root, runInfo fs.FileInfo) (string, error) {
	child, identity, err := openWorkspaceWithIdentity(run, runInfo)
	if err != nil {
		return "", err
	}
	_ = child.Close()
	return identity, nil
}

func openWorkspaceWithIdentity(run *os.Root, runInfo fs.FileInfo) (*os.Root, string, error) {
	child, childInfo, err := openBoundPath(run, boundWorkspaceChild)
	if err != nil {
		return nil, "", errBoundWorkspaceIdentity
	}
	nonce, err := readWorkspaceNonce(run)
	if err != nil {
		_ = child.Close()
		return nil, "", err
	}
	runKey, childKey := boundWorkspaceFileKey(runInfo), boundWorkspaceFileKey(childInfo)
	if runKey == "" || childKey == "" {
		_ = child.Close()
		return nil, "", errBoundWorkspaceIdentity
	}
	identity := sha256.Sum256([]byte(nonce + "/" + runKey + "/" + childKey))
	return child, hex.EncodeToString(identity[:]), nil
}

func bindRunnerWorkspace(configured, runID string) (string, error) {
	if !validBoundRunID(runID) {
		return "", errBoundWorkspaceIdentity
	}
	runs, err := openBoundRuns(configured, true)
	if err != nil {
		return "", err
	}
	defer runs.Close()
	createErr := runs.Mkdir(runID, 0o700)
	if createErr != nil && !errors.Is(createErr, fs.ErrExist) {
		return "", createErr
	}
	run, info, err := openBoundPath(runs, runID)
	if err != nil {
		return "", err
	}
	defer run.Close()
	if createErr == nil {
		if err := run.Mkdir(boundWorkspaceChild, 0o700); err != nil {
			return "", err
		}
		if err := saveWorkspaceNonce(run); err != nil {
			return "", err
		}
	}
	return workspaceIdentity(run, info)
}

func verifyRunnerWorkspace(configured, runID, expected string) error {
	workspace, err := openRunnerWorkspace(configured, runID, expected)
	if err != nil {
		return err
	}
	_ = workspace.Close()
	return nil
}

func openRunnerWorkspace(configured, runID, expected string) (*os.Root, error) {
	if !validBoundRunID(runID) {
		return nil, errBoundWorkspaceIdentity
	}
	runs, err := openBoundRuns(configured, false)
	if err != nil {
		return nil, errBoundWorkspaceIdentity
	}
	defer runs.Close()
	run, info, err := openBoundPath(runs, runID)
	if err != nil {
		return nil, errBoundWorkspaceIdentity
	}
	defer run.Close()
	child, actual, err := openWorkspaceWithIdentity(run, info)
	if err != nil {
		return nil, errBoundWorkspaceIdentity
	}
	if actual != expected {
		_ = child.Close()
		return nil, errBoundWorkspaceIdentity
	}
	return child, nil
}

const detachedRunName = "original"

// removeBoundRunnerWorkspace first detaches the directory using rooted
// resolution. Only the original inode with the same child and marker may
// be removed. A raced replacement is restored without overwriting anything.
func removeBoundRunnerWorkspace(configured, runID, expected string, closeSandbox func()) error {
	if !validBoundRunID(runID) || !domain.ValidRunnerWorkspaceIdentity(expected) {
		return errBoundWorkspaceIdentity
	}
	runs, err := openBoundRuns(configured, false)
	if err != nil {
		return errBoundWorkspaceIdentity
	}
	defer runs.Close()
	run, original, actual, err := openBoundWorkspace(runs, runID)
	if err != nil {
		return errBoundWorkspaceIdentity
	}
	defer run.Close()
	if actual != expected {
		return errBoundWorkspaceIdentity
	}
	closeSandbox()

	stagingName := ".mantis-cleanup-" + newWorkspaceNonce()
	if err := runs.Mkdir(stagingName, 0o700); err != nil {
		return err
	}
	defer func() { _ = runs.Remove(stagingName) }()
	staging, _, err := openBoundPath(runs, stagingName)
	if err != nil {
		return err
	}
	defer staging.Close()
	if err := runs.Rename(runID, stagingName+"/"+detachedRunName); err != nil {
		return errors.Join(errBoundWorkspaceIdentity, err)
	}
	staged, stagedInfo, stagedIdentity, err := openBoundWorkspace(staging, detachedRunName)
	if err != nil || !os.SameFile(original, stagedInfo) || stagedIdentity != expected || !runnerRootStillCurrent(configured, runs) {
		if staged != nil {
			_ = staged.Close()
		}
		return errors.Join(errBoundWorkspaceIdentity, restoreDetachedWorkspace(runs, staging, runID))
	}
	defer staged.Close()
	return removeDetachedWorkspace(staging, staged)
}

func runnerRootStillCurrent(configured string, original *os.Root) bool {
	latest, err := openBoundRuns(configured, false)
	if err != nil {
		return false
	}
	defer latest.Close()
	prior, err := original.Stat(".")
	if err != nil {
		return false
	}
	current, err := latest.Stat(".")
	return err == nil && os.SameFile(prior, current)
}

func restoreDetachedWorkspace(parent, staging *os.Root, runID string) error {
	from, err := staging.Open(".")
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := parent.Open(".")
	if err != nil {
		return err
	}
	defer to.Close()
	return restoreBoundWorkspaceAt(int(from.Fd()), detachedRunName, int(to.Fd()), runID)
}

func removeDetachedWorkspace(staging, verified *os.Root) error {
	err := staging.RemoveAll(detachedRunName)
	if !errors.Is(err, fs.ErrPermission) {
		return err
	}
	// Module caches may make directories read-only. Change modes only
	// through the original opened directory, never via the original path.
	walkErr := fs.WalkDir(verified.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if mode := info.Mode().Perm(); mode&0o700 != 0o700 {
			return verified.Chmod(name, mode|0o700)
		}
		return nil
	})
	if walkErr != nil {
		return errors.Join(err, walkErr)
	}
	if err := staging.RemoveAll(detachedRunName); err != nil {
		return fmt.Errorf("remove original Runner workspace: %w", err)
	}
	return nil
}

func (d *Daemon) executeBoundRunCleanup(ctx context.Context, task domain.RunnerTask) execResult {
	if !validBoundRunID(task.RunID) || task.Workspace != "runs/"+task.RunID ||
		!domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) || task.Provider != "terminal" || task.Sandbox != nil {
		return execResult{status: domain.RunnerTaskFailed, errMsg: errBoundWorkspaceIdentity.Error()}
	}
	if task.WorkspaceCleanupGeneration != 0 {
		d.mu.Lock()
		runnerID := d.state.RunnerID
		d.mu.Unlock()
		if runnerID == "" || runnerID != task.RunnerID || task.WorkspaceCleanupGeneration < 0 {
			return execResult{status: domain.RunnerTaskFailed, errMsg: errBoundWorkspaceIdentity.Error()}
		}
	}
	if err := d.client.StartTask(ctx, task.ID); err != nil {
		return execResult{status: domain.RunnerTaskFailed, errMsg: fmt.Sprintf("start cleanup: %v", err)}
	}
	closeSandbox := func() { d.closeRunSandboxes(ctx, task.RunID) }
	var witness string
	var err error
	if task.WorkspaceCleanupGeneration != 0 {
		witness, err = recoverBoundRunnerWorkspace(ctx, d.cfg.DefaultWorkspaceRoot, task, closeSandbox)
	} else {
		err = removeBoundRunnerWorkspace(d.cfg.DefaultWorkspaceRoot, task.RunID, task.ExpectedWorkspaceIdentity, closeSandbox)
	}
	if err != nil {
		return execResult{status: domain.RunnerTaskFailed, errMsg: fmt.Sprintf("remove bound Runner workspace: %v", err)}
	}
	const message = "run sandbox and workspace removed"
	_ = d.client.SendEvents(ctx, task.ID, []domain.RunnerTaskEvent{{Seq: 1, Type: "system", Data: message, Ts: time.Now().UTC()}})
	return execResult{status: domain.RunnerTaskSuccess, result: message, workspaceIdentity: task.ExpectedWorkspaceIdentity,
		outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: task.ExpectedWorkspaceIdentity, WorkspaceCleanupWitness: witness}}
}
