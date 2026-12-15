// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"errors"
	"io"
	"os"
	"strings"

	"agentflow/internal/domain"
)

// A previous Shell can leave a symlink where the feedback belongs. Replace
// the directory entry inside the verified workspace, without following it.
func writeBoundRunnerReworkContext(configured string, task domain.RunnerTask) error {
	if task.Invocation == nil || !validBoundRunID(task.RunID) || !domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) {
		return errBoundWorkspaceIdentity
	}
	runs, err := openBoundRuns(configured, false)
	if err != nil {
		return errBoundWorkspaceIdentity
	}
	defer runs.Close()
	run, _, identity, err := openBoundWorkspace(runs, task.RunID)
	if err != nil {
		return errBoundWorkspaceIdentity
	}
	defer run.Close()
	if identity != task.ExpectedWorkspaceIdentity {
		return errBoundWorkspaceIdentity
	}
	workspace, _, err := openBoundPath(run, boundWorkspaceChild)
	if err != nil {
		return errBoundWorkspaceIdentity
	}
	defer workspace.Close()
	check, err := verifyOpenedReworkWorkspace(run, workspace, identity)
	if err != nil || !check {
		return errBoundWorkspaceIdentity
	}
	name := ".rework-context-" + newWorkspaceNonce()
	tmp, err := workspace.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer workspace.Remove(name)
	_, err = io.WriteString(tmp, "# 人工补充上下文\n\n"+strings.TrimSpace(task.Invocation.HumanContext)+"\n")
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return workspace.Rename(name, "human-context.md")
}

func verifyOpenedReworkWorkspace(run, workspace *os.Root, identity string) (bool, error) {
	current, err := run.Lstat(boundWorkspaceChild)
	if err != nil {
		return false, err
	}
	opened, err := workspace.Stat(".")
	if err != nil || !os.SameFile(current, opened) {
		return false, err
	}
	runInfo, err := run.Stat(".")
	if err != nil {
		return false, err
	}
	checked, err := workspaceIdentity(run, runInfo)
	return checked == identity, err
}
