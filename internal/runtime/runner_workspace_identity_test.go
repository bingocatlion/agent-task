// SPDX-License-Identifier: GPL-3.0-only

package runtime

import (
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestBoundRunnerWorkspaceSandboxKeepsIdentityOutsideWritableWorkspace(t *testing.T) {
	runs := filepath.Join(t.TempDir(), "runs")
	run := filepath.Join(runs, "fixture")
	workspace := filepath.Join(run, "workspace")
	requirements := SandboxRequirements{ProtectRunnerWorkspaceIdentity: true}
	profile, err := seatbeltProfileCommand(workspace, requirements)
	if err != nil {
		t.Fatal(err)
	}
	denyParent := "(deny file-write* (subpath " + strconv.Quote(runs) + "))"
	allowChild := "(allow file-write* (subpath " + strconv.Quote(workspace) + "))"
	denyMarker := "(deny file-read* file-write* (literal " + strconv.Quote(filepath.Join(run, domain.RunnerWorkspaceIdentityMarker)) + "))"
	if deny := strings.Index(profile, denyParent); deny < 0 || strings.LastIndex(profile, allowChild) <= deny || !strings.Contains(profile, denyMarker) {
		t.Fatal("Seatbelt did not isolate the original workspace marker and parent")
	}
	args, err := bwrapArgsCommand(workspace, requirements)
	if err != nil {
		t.Fatal(err)
	}
	if mask, bind := slices.Index(args, run), slices.Index(args, workspace); mask <= 0 || bind <= mask ||
		args[mask-1] != "--tmpfs" || args[bind-1] != "--bind" {
		t.Fatal("Bubblewrap did not mask the original run directory before mounting its workspace child")
	}
}
