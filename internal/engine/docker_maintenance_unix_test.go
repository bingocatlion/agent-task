//go:build unix

package engine

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestNativeWorkspaceCleanupDoesNotRequireDocker(t *testing.T) {
	const flag = "AGENTFLOW_TEST_NATIVE_WORKSPACE_CLEANUP_CHILD"
	if os.Getenv(flag) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNativeWorkspaceCleanupDoesNotRequireDocker$")
		cmd.Env = append(os.Environ(), flag+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("workspace cleanup: %v\n%s", err, out)
		}
		return
	}
	bin := t.TempDir()
	probe := filepath.Join(t.TempDir(), "docker-called")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("AGENTFLOW_TEST_NATIVE_WORKSPACE_DOCKER_PROBE", probe)
	const unavailableDocker = `#!/bin/sh
printf '%s\n' "$*" >> "$AGENTFLOW_TEST_NATIVE_WORKSPACE_DOCKER_PROBE"
exit 1
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(unavailableDocker), 0700); err != nil {
		t.Fatal(err)
	}
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	manager := runtime.NewManager(t.TempDir())
	e := New(store, manager)
	const nativeRun = "known-local-run"
	sandbox, err := manager.AcquireRun(t.Context(), nativeRun, domain.SandboxProfile{Driver: "local"}, runtime.SandboxRequirements{}, runtime.RunCredentials{}, runtime.SandboxResources{})
	if err != nil {
		t.Fatal(err)
	}
	e.runEnvs[nativeRun] = &runEnvironment{sandbox: sandbox}
	if err := e.releaseRunEnvironmentContext(t.Context(), nativeRun, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sandbox.Workspace()); !os.IsNotExist(err) {
		t.Fatalf("closed native workspace remains: %v", err)
	}
	if _, err := os.Stat(probe); !os.IsNotExist(err) {
		t.Fatalf("closing a native workspace tried to contact Docker: %v", err)
	}

	const recoveredRun = "run-from-previous-worker"
	if err := os.Mkdir(manager.RunWorkspace(recoveredRun), 0700); err != nil {
		t.Fatal(err)
	}
	if err := e.releaseRunEnvironmentContext(t.Context(), recoveredRun, true); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(probe); err != nil || !strings.Contains(string(got), recoveredRun) {
		t.Fatalf("cleanup after restart skipped the inherited-container check: %q %v", got, err)
	}
	if _, err := os.Stat(manager.RunWorkspace(recoveredRun)); !os.IsNotExist(err) {
		t.Fatalf("recovered workspace remains: %v", err)
	}
}

func TestSandboxMaintenanceReapsDocker(t *testing.T) {
	if mode := os.Getenv("AGENTFLOW_TEST_DOCKER_MAINTENANCE"); mode != "" {
		exerciseSandboxMaintenance(t, mode)
		return
	}
	// Docker availability is cached per process. Isolate the fake executable
	// from other tests and from any Docker daemon configured on the host.
	for _, mode := range []string{"startup", "periodic"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSandboxMaintenanceReapsDocker$")
			cmd.Env = append(os.Environ(), "AGENTFLOW_TEST_DOCKER_MAINTENANCE="+mode)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("sandbox maintenance %s: %v\n%s", mode, err, out)
			}
		})
	}
}

func exerciseSandboxMaintenance(t *testing.T, mode string) {
	t.Helper()
	dir, bin, root, outside := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	probe, finished, removals := filepath.Join(dir, "pid"), filepath.Join(dir, "finished"), filepath.Join(dir, "removals")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("AF_MAINT_ROOT", root)
	t.Setenv("AF_MAINT_OUTSIDE", outside)
	t.Setenv("AF_MAINT_PROBE", probe)
	t.Setenv("AF_MAINT_FINISHED", finished)
	t.Setenv("AF_MAINT_REMOVALS", removals)
	const fakeDocker = `#!/bin/sh
case "$1:$2" in
  ps:-aq)
    if [ "$AGENTFLOW_TEST_DOCKER_MAINTENANCE" = startup ] || [ -f "$AF_MAINT_FINISHED" ]; then
      printf '%s\n' "$$" > "$AF_MAINT_PROBE"
      exec /bin/sleep 60
    fi
    printf '%s\n' stale live held foreign
    ;;
  inspect:-f)
    if [ "$4" = foreign ]; then
      printf '/agentflow-foreign\t%s/foreign\n' "$AF_MAINT_OUTSIDE"
    else
      printf '/agentflow-%s\t%s/%s\n' "$4" "$AF_MAINT_ROOT" "$4"
    fi
    ;;
  rm:-f) printf '%s\n' "$3" >> "$AF_MAINT_REMOVALS" ;;
  ps:-a) : > "$AF_MAINT_FINISHED" ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fakeDocker), 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	manager := runtime.NewManager(root)
	engine := New(store, manager)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var done <-chan struct{}
	if mode == "startup" {
		done = engine.StartMaintenance(ctx)
	} else {
		current := domain.Run{ID: "live", Status: "running", Nodes: map[string]*domain.NodeRun{}}
		if err := store.PutRun(current); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(engine.RunWorkspace(current.ID), 0o700); err != nil {
			t.Fatal(err)
		}
		held, err := manager.AcquireRun(ctx, "held", domain.SandboxProfile{Driver: "local"},
			runtime.SandboxRequirements{}, runtime.RunCredentials{}, runtime.SandboxResources{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = held.Close(context.Background()) })
		ticks := make(chan time.Time, 1)
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			engine.maintainSandboxes(ctx, ticks)
		}()
		done = stopped
		waitForSandboxMaintenanceFile(t, finished)
		data, err := os.ReadFile(removals)
		if err != nil {
			t.Fatal(err)
		}
		names := strings.Fields(string(data))
		want := []string{"agentflow-stale-scripts", "agentflow-stale-browser", "agentflow-stale"}
		if strings.Join(names, " ") != strings.Join(want, " ") {
			t.Fatalf("unexpected container ownership during reclaim: %v", names)
		}
		for _, workspace := range []string{"live", "held"} {
			if _, err := os.Stat(manager.RunWorkspace(workspace)); err != nil {
				t.Fatalf("workspace %s was not preserved: %v", workspace, err)
			}
		}
		ticks <- time.Now()
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(waitForSandboxMaintenanceFile(t, probe))))
	if err != nil || pid < 2 {
		t.Fatalf("invalid fake Docker PID %d: %v", pid, err)
	}
	reaped := false
	t.Cleanup(func() {
		if !reaped {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("fake Docker was not running before shutdown: %v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sandbox maintenance did not stop within the desktop shutdown window")
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("Docker CLI was not reaped when maintenance returned: %v", err)
	}
	reaped = true
}

func waitForSandboxMaintenanceFile(t *testing.T, path string) []byte {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if contents, err := os.ReadFile(path); err == nil && (len(contents) > 0 || filepath.Base(path) == "finished") {
			return contents
		}
		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-timer.C:
			t.Fatalf("sandbox maintenance did not write %s", filepath.Base(path))
		case <-tick.C:
		}
	}
}
