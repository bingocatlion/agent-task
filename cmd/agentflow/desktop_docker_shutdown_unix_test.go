//go:build unix

package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDesktopExecutionReapsDockerOnStdinEOF(t *testing.T) {
	const helper = "AGENTFLOW_TEST_DESKTOP_DOCKER_CHILD"
	if os.Getenv(helper) == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append(os.Args[:1], os.Args[i+1:]...)
				flag.CommandLine = flag.NewFlagSet("mantis-execution", flag.ExitOnError)
				main()
				return
			}
		}
		t.Fatal("missing Execution arguments")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dir, bin := t.TempDir(), t.TempDir()
	probe := filepath.Join(dir, "docker.pid")
	const docker = `#!/bin/sh
if [ "$1" = ps ] && [ "$2" = -aq ]; then
    printf '%s\n' "$$" > "$AF_TEST_DESKTOP_DOCKER_PID"
    exec /bin/sleep 60
fi
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(docker), 0o700); err != nil {
		t.Fatal(err)
	}
	// Match the desktop's private app-data workflow without inheriting any
	// deployment settings from the machine running this test.
	var env []string
	for _, item := range os.Environ() {
		key, _, _ := strings.Cut(item, "=")
		if key != "PATH" && !strings.HasPrefix(key, "AGENTFLOW_") && !strings.HasPrefix(key, "MANTIS_") {
			env = append(env, item)
		}
	}
	env = append(env, helper+"=1",
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"AF_TEST_DESKTOP_DOCKER_PID="+probe,
		"AGENTFLOW_SESSION_SECRET="+strings.Repeat("a", 64))
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmdFor := func(args ...string) *exec.Cmd {
		flags := []string{"-test.run=^TestDesktopExecutionReapsDockerOnStdinEOF$", "--", "-db-driver", "sqlite",
			"-sqlite-path", filepath.Join(dir, "execution.sqlite")}
		cmd := exec.CommandContext(ctx, executable, append(flags, args...)...)
		cmd.Dir, cmd.Env = dir, env
		return cmd
	}
	if out, err := cmdFor("-db-action", "init").CombinedOutput(); err != nil {
		t.Fatalf("init desktop Execution: %v\n%s", err, out)
	}
	cmd := cmdFor("-desktop-sidecar", "-role", "all", "-addr", "127.0.0.1:0", "-workspaces", filepath.Join(dir, "workspaces"))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	logFile, err := os.Create(filepath.Join(dir, "service.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	readLog := func() string {
		data, _ := os.ReadFile(logFile.Name())
		return string(data)
	}
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	exited := false
	t.Cleanup(func() {
		if !exited {
			_ = cmd.Process.Kill()
			<-exit
		}
	})
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
	}()
	select {
	case address := <-ready:
		host, port, err := net.SplitHostPort(address)
		if err != nil || host != "127.0.0.1" || port == "0" || port == "" {
			t.Fatalf("desktop Execution did not print a loopback endpoint: %v\n%s", err, readLog())
		}
	case <-ctx.Done():
		t.Fatalf("wait for desktop Execution: %v\n%s", ctx.Err(), readLog())
	}
	pid := waitForDesktopDockerPID(t, ctx, probe)
	reaped := false
	t.Cleanup(func() {
		if !reaped {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("fake Docker was not running before stdin EOF: %v", err)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exit:
		exited = true
		if err != nil {
			t.Fatalf("Execution did not exit cleanly: %v\n%s", err, readLog())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Execution exceeded Tauri's graceful shutdown window\n%s", readLog())
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("desktop shutdown left its Docker CLI running: %v", err)
	}
	reaped = true
	if log := readLog(); !strings.Contains(log, "all local runs drained") || strings.Contains(log, "timed out waiting for workspace maintenance") {
		t.Fatalf("shutdown did not finish the normal drain and maintenance join\n%s", log)
	}
}

func waitForDesktopDockerPID(t *testing.T, ctx context.Context, path string) int {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if contents, err := os.ReadFile(path); err == nil && len(contents) > 0 {
			pid, err := strconv.Atoi(strings.TrimSpace(string(contents)))
			if err != nil || pid < 2 {
				t.Fatalf("invalid fake Docker PID %d: %v", pid, err)
			}
			return pid
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for Docker startup probe: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}
