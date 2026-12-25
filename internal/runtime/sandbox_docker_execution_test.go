// SPDX-License-Identifier: GPL-3.0-only

package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func installDockerExecutionFixture(t *testing.T, body string) {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestDockerExecPreservesWorkspaceOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name, daemonOutput string
		exitStatus         string
		interrupted        bool
	}{
		{"lost daemon exec", "Error response from daemon: No such exec instance: fixture", "1", true},
		{"lost container", "Error: No such container: sandbox-fixture", "1", true},
		{"ordinary test failure", "verification failed", "1", false},
		{"PID limit", "OCI runtime exec failed: unable to start container process: resource temporarily unavailable", "126", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := filepath.Join(t.TempDir(), "calls")
			installDockerExecutionFixture(t, `
printf '%s\n' "$1" >> "$DOCKER_FIXTURE_CALLS"
[ "$1" = exec ] || exit 91
printf '%s\n' "$DOCKER_FIXTURE_OUTPUT" >&2
exit "$DOCKER_FIXTURE_EXIT"
`)
			t.Setenv("DOCKER_FIXTURE_CALLS", calls)
			t.Setenv("DOCKER_FIXTURE_OUTPUT", tc.daemonOutput)
			t.Setenv("DOCKER_FIXTURE_EXIT", tc.exitStatus)
			sandbox := &dockerSandbox{id: "fixture", name: "sandbox-fixture", workspace: t.TempDir(), started: true}
			var events []domain.TelemetryEvent
			out, err := sandbox.Exec(t.Context(), CommandSpec{Argv: []string{"verify"}}, func(event domain.TelemetryEvent) {
				events = append(events, event)
			})
			if err == nil || !strings.Contains(out, tc.daemonOutput) {
				t.Fatalf("exec output = %q, error = %v", out, err)
			}
			if IsSandboxInterrupt(err) != tc.interrupted || sandbox.started == tc.interrupted {
				t.Fatalf("interrupted = %v, started = %v, error = %v", IsSandboxInterrupt(err), sandbox.started, err)
			}
			data, err := os.ReadFile(calls)
			if err != nil || string(data) != "exec\n" {
				t.Fatalf("Docker calls = %q, error = %v", data, err)
			}
			if len(events) < 2 || events[0].Name != "process.started" || events[len(events)-1].Name != "process.finished" {
				t.Fatalf("process event sequence = %+v", events)
			}
		})
	}
}

func TestDockerExecProjectCredentialsStayOutOfArgumentsAndTelemetry(t *testing.T) {
	const (
		variable = "FIXTURE_ACCESS_VALUE"
		value    = "synthetic credential for the Docker fixture"
	)
	argsPath := filepath.Join(t.TempDir(), "args")
	installDockerExecutionFixture(t, `
[ "$1" = exec ] || exit 91
printf '%s\n' "$@" > "$DOCKER_FIXTURE_ARGS"
[ -n "$FIXTURE_ACCESS_VALUE" ] || exit 92
printf 'received %s\n' "$FIXTURE_ACCESS_VALUE"
`)
	t.Setenv("DOCKER_FIXTURE_ARGS", argsPath)
	sandbox := &dockerSandbox{id: "fixture", name: "sandbox-fixture", workspace: t.TempDir(), started: true}
	ctx := WithProjectCredentialEnv(t.Context(), map[string]string{variable: value})
	var events []domain.TelemetryEvent
	out, err := sandbox.Exec(ctx, CommandSpec{Argv: []string{"verify"}}, func(event domain.TelemetryEvent) {
		events = append(events, event)
	})
	if err != nil || strings.TrimSpace(out) != "received [redacted]" {
		t.Fatalf("expected redacted successful output, error = %v", err)
	}
	args, err := os.ReadFile(argsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(args), "\n-e\n"+variable+"\n") || strings.Contains(string(args), value) {
		t.Fatal("Docker must receive the variable name in arguments and the value in its environment")
	}
	for _, event := range events {
		if strings.Contains(event.Message, value) {
			t.Fatalf("project credential appeared in %s telemetry", event.Name)
		}
	}
	if err := os.Remove(argsPath); err != nil {
		t.Fatal(err)
	}
	sandbox.profile.Environment = map[string]string{strings.ToLower(variable): "profile-default"}
	if _, err := sandbox.Exec(ctx, CommandSpec{Argv: []string{"verify"}}, nil); !errors.Is(err, errProcessNotStarted) || !strings.Contains(err.Error(), variable) {
		t.Fatalf("case-insensitive project credential collision = %v", err)
	}
	if _, err := os.Stat(argsPath); !os.IsNotExist(err) {
		t.Fatalf("Docker process launched despite a conflicting project credential: %v", err)
	}
}

func TestDockerIsolatedGateCancellationRemovesOnlyGate(t *testing.T) {
	calls := filepath.Join(t.TempDir(), "calls")
	installDockerExecutionFixture(t, `
case "$1" in
  image)
    printf 'root\n'
    ;;
  run)
    while [ "$#" -gt 0 ] && [ "$1" != --name ]; do shift; done
    [ "$#" -ge 2 ] || exit 91
    printf 'run %s\n' "$2" >> "$DOCKER_FIXTURE_CALLS"
    printf 'gate started\n'
    exec /bin/sleep 30
    ;;
  rm)
    [ "$2" = -f ] && [ "$#" -eq 3 ] || exit 92
    printf 'rm %s\n' "$3" >> "$DOCKER_FIXTURE_CALLS"
    ;;
  *) exit 93 ;;
esac
`)
	t.Setenv("DOCKER_FIXTURE_CALLS", calls)
	sandbox := &dockerSandbox{id: "fixture-gate", name: "sandbox-live-workspace", workspace: t.TempDir(), builtImage: "fixture-image", started: true}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	out, err := sandbox.Exec(ctx, CommandSpec{Argv: []string{"verify"}, NetworkIsolated: true}, func(event domain.TelemetryEvent) {
		if event.Name == "process.stdout" && strings.Contains(event.Message, "gate started") {
			cancel()
		}
	})
	if err == nil || !errors.Is(ctx.Err(), context.Canceled) || !strings.Contains(out, "gate started") {
		t.Fatalf("cancelled gate output = %q, error = %v, context = %v", out, err, ctx.Err())
	}
	data, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("Docker calls = %q", data)
	}
	gate, ok := strings.CutPrefix(lines[0], "run "+dockerSandboxPrefix+"gate-fixture-gate-")
	if !ok || gate == "" || lines[1] != "rm "+strings.TrimPrefix(lines[0], "run ") || !sandbox.started {
		t.Fatalf("cancellation targeted the wrong container: calls = %q, workspace started = %v", data, sandbox.started)
	}
}
