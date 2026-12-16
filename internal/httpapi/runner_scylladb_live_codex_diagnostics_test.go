// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	flowruntime "agentflow/internal/runtime"
)

var liveCodexFixtureTools = []string{"cat", "ls", "sed", "grep", "head", "wc", "stat"}

const (
	liveCodexToolsReady   = "mantis-live-codex-fixture: shell-tools-ready"
	liveCodexToolsMissing = "mantis-live-codex-fixture: shell-tools-missing"
)

func installLiveCodexFixtureExecutable(t *testing.T, bin, binary string) {
	t.Helper()
	for _, name := range liveCodexFixtureTools {
		var source string
		for _, dir := range []string{"/bin", "/usr/bin"} {
			path := filepath.Join(dir, name)
			if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
				source = path
				break
			}
		}
		if source == "" {
			t.Fatalf("real Codex fixture requires system utility %s", name)
		}
		if err := os.Symlink(source, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	quotedBinary := "'" + strings.ReplaceAll(binary, "'", "'\"'\"'") + "'"
	// The wrapper runs as the Codex child inside the same sandbox and reports
	// only whether its inherited search path contains the fixture utilities.
	script := `#!/bin/sh
set -eu
if [ "${1-}" = exec ]; then
  for tool in ` + strings.Join(liveCodexFixtureTools, " ") + `; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      printf '%s\n' '` + liveCodexToolsMissing + `' >&2
      exit 127
    fi
  done
  printf '%s\n' '` + liveCodexToolsReady + `' >&2
fi
exec ` + quotedBinary + ` "$@"
`
	if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
}

func reportLiveCodexFixtureFailure(t *testing.T, f *scyllaRunnerHTTPFixture, runID, runnerRoot string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	intent, found, err := f.runs.ReadFixedNativeScript(ctx, runID)
	if err != nil || !found {
		t.Log("real Codex diagnostics: native intent unavailable")
		return
	}
	if intent.Task.Action != domain.RunnerTaskActionContinueAgent {
		t.Log("real Codex diagnostics: Agent continuation has no task intent")
		return
	}
	task, found := f.tasks.RunnerTask(intent.Task.ID)
	if !found {
		t.Log("real Codex diagnostics: Agent task has no queue receipt")
		return
	}
	status := "other"
	switch task.Status {
	case domain.RunnerTaskQueued, domain.RunnerTaskLeased, domain.RunnerTaskRunning,
		domain.RunnerTaskSuccess, domain.RunnerTaskFailed, domain.RunnerTaskCanceled:
		status = task.Status
	}
	events := f.tasks.RunnerTaskEvents(task.ID)
	counts := liveCodexEventCounts(events)
	for _, statusCode := range liveCodexErrorClasses(task.Error) {
		counts["receipt."+statusCode]++
	}
	var lastEventMS int64
	if task.StartedAt != nil && len(events) > 0 {
		lastEventMS = max(0, events[len(events)-1].Ts.Sub(*task.StartedAt).Milliseconds())
	}
	artifact, artifactErr := os.Lstat(filepath.Join(runnerRoot, "workspace", "runs", runID, "workspace", "review.txt"))
	encoded, err := json.Marshal(counts)
	if err != nil {
		t.Log("real Codex diagnostics: unable to encode event counts")
		return
	}
	t.Logf("real Codex diagnostics: task_status=%s attempt=%d started=%t completed=%t event_count=%d last_event_ms=%d artifact_present=%t classified=%s",
		status, task.Attempt, task.StartedAt != nil, task.CompletedAt != nil, len(events), lastEventMS,
		artifactErr == nil && artifact.Mode().IsRegular(), encoded)
}

func liveCodexEventCounts(events []domain.RunnerTaskEvent) map[string]int {
	counts := map[string]int{}
	for _, event := range events {
		switch event.Type {
		case "observation":
			var frame struct {
				Name       string
				Attributes struct {
					Outcome    string
					HTTPStatus int
				}
			}
			if json.Unmarshal([]byte(event.Data), &frame) != nil {
				continue
			}
			switch frame.Name {
			case "process.started", "process.finished", "process.start_failed":
				counts[frame.Name]++
			case flowruntime.RunnerLoginRefreshEvent:
				switch frame.Attributes.Outcome {
				case "ready", "request", "local_rejected", "local_failure", "transport_deadline", "transport_failure", "success":
					counts["relay."+frame.Attributes.Outcome]++
				case "issuer_http":
					if code := frame.Attributes.HTTPStatus; code >= 100 && code <= 599 {
						counts["relay.issuer_http."+strconv.Itoa(code)]++
					}
				}
			}
		case "stdout":
			var frame struct {
				Type string
				Item struct {
					Type     string
					ExitCode *int `json:"exit_code"`
				}
			}
			if json.Unmarshal([]byte(event.Data), &frame) != nil {
				continue
			}
			switch frame.Type {
			case "thread.started", "turn.started", "turn.completed", "turn.failed", "error":
				counts["codex."+frame.Type]++
			case "item.started", "item.completed":
				if frame.Item.Type == "command_execution" {
					counts["codex.command."+frame.Type]++
					if frame.Item.ExitCode != nil && *frame.Item.ExitCode != 0 {
						counts["codex.command.nonzero"]++
					}
				}
			}
			if frame.Type == "error" || frame.Type == "turn.failed" {
				for _, class := range liveCodexErrorClasses(event.Data) {
					counts["provider."+class]++
				}
			}
		case "stderr":
			for _, class := range liveCodexErrorClasses(event.Data) {
				counts["stderr."+class]++
			}
		}
	}
	return counts
}

func liveCodexErrorClasses(data string) []string {
	var classes []string
	lower := strings.ToLower(data)
	for _, rule := range []struct {
		class   string
		matches []string
	}{
		{"shell_tools_ready", []string{liveCodexToolsReady}},
		{"shell_tools_missing", []string{liveCodexToolsMissing}},
		{"tool_not_found", []string{"command not found", "executable file not found", "no such file or directory"}},
		{"permission_error", []string{"permission denied", "operation not permitted"}},
		{"auth_error", []string{"401 unauthorized", "status code 401", "invalid_grant", "invalid authentication", "failed to refresh"}},
		{"rate_limit", []string{"429 too many requests", "status code 429", "rate limit", "usage limit"}},
		{"transport_retry", []string{"reconnecting", "stream disconnected", "connection reset", "connection refused", "failed to connect"}},
		{"timeout", []string{"timed out", "deadline exceeded", "operation timeout"}},
		{"tls_error", []string{"certificate verify failed", "unknown issuer", "tls error"}},
	} {
		for _, phrase := range rule.matches {
			if strings.Contains(lower, phrase) {
				classes = append(classes, rule.class)
				break
			}
		}
	}
	return classes
}

func TestLiveCodexFixtureToolsInNativeSandbox(t *testing.T) {
	if !flowruntime.NativeSandboxAvailable(domain.SandboxDriverNative) {
		t.Skip("native sandbox is unavailable")
	}
	ctx := t.Context()
	bin, workspace := t.TempDir(), t.TempDir()
	sandbox, err := flowruntime.OpenRemoteSandbox(ctx, "fixture-path", workspace, domain.SandboxProfile{Driver: domain.SandboxDriverNative},
		flowruntime.SandboxRequirements{}, flowruntime.SandboxResources{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sandbox.Close(context.Background()) })
	path := map[string]string{"PATH": bin}
	probe := flowruntime.WithCommandEnvironment(flowruntime.CommandSpec{Argv: []string{"/bin/sh", "-c", "! command -v cat >/dev/null 2>&1"}}, path)
	if _, err := sandbox.Exec(ctx, probe, nil); err != nil {
		t.Fatal("the original fixture PATH unexpectedly provided cat to the native child")
	}
	fake := filepath.Join(t.TempDir(), "codex ' fixture")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\nset -eu\ntest \"$1\" = exec\ncommand -v cat >/dev/null 2>&1\nprintf 'offline fixture tool probe completed\\n'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	installLiveCodexFixtureExecutable(t, bin, fake)
	command := flowruntime.WithCommandEnvironment(flowruntime.CommandSpec{Argv: []string{filepath.Join(bin, "codex"), "exec"}}, path)
	output, err := sandbox.Exec(ctx, command, nil)
	if err != nil || !strings.Contains(output, liveCodexToolsReady) || !strings.Contains(output, "offline fixture tool probe completed") {
		t.Fatalf("controlled utility path did not reach the wrapped native Codex child: %v", err)
	}
}

func TestLiveCodexDiagnosticsClassifyWithoutExposingEventBody(t *testing.T) {
	const privateMarker = "fixture-private-account-marker"
	events := []domain.RunnerTaskEvent{
		{Type: "observation", Data: `{"name":"process.started","message":"private argument ` + privateMarker + `"}`},
		{Type: "stdout", Data: `{"type":"thread.started","thread_id":"` + privateMarker + `"}`},
		{Type: "stdout", Data: `{"type":"item.completed","item":{"type":"command_execution","command":"` + privateMarker + `","exit_code":127}}`},
		{Type: "stdout", Data: `{"type":"error","message":"429 Too Many Requests ` + privateMarker + `"}`},
		{Type: "stderr", Data: "Reconnecting after stream disconnected: " + privateMarker},
		{Type: "stderr", Data: liveCodexToolsReady},
		{Type: "observation", Data: `{"name":"runner.login.refresh","attributes":{"outcome":"ready","unexpected":"` + privateMarker + `"}}`},
		{Type: "observation", Data: `{"name":"runner.login.refresh","attributes":{"outcome":"issuer_http","httpStatus":401,"unexpected":"` + privateMarker + `"}}`},
		{Type: "observation", Data: `{"name":"runner.login.refresh","attributes":{"outcome":"transport_deadline"}}`},
		{Type: "observation", Data: `{"name":"runner.login.refresh","attributes":{"outcome":"` + privateMarker + `","httpStatus":200}}`},
		{Type: "observation", Data: `{"name":"` + privateMarker + `"}`},
	}
	counts := liveCodexEventCounts(events)
	for _, class := range []string{"process.started", "codex.thread.started", "codex.command.nonzero", "provider.rate_limit", "stderr.transport_retry", "stderr.shell_tools_ready", "relay.ready", "relay.issuer_http.401", "relay.transport_deadline"} {
		if counts[class] != 1 {
			t.Errorf("missing diagnostic category %s", class)
		}
	}
	encoded, err := json.Marshal(counts)
	if err != nil || strings.Contains(string(encoded), privateMarker) {
		t.Fatal("diagnostic exposed an unapproved event value")
	}
}
