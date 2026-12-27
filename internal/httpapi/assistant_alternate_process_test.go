// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
)

const alternateAssistantMCPURL = "http://127.0.0.1:43123/session/fixture-mcp-url"

func TestAssistantAlternateCommandUsesOnlyConfiguredSessionTools(t *testing.T) {
	installAlternateAssistantFixture(t, "codex", "exit 0")
	config := writeAlternateAssistantMCPConfig(t,
		`{"mcpServers":{"agentflow_session":{"url":"`+alternateAssistantMCPURL+`"}}}`)
	dir := t.TempDir()
	spec, err := prepareAlternateAssistantCommand(t.Context(), assistantCLIRequest{
		Executor: "codex", Model: "selected-model", Prompt: "Review the current task", MCPConfig: config,
	}, dir)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Provider != "codex" || !spec.PrivateHome || !slices.Equal(spec.CredentialBindings, []runtime.CredentialBinding{runtime.BindCodex}) {
		t.Fatal("Codex must use a private home and only the Codex credential binding")
	}
	args := strings.Join(spec.Argv, "\n")
	for _, fragment := range []string{"--sandbox\nread-only", "approval_policy=\"never\"", "features.hooks=true", "--model\nselected-model"} {
		if !strings.Contains(args, fragment) {
			t.Errorf("Codex command missing %q", fragment)
		}
	}
	if strings.Contains(args, alternateAssistantMCPURL) {
		t.Fatal("the MCP endpoint was included in the process arguments")
	}
	files := map[string]string{
		"guard.py":                             `name.startswith("mcp__agentflow_session__")`,
		filepath.Join(".codex", "config.toml"): alternateAssistantMCPURL,
	}
	for name, want := range files {
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 || !strings.Contains(string(data), want) {
			t.Errorf("%s is not private or lacks the expected session configuration", name)
		}
	}

	for _, tc := range []struct {
		name   string
		config string
	}{
		{name: "invalid JSON", config: "{"},
		{name: "wrong server", config: `{"mcpServers":{"different":{"url":"` + alternateAssistantMCPURL + `"}}}`},
		{name: "missing endpoint", config: `{"mcpServers":{"agentflow_session":{}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := writeAlternateAssistantMCPConfig(t, tc.config)
			_, err := prepareAlternateAssistantCommand(t.Context(), assistantCLIRequest{
				Executor: "codex", MCPConfig: config,
			}, t.TempDir())
			if err == nil {
				t.Fatal("prepared a Codex session without a usable session MCP configuration")
			}
		})
	}
}

func TestAssistantAlternateCLIProcessReportsOnlySessionEvents(t *testing.T) {
	config := writeAlternateAssistantMCPConfig(t,
		`{"mcpServers":{"agentflow_session":{"url":"`+alternateAssistantMCPURL+`"}}}`)
	for _, tc := range []struct {
		name, binary, script, answer string
		wantsTool, wantError         bool
	}{
		{name: "Codex stream", binary: "codex", wantsTool: true, answer: "Review finished", script: `
test "$CODEX_API_KEY" = fixture-codex
test -z "${ANTHROPIC_API_KEY:-}"
test -z "${OPENAI_API_KEY:-}"
test -f "$CODEX_HOME/config.toml"
grep -q fixture-mcp-url "$CODEX_HOME/config.toml"
echo 'non-JSON CLI notice'
echo '{"type":"item.started","item":{"type":"mcp_tool_call","id":"tool-1","server":"agentflow_session","tool":"get_run_snapshot","arguments":{}}}'
echo '{"type":"item.started","item":{"type":"mcp_tool_call","id":"tool-1","server":"agentflow_session","tool":"get_run_snapshot","arguments":{}}}'
echo '{"type":"item.started","item":{"type":"mcp_tool_call","id":"reply","server":"agentflow_session","tool":"submit_assistant_reply","arguments":{}}}'
echo '{"type":"item.completed","item":{"type":"agent_message","text":"Review finished"}}'
`},
		{name: "Codex submitted reply", binary: "codex", script: `
echo '{"type":"item.started","item":{"type":"mcp_tool_call","id":"reply","server":"agentflow_session","tool":"submit_assistant_reply","arguments":{}}}'
`},
		{name: "Claude stream", binary: "claude", answer: "Review finished", script: `
test "$ANTHROPIC_API_KEY" = fixture-claude
test -z "${CODEX_API_KEY:-}"
test -n "$CLAUDE_CONFIG_DIR"
case " $* " in *" --strict-mcp-config "*) ;; *) exit 12;; esac
echo '{"type":"assistant","message":{"content":[{"type":"text","text":"Review finished"}]}}'
echo '{"type":"result","result":"Review finished"}'
`},
		{name: "Claude process failure", binary: "claude", wantError: true, script: "echo synthetic-failure >&2\nexit 4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			t.Setenv("OPENAI_API_KEY", "fixture-operator-key")
			installAlternateAssistantFixture(t, tc.binary, tc.script)
			var events []assistantStreamEvent
			answer, session, err := runAlternateAssistantCLI(t.Context(), assistantCLIRequest{
				Executor: tc.binary, SessionID: "original-session", Prompt: "Review the task", MCPConfig: config,
			}, domain.User{CodexAPIKey: "fixture-codex", ClaudeCodeAPIKey: "fixture-claude"}, func(event assistantStreamEvent) {
				events = append(events, event)
			})
			if (err != nil) != tc.wantError || answer != tc.answer || session != "original-session" {
				t.Fatalf("answer=%q session=%q error=%v", answer, session, err)
			}
			tools := 0
			var finalEvent assistantStreamEvent
			for _, event := range events {
				switch event.Kind {
				case "answer":
					finalEvent = event
				case "tool":
					tools++
					if event.ID != "tool-1" || event.Tool != "get_run_snapshot" {
						t.Errorf("unexpected tool event: %+v", event)
					}
				}
			}
			if tools > 1 || (tools == 1) != tc.wantsTool {
				t.Fatalf("unexpected tool events: %+v", events)
			}
			if tc.name == "Codex stream" && (!finalEvent.Full || finalEvent.Text != tc.answer) {
				t.Fatalf("unexpected final answer event: %+v", finalEvent)
			}
			if tc.name == "Codex submitted reply" && len(events) != 0 {
				t.Fatalf("the private MCP reply appeared as a public stream event: %+v", events)
			}
			paths, err := os.ReadDir(tmp)
			if err != nil || len(paths) != 0 {
				t.Fatalf("provider left temporary session files: %v, %v", paths, err)
			}
		})
	}
}

func installAlternateAssistantFixture(t *testing.T, binary, script string) {
	t.Helper()
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, binary), []byte("#!/bin/sh\nset -eu\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", strings.Join([]string{binDir, "/usr/bin", "/bin"}, string(os.PathListSeparator)))
}

func writeAlternateAssistantMCPConfig(t *testing.T, document string) string {
	t.Helper()
	config := filepath.Join(t.TempDir(), "session-mcp.json")
	if err := os.WriteFile(config, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	return config
}
