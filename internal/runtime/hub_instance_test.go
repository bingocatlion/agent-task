// SPDX-License-Identifier: GPL-3.0-only
package runtime

import (
	"agentflow/internal/domain"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPlatformRoleRegistersHubInstance(t *testing.T) {
	workspace := t.TempDir()
	binary := os.Getenv("MANTIS_TEST_HUB_BINARY")
	live := binary != "" && os.Getenv("MANTIS_TEST_INSTANCE_URL") != "" && os.Getenv("MANTIS_TEST_INSTANCE_FILE") != ""
	if !live {
		binary = "mantis-hub"
	}
	args := []string{"stdio", "-account"}
	if live {
		args = append(args, "-url", os.Getenv("MANTIS_TEST_INSTANCE_URL"), "-account-token-file", os.Getenv("MANTIS_TEST_INSTANCE_FILE"))
	}
	agent := domain.AgentDefinition{ID: "qa-role", Name: "Verifier"}
	bundle := domain.AgentAssetBundle{MCPServers: []domain.MCPServerDefinition{{ID: "mantis", Transport: "stdio", Command: binary, Args: args}}}
	cfg, err := materialize(workspace, "instance-flow", domain.ExecutorDefinition{Kind: "codex"}, agent, bundle)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(workspace, cfg.AgentRoot, "mcp.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		MCPServers map[string]struct {
			Command string
			Args    []string
		}
	}
	if err = json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cfg.Args, `mcp_servers.mantis.tools.whoami.approval_mode="approve"`) {
		t.Fatal("unattended Codex cannot verify its Hub identity")
	}
	m := config.MCPServers["mantis"]
	for _, value := range []string{"-session", "-source", "platform", "-definition", agent.ID} {
		if !slices.Contains(m.Args, value) {
			t.Fatalf("missing %s", value)
		}
	}
	if !live {
		return
	}
	if os.Getenv("MANTIS_TEST_PLATFORM_CODEX") == "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		args := []string{"exec", "--ignore-user-config", "--ignore-rules", "--skip-git-repo-check", "--ephemeral", "-s", "read-only"}
		args = append(args, cfg.Args...)
		args = append(args, "-c", `mcp_servers.mantis.enabled_tools=["whoami"]`, "Call mantis.whoami and return only the agent_id. Do not use shell.")
		cmd := exec.CommandContext(ctx, "codex", args...)
		cmd.Dir = workspace
		out, err := cmd.Output()
		if err != nil || !strings.HasPrefix(strings.Trim(strings.TrimSpace(string(out)), "`"), "a_") {
			t.Fatal("platform Codex did not return its Hub instance ID")
		}
		t.Logf("role %s, Hub ID %s", agent.ID, strings.TrimSpace(string(out)))
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, m.Command, m.Args...)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		in.Close()
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	write := json.NewEncoder(in)
	read := json.NewDecoder(out)
	call := func(id int, method string, params any) map[string]any {
		t.Helper()
		msg := map[string]any{"jsonrpc": "2.0", "method": method, "params": params}
		if id > 0 {
			msg["id"] = id
		}
		if err := write.Encode(msg); err != nil {
			t.Fatal(err)
		}
		if id == 0 {
			return nil
		}
		for {
			var reply struct {
				ID     int
				Result map[string]any
				Error  any
			}
			if err := read.Decode(&reply); err != nil {
				t.Fatal(err)
			}
			if reply.ID == id {
				if reply.Error != nil || reply.Result["isError"] == true {
					t.Fatalf("%s failed", method)
				}
				return reply.Result
			}
		}
	}
	call(1, "initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]string{"name": "role-runner", "version": "1"}})
	call(0, "notifications/initialized", map[string]any{})
	r := call(2, "tools/call", map[string]any{"name": "whoami", "arguments": map[string]any{}})
	data := r["structuredContent"].(map[string]any)["data"].(map[string]any)
	if data["agent_id"] == "" || data["agent_id"] == nil {
		t.Fatal("missing instance identity")
	}
	t.Logf("Platform definition %s connected as %s", agent.ID, data["agent_id"])
}
