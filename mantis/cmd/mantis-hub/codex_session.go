// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
)

// Each top-level conversation gets a new group. Codex passes its MCP
// configuration to the child agents it starts for this conversation.
func codexSession(ctx context.Context, args []string) error {
	if os.Getenv("MANTIS_ACCOUNT_TOKEN") == "" {
		return errors.New("set MANTIS_ACCOUNT_TOKEN before starting a Hub conversation")
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	endpoint := os.Getenv("MANTIS_HUB_URL")
	if endpoint == "" {
		endpoint = "http://" + defaultAddr
	}
	if _, err := newClient(endpoint, ""); err != nil {
		return err
	}
	settings, _ := json.Marshal([]string{"stdio", "-account", "-url", endpoint, "-session", rand.Text()})
	options := []string{"-c", "mcp_servers.mantis.command=" + strconv.Quote(executable), "-c", "mcp_servers.mantis.args=" + string(settings), "-c", `mcp_servers.mantis.env_vars=["MANTIS_ACCOUNT_TOKEN"]`}
	cmd := exec.CommandContext(ctx, "codex", append(options, args...)...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
