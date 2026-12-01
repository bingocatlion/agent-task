// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func verifyZYMIPilot(t *testing.T, ctx context.Context, platform mantisAcceptancePlatform, hubURL, hubOwner string) {
	t.Helper()
	database := os.Getenv("MANTIS_ZYMI_TEST_DB")
	if database == "" {
		t.Fatal("set MANTIS_ZYMI_TEST_DB to a disposable loopback PostgreSQL database")
	}
	script := filepath.Join("..", "..", "e2e", "mantis", "zymi-pilot.mjs")
	cmd := exec.CommandContext(ctx, "node", script)
	cmd.Env = append(os.Environ(),
		"ZYMI_PILOT_ROOT="+t.TempDir(),
		"ZYMI_PILOT_DATABASE="+database,
		"ZYMI_PILOT_BIN="+os.Getenv("MANTIS_ZYMI_WORKSPACE_BIN"),
		"ZYMI_PILOT_PLATFORM="+platform.url,
		"ZYMI_PILOT_PLATFORM_TOKEN="+platform.token,
		"ZYMI_PILOT_PLATFORM_PROJECT="+platform.project,
		"ZYMI_PILOT_WORKFLOW="+platform.workflow,
		"ZYMI_PILOT_RUNNER="+platform.runner,
		"ZYMI_PILOT_HUB="+hubURL,
		"ZYMI_PILOT_HUB_OWNER="+hubOwner,
		"ZYMI_PILOT_TEST_RUNNER="+os.Getenv("MANTIS_ZYMI_WORKSPACE_RUNNER_BIN"),
		"ZYMI_PILOT_SMOKE_SCRIPT="+os.Getenv("MANTIS_ZYMI_PLAYWRIGHT_SCRIPT"),
		"ZYMI_PILOT_CHROMIUM="+os.Getenv("MANTIS_ZYMI_CHROMIUM"),
		"ZYMI_PILOT_CONSOLE_COMPONENT="+os.Getenv("MANTIS_ZYMI_CONSOLE_COMPONENT"),
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ZYMI pilot HTTP acceptance: %v\n%s", err, output)
	}
	t.Logf("ZYMI pilot HTTP acceptance:\n%s", output)
}
