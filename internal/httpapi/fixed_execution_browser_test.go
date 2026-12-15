// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func verifyFixedExecutionBrowserControls(t *testing.T, ctx context.Context, base, scenario, project, run string, cookies map[string]string) {
	t.Helper()
	command := exec.CommandContext(ctx, "node", "../../e2e/mantis/fixed-execution-project-controls.mjs")
	command.Env = append(os.Environ(), "MANTIS_TEST_CONTROLS_URL="+base, "MANTIS_TEST_CONTROLS_CASE="+scenario,
		"MANTIS_TEST_CONTROLS_PROJECT="+project, "MANTIS_TEST_CONTROLS_RUN="+run)
	for role, cookie := range cookies {
		command.Env = append(command.Env, "MANTIS_TEST_CONTROLS_"+role+"="+strings.TrimPrefix(cookie, authCookieName+"="))
	}
	output, err := command.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "Mantis MUI fixed execution verified "+scenario) {
		t.Fatalf("fixed execution browser %s: %v\n%s", scenario, err, output)
	}
	t.Log(strings.TrimSpace(string(output)))
}
