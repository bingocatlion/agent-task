// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type mantisAcceptancePlatform struct {
	url, token, project, workflow, runner, existingRun, existingKey string
}

func verifyMantisSDKContract(t *testing.T, ctx context.Context, path, hubURL, ownerToken string,
	runHub func(string, ...string) []byte, platform mantisAcceptancePlatform,
) {
	t.Helper()
	const hubProject = "demo"
	const outsideProject = "sdk-contract-outside"
	runHub("", "project", "-url", hubURL, "-project", outsideProject)
	type agent struct {
		ID    string `json:"agent_id"`
		Token string `json:"token"`
	}
	issue := func(project, name string) agent {
		t.Helper()
		var key agent
		out := runHub("", "agent", "-url", hubURL, "-project", project, "-name", name, "-scope", "read")
		if err := json.Unmarshal(out, &key); err != nil || key.ID == "" || key.Token == "" {
			t.Fatal("failed to issue the SDK test credential")
		}
		return key
	}
	reader := issue(hubProject, "SDK reader")
	outsider := issue(outsideProject, "SDK cross-project reader")
	expired := issue(hubProject, "SDK expired reader")
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.ExecContext(ctx, "UPDATE agents SET expires=? WHERE id=?", time.Now().Add(-time.Minute).UnixMilli(), expired.ID)
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("expiring test credential: %v, %v", err, closeErr)
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("wanted exactly one expired test credential, got %d (%v)", n, err)
	}
	upstream, err := url.Parse(platform.url)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var lostReceipt atomic.Bool
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Method == http.MethodPost && response.Request.URL.Path == "/api/runs/dispatch" &&
			response.StatusCode == http.StatusCreated && lostReceipt.CompareAndSwap(false, true) {
			return errors.New("test fixture dropped the first committed SDK dispatch receipt")
		}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) }
	gateway := httptest.NewServer(proxy)
	defer gateway.Close()

	env := append(os.Environ(),
		"MANTIS_WIRE_HUB_URL="+hubURL,
		"MANTIS_WIRE_HUB_PROJECT="+hubProject,
		"MANTIS_WIRE_OWNER_TOKEN="+ownerToken,
		"MANTIS_WIRE_READER_TOKEN="+reader.Token,
		"MANTIS_WIRE_OUTSIDER_TOKEN="+outsider.Token,
		"MANTIS_WIRE_EXPIRED_TOKEN="+expired.Token,
		"MANTIS_WIRE_PLATFORM_URL="+gateway.URL,
		"MANTIS_WIRE_PLATFORM_TOKEN="+platform.token,
		"MANTIS_WIRE_PLATFORM_PROJECT="+platform.project,
		"MANTIS_WIRE_WORKFLOW="+platform.workflow,
		"MANTIS_WIRE_RUNNER="+platform.runner,
		"MANTIS_WIRE_EXISTING_RUN="+platform.existingRun,
		"MANTIS_WIRE_EXISTING_KEY="+platform.existingKey,
	)
	commands := [][]string{
		{"npm", "--prefix", "packages/mantis-sdk", "test"},
		// The checklist test runs in the portal fixture, which supplies its Git checkout.
		{"cargo", "test", "--locked", "--manifest-path", "sdk/rust/Cargo.toml", "--test", "http_contract", "--", "--ignored", "--skip", "rust_checklist_writeback_replays_on_a_live_hub"},
	}
	for _, args := range commands {
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Dir = filepath.Join("..", "..")
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s SDK HTTP contract: %v\n%s", args[0], err, out)
		}
		t.Logf("%s SDK HTTP contract passed:\n%s", args[0], out)
	}
	if !lostReceipt.Load() {
		t.Fatal("test fixture did not drop the original SDK dispatch receipt")
	}
}
