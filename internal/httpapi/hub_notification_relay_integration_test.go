// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notification"
)

type hubRelayProvider struct {
	target domain.BotChat
	sent   []string
}

func (p *hubRelayProvider) Sessions(context.Context, string, string) ([]domain.BotChat, error) {
	return []domain.BotChat{p.target}, nil
}

func (p *hubRelayProvider) Send(_ context.Context, _, _, target, text string) error {
	p.sent = append(p.sent, target+" "+text)
	return nil
}

func TestHubNotificationRelay_RecoversFromReceiptLoss_AcrossRealHTTPServices(t *testing.T) {
	binary := os.Getenv("MANTIS_TEST_HUB_BINARY")
	if binary == "" {
		t.Skip("set MANTIS_TEST_HUB_BINARY to a built Hub CLI to run the service integration")
	}
	t.Run("SQLite", func(t *testing.T) {
		testHubNotificationRelay(t, binary, "sqlite", "")
	})
	if dsn := os.Getenv("MANTIS_TEST_HUB_RELAY_POSTGRES_DSN"); dsn != "" {
		t.Run("PostgreSQL", func(t *testing.T) {
			u, err := url.Parse(dsn)
			if err != nil || u.Scheme != "postgres" || !strings.HasPrefix(u.Path, "/mantis_test_") || u.Query().Get("sslmode") != "verify-full" {
				t.Fatal("PostgreSQL relay fixture must use a fresh mantis_test_* database with sslmode=verify-full")
			}
			testHubNotificationRelay(t, binary, "postgres", dsn)
		})
	}
}

func testHubNotificationRelay(t *testing.T, binary, driver, dsn string) {
	t.Helper()
	// given
	const ownerToken = "synthetic-hub-owner-token-for-notification-integration"
	const platformToken = "synthetic-platform-notification-token"
	t.Setenv("MANTIS_OWNER_TOKEN", ownerToken)
	t.Setenv("MANTIS_TOKEN", ownerToken)
	t.Setenv("MANTIS_LOOPFORGE_URL", "")
	t.Setenv("MANTIS_HUB_POLICY", "")
	t.Setenv("MANTIS_NOTIFICATION_PLATFORM_TOKEN", platformToken)
	t.Setenv("MANTIS_DB_DRIVER", driver)
	t.Setenv("MANTIS_POSTGRES_DSN", dsn)
	t.Setenv("MANTIS_POSTGRES_SCHEMA_MODE", "auto")
	t.Setenv("MANTIS_TENANT_ID", "notification-fixture")
	dir := t.TempDir()
	t.Setenv("MANTIS_CONTENT_KEY_FILE", "")
	t.Setenv("MANTIS_GRAPH_BLOB_DIR", "")
	checklist := filepath.Join(dir, "tasks.md")
	if err := os.WriteFile(checklist, []byte("- [ ] 1.1 private task fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	databaseFlags := []string{"-driver", driver}
	if driver == "sqlite" {
		databaseFlags = append(databaseFlags, "-db", filepath.Join(dir, "hub.sqlite"))
	} else {
		t.Setenv("MANTIS_CONTENT_KEY_FILE", filepath.Join(dir, "content.key"))
		t.Setenv("MANTIS_GRAPH_BLOB_DIR", filepath.Join(dir, "graphs"))
	}
	runCLI := func(args ...string) error {
		t.Helper()
		command := exec.CommandContext(ctx, binary, args...)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Logf("%s: %s", args[0], output)
		}
		return err
	}
	if err := runCLI(append([]string{"init"}, databaseFlags...)...); err != nil {
		t.Fatal(err)
	}
	server := exec.CommandContext(ctx, binary, append([]string{"serve", "-listen", "127.0.0.1:0", "-print-address"}, databaseFlags...)...)
	var startupLog bytes.Buffer
	server.Stderr = &startupLog
	stdout, err := server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	t.Cleanup(func() {
		cancel()
		if !waited {
			_ = server.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		exit := server.Wait()
		waited = true
		t.Fatalf("Hub did not report its bound address: %v\n%s", exit, startupLog.String())
	}
	hubURL := "http://" + scanner.Text()
	if err := runCLI("project", "-url", hubURL, "-project", "demo"); err != nil {
		t.Fatal(err)
	}
	if err := runCLI("import", "-url", hubURL, "-project", "demo", "-change", "test", "-file", checklist); err != nil {
		t.Fatal(err)
	}
	post := func(token, path string, payload any, result any) {
		t.Helper()
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, hubURL+"/api/hub/v1"+path, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("Hub %s returned %d: %s", path, resp.StatusCode, body)
		}
		if result != nil {
			if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
				t.Fatal(err)
			}
		}
	}
	var agent struct{ Token string }
	post(ownerToken, "/agents", map[string]string{"project": "demo", "name": "test agent", "scope": "write"}, &agent)
	var claim struct {
		ID              string `json:"id"`
		ClaimToken      string `json:"claim_token"`
		LeaseGeneration int64  `json:"lease_generation"`
	}
	post(agent.Token, "/tasks/next", map[string]string{"project": "demo", "request_id": "relay-claim"}, &claim)
	post(agent.Token, "/tasks/handoff", map[string]any{"project": "demo", "task_id": claim.ID, "claim_token": claim.ClaimToken,
		"lease_generation": claim.LeaseGeneration, "to_status": "review", "note": "private handoff fixture", "request_id": "relay-demo"}, nil)

	store, platform := dispatchTestPlatform(t)
	project, ok := store.Project("platform")
	if !ok || project.OwnerID == 0 {
		t.Fatal("test platform project is missing")
	}
	sum := sha256.Sum256([]byte(platformToken))
	if err := store.PutAPIToken(domain.APIToken{ID: "hub-relay-integration", UserID: project.OwnerID, TokenHash: hex.EncodeToString(sum[:])}); err != nil {
		t.Fatal(err)
	}
	target := domain.BotChat{ID: "test-target", Name: "Synthetic group", Type: "group"}
	bot := domain.NotificationBot{ID: "relay-bot", ProjectID: project.ID, OwnerID: project.OwnerID,
		Name: "integration bot", BotID: "synthetic-app", Enabled: true, Target: &target, SecretConfigured: true}
	if err := store.SaveNotificationBot(bot, "fixture-secret"); err != nil {
		t.Fatal(err)
	}
	router := platform("notification-relay-integration")
	var requests atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capture := httptest.NewRecorder()
		router.ServeHTTP(capture, r)
		if requests.Add(1) == 1 && capture.Code == http.StatusOK {
			// Trigger a transport failure only after the real queue committed.
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
			t.Error(err)
		}
		for key, values := range capture.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(capture.Code)
		_, _ = w.Write(capture.Body.Bytes())
	}))
	t.Cleanup(destination.Close)
	relay := []string{"notification-relay", "-url", hubURL, "-platform-url", destination.URL, "-source", "fixture-hub",
		"-project", "demo", "-platform-project", project.ID, "-bot", bot.ID, "-after", "0",
		"-state", filepath.Join(dir, "relay.json"), "-watch", "0"}

	// when
	if err := runCLI(relay...); err == nil {
		t.Fatal("the first receipt must fail after commit")
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("expected one platform request, got %d", got)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}

	// then
	if requests.Load() != 2 {
		t.Fatalf("expected one replay and no request after checkpoint, got %d", requests.Load())
	}
	service := notification.New(store)
	provider := &hubRelayProvider{target: target}
	service.Provider = provider
	receipts, err := store.NotificationDeliveries(project.ID)
	if err != nil || len(receipts) != 1 || receipts[0].Status != "pending" {
		t.Fatalf("expected one queued delivery after relay restart: %+v (%v)", receipts, err)
	}
	queued := receipts[0]
	if err := store.DB.Exec("ALTER TABLE notification_bots RENAME TO unavailable_notification_bots").Error; err != nil {
		t.Fatal(err)
	}
	processed, processErr := service.ProcessOne(ctx)
	if err := store.DB.Exec("ALTER TABLE unavailable_notification_bots RENAME TO notification_bots").Error; err != nil {
		t.Fatal(err)
	}
	retained, err := store.NotificationDelivery(queued.ID)
	if !processed || processErr == nil || err != nil || retained.Status != "sending" ||
		retained.LeaseUntil == nil || retained.SendStartedAtUS != 0 || len(provider.sent) != 0 {
		t.Fatalf("config read failure lost the queued delivery: status=%q, sends=%d, worker=%v, read=%v",
			retained.Status, len(provider.sent), processErr, err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	service = notification.New(store)
	service.Provider = provider
	if processed, err := service.ProcessOne(ctx); !processed || err != nil {
		t.Fatalf("process: %v (%v)", processed, err)
	}
	receipts, err = store.NotificationDeliveries(project.ID)
	if err != nil || len(receipts) != 1 || receipts[0].ID != queued.ID || receipts[0].Status != "sent" ||
		receipts[0].Attempts != 2 || receipts[0].SentAt == nil || receipts[0].ReceiptSource != "platform" {
		t.Fatalf("unexpected deliveries: %+v (%v)", receipts, err)
	}
	if len(provider.sent) != 1 || !strings.Contains(provider.sent[0], "1 项任务待审核") || strings.Contains(provider.sent[0], "private") {
		t.Fatalf("unexpected provider delivery: %q", provider.sent)
	}
}
