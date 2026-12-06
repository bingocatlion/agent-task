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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
)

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
			if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
				!strings.HasPrefix(u.Path, "/mantis_test_") || u.Query().Get("sslmode") != "verify-full" {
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
	const recipient = "private-target"
	const messageID = "controlled-dingtalk-process-query-key"
	bot, err := store.SaveNotificationBotChecked(domain.NotificationBot{ID: "relay-bot", ProjectID: project.ID, OwnerID: project.OwnerID,
		Name: "integration bot", BotID: "synthetic-app", Enabled: true, Channel: domain.BotChannelDingTalk,
		TenantExpected: "fixture-corp", TenantExpectedBy: project.OwnerID}, "fixture-secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordBotTenantCandidate(bot.ID, bot.TenantExpected, "fixture-event", bot.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	bot, err = store.NotificationBot(bot.ID)
	if err != nil {
		t.Fatal(err)
	}
	bindBotTestUser(t, store, bot, recipient, project.OwnerID)
	now := time.Now().UTC()
	if err := store.MarkBotPushTargetVerified(bot, recipient, project.OwnerID, now); err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: recipient, Name: "Private fixture name", Type: "single", VerifiedAt: &now}
	bot.SecretConfigured = true
	if err := store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	router := platform("notification-relay-integration")
	var requests atomic.Int32
	var eventCursor atomic.Int64
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var submitted int32
		if r.Method == http.MethodPost {
			data, err := io.ReadAll(r.Body)
			var notice domain.HubEventNotice
			if err != nil || json.Unmarshal(data, &notice) != nil || notice.Kind != "task_handoff" ||
				notice.Status != "review" || notice.Project != "demo" || notice.Source != "fixture-hub" || notice.Cursor <= 0 {
				t.Error("relay did not forward the committed review event")
			}
			eventCursor.Store(notice.Cursor)
			r.Body = io.NopCloser(bytes.NewReader(data))
			submitted = requests.Add(1)
		}
		capture := httptest.NewRecorder()
		router.ServeHTTP(capture, r)
		if submitted == 1 && capture.Code == http.StatusOK {
			// Trigger a transport failure only after the real queue committed.
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
			t.Error(err)
		}
		if submitted == 2 && capture.Code == http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"id": strings.Repeat("0", 64), "status": "pending"})
			return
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
	if err := runCLI(relay...); err == nil {
		t.Fatal("the relay accepted a receipt for a different delivery")
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}

	// then
	if requests.Load() != 3 {
		t.Fatalf("expected two replays and no request after checkpoint, got %d", requests.Load())
	}
	var sentText string
	channel := &stubPushChannel{stubChannel: stubChannel{botinteraction.ChannelDingTalk},
		results: []botinteraction.SendResult{{Outcome: botinteraction.Delivered, PlatformMessageID: messageID}},
		onPush:  func(msg botinteraction.OutboundMessage) { sentText = msg.Text }}
	service := notification.New(store)
	service.Interactions.RegisterChannel(channel)
	receipts, err := store.NotificationDeliveries(project.ID)
	if err != nil || len(receipts) != 1 || receipts[0].Status != "pending" {
		t.Fatalf("expected one queued delivery after relay restart: %+v (%v)", receipts, err)
	}
	queued := receipts[0]
	t.Setenv("MANTIS_TOKEN", "")
	lookup := []string{"notification-relay", "-platform-url", destination.URL, "-source", "fixture-hub",
		"-project", "demo", "-platform-project", project.ID, "-bot", bot.ID, "-receipt-cursor", strconv.FormatInt(eventCursor.Load(), 10)}
	type auditReceipt struct {
		ID, Status, EventType, ReceiptSource, PlatformMessageID string
		SentAt                                                  *time.Time
		DeliveryGeneration                                      int
		Archived                                                bool
	}
	readReceipt := func() auditReceipt {
		t.Helper()
		var receipt auditReceipt
		data, err := exec.CommandContext(ctx, binary, lookup...).CombinedOutput()
		if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.ID != queued.ID ||
			receipt.EventType != "hub_review_requested" || strings.Contains(string(data), recipient) ||
			strings.Contains(string(data), "private handoff") || strings.Contains(string(data), "fixture-secret") {
			t.Fatalf("read-only CLI audit failed: %s (%v)", data, err)
		}
		return receipt
	}
	if got := readReceipt(); got.Status != "pending" || got.SentAt != nil || got.PlatformMessageID != "" || got.Archived {
		t.Fatalf("pending receipt reported a send: %+v", got)
	}
	if err := store.DB.Exec("ALTER TABLE notification_bots RENAME TO unavailable_notification_bots").Error; err != nil {
		t.Fatal(err)
	}
	processed, processErr := service.ProcessOne(ctx)
	if err := store.DB.Exec("ALTER TABLE unavailable_notification_bots RENAME TO notification_bots").Error; err != nil {
		t.Fatal(err)
	}
	retained, err := store.NotificationDelivery(queued.ID)
	if !processed || processErr == nil || err != nil || retained.Status != "sending" ||
		retained.LeaseUntil == nil || retained.SendStartedAtUS != 0 || len(channel.targets) != 0 {
		t.Fatalf("config read failure lost the queued delivery: status=%q, sends=%d, worker=%v, read=%v",
			retained.Status, len(channel.targets), processErr, err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	service = notification.New(store)
	service.Interactions.RegisterChannel(channel)
	if processed, err := service.ProcessOne(ctx); !processed || err != nil {
		t.Fatalf("process: %v (%v)", processed, err)
	}
	receipts, err = store.NotificationDeliveries(project.ID)
	if err != nil || len(receipts) != 1 || receipts[0].ID != queued.ID || receipts[0].Status != "sent" ||
		receipts[0].Attempts != 2 || receipts[0].SentAt == nil || receipts[0].ReceiptSource != "platform" {
		t.Fatalf("unexpected deliveries: %+v (%v)", receipts, err)
	}
	sent := readReceipt()
	if sent.Status != "sent" || sent.SentAt == nil || !sent.SentAt.Equal(*receipts[0].SentAt) ||
		sent.PlatformMessageID != messageID || sent.ReceiptSource != "platform" || sent.Archived ||
		sent.DeliveryGeneration != receipts[0].DeliveryGeneration || sent.DeliveryGeneration <= 0 {
		t.Fatalf("CLI did not return the same provider receipt: %+v", sent)
	}
	if _, err := store.PurgeBotNotifications(ctx, now.Add(3*time.Hour), repo.BotRetentionPolicy{Body: time.Hour, Record: 2 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	archived := readReceipt()
	if !archived.Archived || archived.PlatformMessageID != "" || archived.Status != sent.Status ||
		archived.SentAt == nil || !archived.SentAt.Equal(*sent.SentAt) || archived.ReceiptSource != sent.ReceiptSource {
		t.Fatalf("retention did not preserve a redacted delivery receipt: %+v", archived)
	}
	if processed, err := service.ProcessOne(ctx); processed || err != nil || requests.Load() != 3 {
		t.Fatalf("read-only audit created outbound work: processed=%t, posts=%d, err=%v", processed, requests.Load(), err)
	}
	if len(channel.targets) != 1 || channel.targets[0] != recipient ||
		!strings.Contains(sentText, "1 项任务待审核") || strings.Contains(sentText, "private") {
		t.Fatalf("unexpected controlled provider delivery: %q %s", channel.targets, sentText)
	}
	t.Logf("cursor %d: same delivery read as pending, sent with controlled DingTalk message ID, and archived; one push",
		eventCursor.Load())
}
