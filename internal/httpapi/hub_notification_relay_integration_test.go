// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"agentflow/internal/botinteraction"
	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestHubNotificationRelay_RecoversFromReceiptLoss_AcrossRealHTTPServices(t *testing.T) {
	binary := os.Getenv("MANTIS_TEST_HUB_BINARY")
	if binary == "" {
		t.Skip("set MANTIS_TEST_HUB_BINARY to a built Hub CLI to run the service integration")
	}
	t.Run("SQLite", func(t *testing.T) {
		testHubNotificationRelay(t, binary, "sqlite", "", "")
	})
	postgresDSN := os.Getenv("MANTIS_TEST_HUB_RELAY_POSTGRES_DSN")
	mysqlDSN := os.Getenv("MANTIS_TEST_HUB_RELAY_MYSQL_DSN")
	if postgresDSN == "" {
		if mysqlDSN != "" {
			t.Fatal("the MySQL platform fixture also requires a PostgreSQL TLS Hub fixture")
		}
		return
	}
	u, err := url.Parse(postgresDSN)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		!strings.HasPrefix(u.Path, "/mantis_test_") || u.Query().Get("sslmode") != "verify-full" {
		t.Fatal("PostgreSQL relay fixture must use a fresh mantis_test_* database with sslmode=verify-full")
	}
	t.Run("PostgreSQL", func(t *testing.T) {
		testHubNotificationRelay(t, binary, "postgres", postgresDSN, "")
	})
	if mysqlDSN != "" {
		t.Run("PostgreSQLHubMySQLPlatform", func(t *testing.T) {
			testHubNotificationRelay(t, binary, "postgres", postgresDSN, mysqlDSN)
		})
	}
}

func TestHubNotificationRelay_MongoDBAfterFailover(t *testing.T) {
	dsn := os.Getenv("MANTIS_TEST_HUB_RELAY_MONGODB_URI")
	if dsn == "" {
		t.Skip("run the isolated MongoDB TLS failover fixture to test its notification relay")
	}
	binary := os.Getenv("MANTIS_TEST_HUB_BINARY")
	if binary == "" {
		t.Fatal("the MongoDB relay fixture requires the Hub CLI")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Scheme != "mongodb" || u.User != nil || u.Path != "/" ||
		u.Query().Get("replicaSet") != "mantis-native" || u.Query().Get("tls") != "true" || u.Query().Get("tlsCAFile") == "" {
		t.Fatal("MongoDB relay requires an isolated TLS fixture with no external credentials")
	}
	hosts := strings.Split(u.Host, ",")
	if len(hosts) != 3 {
		t.Fatal("MongoDB relay fixture requires three member addresses")
	}
	for _, endpoint := range hosts {
		host, port, err := net.SplitHostPort(endpoint)
		if err != nil || host != "127.0.0.1" || port == "" {
			t.Fatal("MongoDB notification relay requires loopback fixture members")
		}
	}
	t.Setenv("MANTIS_MONGODB_URI", dsn)
	t.Setenv("MANTIS_MONGODB_DATABASE", "mantis_test_notification_relay")
	t.Setenv("MANTIS_MONGODB_SCHEMA_MODE", "auto")
	testHubNotificationRelay(t, binary, "mongodb", "", os.Getenv("MANTIS_TEST_HUB_RELAY_MYSQL_DSN"))
}

func TestHubNotificationRelay_ScyllaDBTeam(t *testing.T) {
	if os.Getenv("MANTIS_TEST_HUB_RELAY_SCYLLADB") != "1" {
		t.Skip("run the isolated three-member ScyllaDB notification relay fixture")
	}
	binary := os.Getenv("MANTIS_TEST_HUB_BINARY")
	if binary == "" || !strings.HasPrefix(os.Getenv("MANTIS_SCYLLADB_KEYSPACE"), "mantis_test_team_") ||
		os.Getenv("MANTIS_SCYLLADB_DATACENTER") != "mantis_dc" ||
		os.Getenv("MANTIS_SCYLLADB_TLS_SERVER_NAME") != "mantis-scylla-fixture" ||
		os.Getenv("MANTIS_SCYLLADB_CA_FILE") == "" || os.Getenv("MANTIS_SCYLLADB_DEV_MODE") != "0" {
		t.Fatal("ScyllaDB relay requires the isolated TLS team fixture")
	}
	testHubNotificationRelay(t, binary, "scylladb", "", "")
}

func testHubNotificationRelay(t *testing.T, binary, driver, dsn, mysqlDSN string) {
	t.Helper()
	// given
	ownerToken := "synthetic-hub-owner-token-for-notification-integration"
	tenant := "notification-fixture"
	if mysqlDSN != "" {
		ownerToken += "-mysql"
		tenant = "notification-mysql-fixture"
	}
	const platformToken = "synthetic-platform-notification-token"
	t.Setenv("MANTIS_OWNER_TOKEN", ownerToken)
	t.Setenv("MANTIS_TOKEN", ownerToken)
	t.Setenv("MANTIS_LOOPFORGE_URL", "")
	t.Setenv("MANTIS_HUB_POLICY", "")
	t.Setenv("MANTIS_NOTIFICATION_PLATFORM_TOKEN", platformToken)
	t.Setenv("MANTIS_DB_DRIVER", driver)
	t.Setenv("MANTIS_POSTGRES_DSN", dsn)
	t.Setenv("MANTIS_POSTGRES_SCHEMA_MODE", "auto")
	t.Setenv("MANTIS_TENANT_ID", tenant)
	dir := t.TempDir()
	t.Setenv("MANTIS_CONTENT_KEY_FILE", "")
	t.Setenv("MANTIS_GRAPH_BLOB_DIR", "")
	checklist := filepath.Join(dir, "tasks.md")
	if err := os.WriteFile(checklist, []byte("- [ ] 1.1 private task fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}

	timeout := 45 * time.Second
	if driver == "scylladb" {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	databaseFlags := []string{"-driver", driver}
	if driver == "sqlite" {
		databaseFlags = append(databaseFlags, "-db", filepath.Join(dir, "hub.sqlite"))
	} else {
		keyFile := filepath.Join(dir, "content.key")
		if driver == "mongodb" || driver == "scylladb" {
			// Native stores require a pre-provisioned shared content keyring.
			var secret [32]byte
			rand.Read(secret[:])
			config := fmt.Sprintf(`{"active":"relay-fixture","keys":{"relay-fixture":%q}}`, base64.StdEncoding.EncodeToString(secret[:]))
			if err := os.WriteFile(keyFile, []byte(config), 0600); err != nil {
				t.Fatal(err)
			}
		}
		t.Setenv("MANTIS_CONTENT_KEY_FILE", keyFile)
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
	if driver == "scylladb" {
		var topology struct {
			Members             int  `json:"reported_members"`
			Racks               int  `json:"reported_racks"`
			ReplicationFactor   int  `json:"replication_factor"`
			TLSVerified         bool `json:"tls_verified"`
			SchemaAgreement     bool `json:"schema_agreement"`
			ReplicationVerified bool `json:"keyspace_replication_verified"`
		}
		probe := exec.CommandContext(ctx, binary, "db-probe", "-driver", driver)
		output, err := probe.Output()
		if err != nil {
			t.Fatalf("probe ScyllaDB relay topology: %v", err)
		}
		if err := json.Unmarshal(output, &topology); err != nil {
			t.Fatalf("decode ScyllaDB relay topology: %v", err)
		}
		if topology.Members != 3 || topology.Racks != 3 || topology.ReplicationFactor != 3 ||
			!topology.TLSVerified || !topology.SchemaAgreement || !topology.ReplicationVerified {
			t.Fatalf("relay requires three TLS members in separate racks with verified RF3: %+v", topology)
		}
		t.Log("ScyllaDB probe verified three members, three racks, TLS, schema agreement and RF3")
	}
	startHub := func() (string, func()) {
		t.Helper()
		serverCtx, stop := context.WithCancel(ctx)
		server := exec.CommandContext(serverCtx, binary, append([]string{"serve", "-listen", "127.0.0.1:0", "-print-address"}, databaseFlags...)...)
		var startupLog bytes.Buffer
		server.Stderr = &startupLog
		stdout, err := server.StdoutPipe()
		if err != nil {
			stop()
			t.Fatal(err)
		}
		if err := server.Start(); err != nil {
			stop()
			t.Fatal(err)
		}
		closeHub := sync.OnceFunc(func() {
			stop()
			_ = server.Wait()
		})
		t.Cleanup(closeHub)
		scanner := bufio.NewScanner(stdout)
		if !scanner.Scan() {
			closeHub()
			t.Fatalf("Hub did not report its bound address:\n%s", startupLog.String())
		}
		return "http://" + scanner.Text(), closeHub
	}
	hubURL, closeHub := startHub()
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
	var reader struct{ Token string }
	post(ownerToken, "/agents", map[string]string{"project": "demo", "name": "receipt verifier", "scope": "read"}, &reader)
	var claim struct {
		ID              string `json:"id"`
		ClaimToken      string `json:"claim_token"`
		LeaseGeneration int64  `json:"lease_generation"`
	}
	post(agent.Token, "/tasks/next", map[string]string{"project": "demo", "request_id": "relay-claim"}, &claim)
	post(agent.Token, "/tasks/handoff", map[string]any{"project": "demo", "task_id": claim.ID, "claim_token": claim.ClaimToken,
		"lease_generation": claim.LeaseGeneration, "to_status": "review", "note": "private handoff fixture", "request_id": "relay-demo"}, nil)

	store, peer, primaryHandler, peerHandler := hubRelayPlatformFixture(t, mysqlDSN)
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
	var requests, recoveryReads atomic.Int32
	var eventCursor atomic.Int64
	firstCommitted := make(chan struct{})
	releaseFirstReceipt := make(chan struct{})
	var release sync.Once
	unblock := func() { release.Do(func() { close(releaseFirstReceipt) }) }
	defer unblock()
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
		} else if r.Method == http.MethodGet {
			recoveryReads.Add(1)
		}
		capture := httptest.NewRecorder()
		handler := peerHandler
		if submitted == 1 {
			handler = primaryHandler
		}
		if submitted == 2 {
			// The fixture will edit the encoded receipt below.
			r.Header.Del("Accept-Encoding")
		}
		handler.ServeHTTP(capture, r)
		if submitted == 1 && capture.Code == http.StatusOK {
			// Replace the upstream reply only after the real queue committed.
			close(firstCommitted)
			<-releaseFirstReceipt
			http.Error(w, "upstream response lost", http.StatusRequestTimeout)
			return
		}
		if submitted == 2 && capture.Code == http.StatusOK {
			var receipt map[string]any
			if err := json.Unmarshal(capture.Body.Bytes(), &receipt); err != nil || receipt["eventType"] != "hub_review_requested" {
				t.Errorf("unexpected platform receipt: %v (%v)", receipt, err)
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			receipt["eventType"] = "hub_lease_expired"
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(receipt)
			return
		}
		if submitted == 3 && capture.Code == http.StatusOK {
			// The delivery exists, but the relay receives an unknown outcome.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "COMMIT_UNKNOWN"})
			return
		}
		if submitted == 4 && capture.Code == http.StatusOK {
			// Lose a later read of the same committed reply at the transport layer.
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
			t.Error(err)
		}
		if submitted == 5 && capture.Code == http.StatusOK {
			// The gateway acknowledges HTTP without returning the archived receipt.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
			return
		}
		for key, values := range capture.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(capture.Code)
		_, _ = w.Write(capture.Body.Bytes())
	}))
	t.Cleanup(destination.Close)
	state := filepath.Join(dir, "relay.json")
	relay := []string{"notification-relay", "-url", hubURL, "-platform-url", destination.URL, "-source", "fixture-hub",
		"-project", "demo", "-platform-project", project.ID, "-bot", bot.ID, "-after", "0",
		"-state", state, "-watch", "0"}

	// when
	first := make(chan error, 1)
	go func() { first <- runCLI(relay...) }()
	select {
	case <-firstCommitted:
	case err := <-first:
		t.Fatalf("first relay exited before the platform committed: %v", err)
	case <-ctx.Done():
		t.Fatal("first relay did not reach the platform")
	}
	output, competingErr := exec.CommandContext(ctx, binary, relay...).CombinedOutput()
	unblock()
	if err := <-first; err != nil {
		t.Fatalf("the relay could not recover the original receipt after HTTP 408: %v", err)
	}
	if competingErr == nil || !bytes.Contains(output, []byte("notification checkpoint is in use by another relay")) {
		t.Fatalf("another relay process was not rejected before posting: %v (%s)", competingErr, output)
	}
	if requests.Load() != 1 || recoveryReads.Load() != 1 {
		t.Fatalf("expected one POST and one read-only lookup, got %d POST and %d GET", requests.Load(), recoveryReads.Load())
	}
	t.Log("Platform commit followed by HTTP 408 recovered with one POST and one read-only receipt lookup")
	if driver == "scylladb" || driver == "mongodb" {
		closeHub()
		restartedURL, _ := startHub()
		relay[2] = restartedURL
		t.Log("Restarted the source Hub after the committed platform response was lost")
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 1 || recoveryReads.Load() != 1 {
		t.Fatal("a successful recovery did not persist the checkpoint")
	}
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(relay...); err == nil {
		t.Fatal("the relay accepted a receipt for a different event type with the original delivery ID")
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Fatalf("the relay persisted a checkpoint for a mismatched receipt: %v", err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatalf("the relay could not recover the receipt after the connection closed: %v", err)
	}
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}

	// then
	if requests.Load() != 4 || recoveryReads.Load() != 3 {
		t.Fatalf("expected three read-only reconciliations and no request after checkpoint, got %d posts and %d gets", requests.Load(), recoveryReads.Load())
	}
	var sentText string
	channel := &stubPushChannel{stubChannel: stubChannel{botinteraction.ChannelDingTalk},
		results: []botinteraction.SendResult{{Outcome: botinteraction.Delivered, PlatformMessageID: messageID}},
		onPush:  func(msg botinteraction.OutboundMessage) { sentText = msg.Text }}
	service := notification.New(store)
	service.Interactions.RegisterChannel(channel)
	receipts, err := peer.NotificationDeliveries(project.ID)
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
	type verifiedNotice struct {
		Cursor  int64        `json:"cursor"`
		TaskID  string       `json:"task_id"`
		Kind    string       `json:"hub_event_kind"`
		Status  string       `json:"hub_event_status"`
		Receipt auditReceipt `json:"receipt"`
	}
	verifyReceipt := func() ([]byte, error) {
		t.Helper()
		args := append(append([]string(nil), lookup...), "-url", relay[2], "-state", state, "-verify-provider-receipt")
		command := exec.CommandContext(ctx, binary, args...)
		command.Env = append(os.Environ(), "MANTIS_TOKEN="+reader.Token)
		return command.CombinedOutput()
	}
	checkpointBefore, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := verifyReceipt(); err == nil || !bytes.Contains(data, []byte("no complete provider receipt")) {
		t.Fatalf("pending delivery satisfied provider verification: %s (%v)", data, err)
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
	service = notification.New(peer)
	service.Interactions.RegisterChannel(channel)
	if processed, err := service.ProcessOne(ctx); !processed || err != nil {
		t.Fatalf("process: %v (%v)", processed, err)
	}
	receipts, err = peer.NotificationDeliveries(project.ID)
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
	data, err := verifyReceipt()
	var verified verifiedNotice
	if err != nil || json.Unmarshal(data, &verified) != nil || verified.Cursor != eventCursor.Load() ||
		verified.TaskID != claim.ID || verified.Kind != "task_handoff" || verified.Status != "review" ||
		verified.Receipt.ID != sent.ID || verified.Receipt.EventType != sent.EventType ||
		verified.Receipt.PlatformMessageID != messageID || verified.Receipt.SentAt == nil ||
		!verified.Receipt.SentAt.Equal(*sent.SentAt) || bytes.Contains(data, []byte(recipient)) ||
		bytes.Contains(data, []byte("private handoff")) || bytes.Contains(data, []byte(reader.Token)) ||
		bytes.Contains(data, []byte(`"actor"`)) {
		t.Fatalf("provider verification did not match the original review event and safe receipt: %s (%v)", data, err)
	}
	if _, err := store.PurgeBotNotifications(ctx, now.Add(3*time.Hour), repo.BotRetentionPolicy{Body: time.Hour, Record: 2 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	archived := readReceipt()
	if !archived.Archived || archived.PlatformMessageID != "" || archived.Status != sent.Status ||
		archived.SentAt == nil || !archived.SentAt.Equal(*sent.SentAt) || archived.ReceiptSource != sent.ReceiptSource {
		t.Fatalf("retention did not preserve a redacted delivery receipt: %+v", archived)
	}
	if data, err := verifyReceipt(); err == nil || !bytes.Contains(data, []byte("no complete provider receipt")) {
		t.Fatalf("archived delivery satisfied provider verification: %s (%v)", data, err)
	}
	if checkpointAfter, err := os.ReadFile(state); err != nil || !bytes.Equal(checkpointBefore, checkpointAfter) {
		t.Fatalf("verification changed the relay checkpoint: %v", err)
	}
	t.Log("Provider verification matched the original review event and rejected pending and archived receipts without sending")
	if processed, err := service.ProcessOne(ctx); processed || err != nil || requests.Load() != 4 {
		t.Fatalf("read-only audit created outbound work: processed=%t, posts=%d, err=%v", processed, requests.Load(), err)
	}
	t.Setenv("MANTIS_TOKEN", ownerToken)
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	beforeArchiveLookup := recoveryReads.Load()
	if err := runCLI(relay...); err != nil {
		t.Fatal(err)
	}
	if recoveryReads.Load() != beforeArchiveLookup+1 {
		t.Fatal("an empty HTTP 200 after archive did not recover the original receipt by GET")
	}
	if processed, err := service.ProcessOne(ctx); processed || err != nil || requests.Load() != 5 {
		t.Fatalf("replay after restoring the initial cursor created outbound work: processed=%t, posts=%d, err=%v", processed, requests.Load(), err)
	}
	if replay := readReceipt(); !replay.Archived || replay.ID != archived.ID || replay.Status != archived.Status {
		t.Fatalf("replay from an old cursor changed the archived receipt: %+v", replay)
	}
	if len(channel.targets) != 1 || channel.targets[0] != recipient ||
		!strings.Contains(sentText, "1 项任务待审核") || strings.Contains(sentText, "private") {
		t.Fatalf("unexpected controlled provider delivery: %q %s", channel.targets, sentText)
	}
	t.Logf("cursor %d: same delivery read as pending, sent with controlled DingTalk message ID, and archived; one push",
		eventCursor.Load())
}

// The second server opens its own database pool on the team deployment path.
func hubRelayPlatformFixture(t *testing.T, dsn string) (primary, peer *repo.Store, primaryHandler, peerHandler http.Handler) {
	t.Helper()
	if dsn == "" {
		store, handler := dispatchTestPlatform(t)
		return store, store, handler("notification-relay-primary"), handler("notification-relay-peer")
	}

	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.Net != "tcp" || !strings.HasPrefix(config.Addr, "127.0.0.1:") ||
		config.DBName != "mantis_test_notification_relay" {
		t.Fatal("MySQL relay fixture requires an isolated loopback mantis_test_notification_relay database")
	}
	raw, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("open MySQL fixture connection")
	}
	t.Cleanup(func() { _ = raw.Close() })
	var version string
	var tables int
	if err := raw.QueryRowContext(t.Context(), `SELECT VERSION(),
		(SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())`).Scan(&version, &tables); err != nil ||
		tables != 0 || !strings.HasPrefix(version, "8.4.") {
		t.Fatalf("expected empty MySQL 8.4 fixture, version %q, tables %d", version, tables)
	}
	t.Logf("execution database MySQL %s", version)

	keyring, err := credcrypt.Parse("test:" + base64.StdEncoding.EncodeToString([]byte("agentflow-test-credential-key-32")))
	if err != nil {
		t.Fatal(err)
	}
	open := func() *repo.Store {
		t.Helper()
		store, err := repo.Open(dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		store.SetCredentialKeyring(keyring)
		return store
	}
	primary, peer = open(), open()
	const ownerID = 1
	if err := primary.PutUser(domain.User{ID: ownerID, LoginName: "relay-fixture-owner"}); err != nil {
		t.Fatal(err)
	}
	if err := primary.PutProject(domain.Project{ID: "platform", Key: "RELAY", Name: "Notification relay fixture", OwnerID: ownerID}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	handler := func(store *repo.Store, instance string) http.Handler {
		eng := engine.New(store, runtime.NewManager(t.TempDir()))
		eng.ConfigureExecution(instance, instance, 30*time.Second, false)
		return New(store, eng, tracker.NewService(), "", "")
	}
	return primary, peer, handler(primary, "notification-relay-primary"), handler(peer, "notification-relay-peer")
}
