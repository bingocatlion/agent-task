// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"github.com/gorilla/websocket"
	dingtalkpayload "github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
)

func TestMongoFixedExecutionDeliversWorkflowNotificationsAndWritesBackHub(t *testing.T) {
	testMongoFixedExecutionNotificationCycle(t, mongoNotificationScenario{verifyDelivery: true})
}

func TestMongoFixedExecutionBindsDingTalkAndDeliversWorkflow(t *testing.T) {
	testMongoFixedExecutionNotificationCycle(t, mongoNotificationScenario{bindThroughStream: true, verifyDelivery: true})
}

func TestMongoFixedExecutionDingTalkBindingHTTP(t *testing.T) {
	testMongoFixedExecutionNotificationCycle(t, mongoNotificationScenario{bindThroughStream: true})
}

type mongoNotificationScenario struct {
	bindThroughStream bool
	verifyDelivery    bool
}

func testMongoFixedExecutionNotificationCycle(t *testing.T, scenario mongoNotificationScenario) {
	t.Helper()
	runnerBin, hubBin := os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if scenario.verifyDelivery && (runnerBin == "" || hubBin == "") {
		t.Skip("provide MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	ctx, db := newHTTPMongoExecutionFixture(t)
	keys, err := credcrypt.Parse("fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	if err != nil {
		t.Fatal(err)
	}
	stores, audit, err := executionmongo.OpenExecutionStores(ctx, db, keys)
	if err != nil || audit.Version < 15 {
		t.Fatalf("open notification catalog: %v", err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := engine.NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets,
		engine.ExecutionConfiguration{
			Projects: stores.Projects, Accounts: stores.Accounts, Issues: stores.Issues, Repositories: stores.Repositories,
			ProjectCredentials: stores.ProjectCredentials, Runners: stores.Runners,
		}, engine.ExecutionRuntimeStores{
			Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs, Artifacts: stores.Runs, Timeline: stores.Runs,
		})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_BOT_WORKERS_ENABLED", "true")
	t.Setenv("AGENTFLOW_PUBLIC_URL", "https://mantis.example.invalid")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "mongo-notification-e2e-signing-fixture")
	provider, channels := startDingTalkExecutionFixture(t, scenario.bindThroughStream)
	workCtx, stopWork := context.WithCancel(ctx)
	storage := ExecutionHTTPStorage{
		Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens,
		Workflows: stores.Workflows, Issues: stores.Issues, Repositories: stores.Repositories, ProjectCredentials: stores.ProjectCredentials,
		Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs, GitHTTPS: stores.GitHTTPS,
		Notifications: stores.Notifications, NotificationChannels: channels,
	}
	if scenario.bindThroughStream {
		trial, err := notification.NewExecutionTrialService(stores.Notifications, channels)
		if err != nil {
			stopWork()
			t.Fatal(err)
		}
		storage.NotificationBindings, storage.NotificationTrial = stores.Notifications, trial
	}
	router, bg, err := NewFixedExecutionServer(workCtx, engine, storage)
	if err != nil {
		stopWork()
		t.Fatal(err)
	}
	server := httptest.NewServer(router)
	if scenario.verifyDelivery {
		engine.ConfigureExecution("notification-e2e-execution", "notification-e2e-host", time.Minute, true)
		engine.StartInstanceHeartbeat(workCtx)
		engine.StartClaimLoop(workCtx)
	}
	var workers sync.WaitGroup
	t.Cleanup(func() {
		stopWork()
		bg.Stop()
		workers.Wait()
		server.Close()
		if !scenario.verifyDelivery {
			return
		}
		drain, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := engine.Drain(drain); err != nil {
			t.Error(err)
		}
	})
	for range 2 {
		if scenario.verifyDelivery {
			sender, err := notification.NewExecutionWorker(stores.Notifications, channels)
			if err != nil {
				t.Fatal(err)
			}
			workers.Go(func() { sender.Run(workCtx) })
		}
		if scenario.bindThroughStream {
			receiver, err := notification.NewExecutionReceiver(stores.Notifications, channels)
			if err != nil {
				t.Fatal(err)
			}
			workers.Go(func() { receiver.Run(workCtx) })
		}
	}

	call := mongoExecutionHTTPCall(t, ctx)
	request := func(method, path string, body any, session *http.Cookie, want int, output any) *http.Cookie {
		t.Helper()
		return call(server.URL, method, path, body, session, want, output)
	}
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var outcome struct{ User domain.User }
		cookie := request(http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": "notification-e2e-fixture-password"},
			nil, http.StatusOK, &outcome)
		if cookie == nil || outcome.User.ID <= 0 {
			t.Fatal("fixture did not receive a signed account session")
		}
		return cookie, outcome.User.ID
	}
	owner, ownerID := register("startup-owner")
	reviewer, reviewerID := register("startup-reviewer")
	viewer, viewerID := register("startup-viewer")
	outsider, _ := register("outside-notifications")
	const projectID, workflowID, sandboxID = "notify-project", "notify-workflow", "notify-native"
	projectPath := "?projectId=" + projectID
	request(http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Notification project", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	var capabilities struct{ NotificationsEnabled bool }
	request(http.MethodGet, "/api/capabilities", nil, viewer, http.StatusOK, &capabilities)
	if !capabilities.NotificationsEnabled {
		t.Fatal("the fixed server does not expose its notification capability")
	}
	botInput := map[string]any{"projectId": projectID, "name": "Fixture DingTalk", "channel": domain.BotChannelDingTalk,
		"botId": dingExecutionFixtureApp, "secret": dingExecutionFixtureSecret, "tenantKey": "fixture-corp", "enabled": true}
	if scenario.bindThroughStream {
		botInput["interactionEnabled"] = true
	}
	request(http.MethodPost, "/api/notification-bots", botInput, viewer, http.StatusForbidden, nil)
	var bot domain.NotificationBot
	request(http.MethodPost, "/api/notification-bots", botInput, owner, http.StatusOK, &bot)
	botPath := "/api/notification-bots/" + bot.ID
	var bindingID string
	if scenario.bindThroughStream {
		bindingID = testDingTalkExecutionBinding(t, ctx, provider, server.URL, botPath, owner, reviewer, viewer, outsider)
		bot, err = stores.Notifications.NotificationBot(bot.ID)
		if err != nil || bot.TenantState != domain.BotTenantLocked {
			t.Fatalf("the Stream event did not confirm the configured enterprise: %v", err)
		}
	} else {
		bot = seedVerifiedDingTalkExecutionRecipient(t, ctx, stores, channels, bot, reviewerID)
	}
	delete(botInput, "secret")
	botInput["targetId"], botInput["configVersion"] = dingExecutionFixtureTarget, bot.ConfigVersion
	var sessions struct{ Sessions []domain.BotChat }
	request(http.MethodGet, botPath+"/sessions", nil, owner, http.StatusOK, &sessions)
	if len(sessions.Sessions) != 1 || sessions.Sessions[0].ID != dingExecutionFixtureTarget || sessions.Sessions[0].VerifiedAt == nil {
		t.Fatal("the management route omitted the verified recipient")
	}
	request(http.MethodPut, botPath, botInput, owner, http.StatusOK, &bot)
	verifyRevocation := func() {
		t.Helper()
		request(http.MethodDelete, "/api/bot-bindings/"+bindingID, nil, owner, http.StatusNotFound, nil)
		request(http.MethodDelete, "/api/bot-bindings/"+bindingID, nil, reviewer, http.StatusNoContent, nil)
		var refreshed []domain.NotificationBot
		request(http.MethodGet, "/api/notification-bots"+projectPath, nil, owner, http.StatusOK, &refreshed)
		if len(refreshed) != 1 || refreshed[0].Target != nil {
			t.Fatal("revoking the bound account left the previous target eligible")
		}
	}
	if !scenario.verifyDelivery {
		verifyRevocation()
		provider.mu.Lock()
		defer provider.mu.Unlock()
		if len(provider.messages) != 1 || !strings.HasPrefix(provider.messages[0], "平台通知试发") {
			t.Fatal("the binding flow did not send exactly one recipient trial")
		}
		return
	}
	request(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Native", ProjectID: projectID, Driver: domain.SandboxDriverNative},
		owner, http.StatusOK, nil)
	flow := domain.WorkflowDefinition{ID: workflowID, Name: "Notification flow", ProjectID: projectID, SandboxProfileID: sandboxID,
		Notifications: []domain.NotificationBinding{{BotID: bot.ID, Scope: "run", Events: []string{"succeeded"}}},
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Runner proof", Type: "script", ScriptLanguage: "shell", Script: "printf 'actual-runner-proof\n'", MaxAttempts: 1},
			{ID: "gate", Name: "Review", Type: "approval"}},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}}}
	request(http.MethodPut, "/api/workflows", flow, viewer, http.StatusForbidden, nil)
	request(http.MethodPut, "/api/workflows", flow, owner, http.StatusOK, nil)
	request(http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)

	var platformToken struct{ Token string }
	request(http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Hub dispatch"}, owner, http.StatusCreated, &platformToken)
	var binding struct{ Code string }
	request(http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	root := t.TempDir()
	statePath := filepath.Join(root, "runner.json")
	process := startMongoFixtureProcess(t, root, "runner", runnerBin, executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding.Code),
		"-server", server.URL, "-name", "notification-runner", "-state", statePath, "-workspace", filepath.Join(root, "runner-work"),
		"-heartbeat", "1s", "-long-poll", "3s", "-auto-update=false")
	var runner struct{ RunnerID string }
	awaitMongoWorkbench(t, ctx, "real notification Runner registration", func() bool {
		process.requireRunning(t)
		state, err := os.ReadFile(statePath)
		return err == nil && json.Unmarshal(state, &runner) == nil && runner.RunnerID != ""
	})
	request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, server.URL, projectID, workflowID, runner.RunnerID, platformToken.Token)
	var dispatch mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub notification dispatch", func() bool {
		dispatch = hub.submit()
		return dispatch.RunID != "" && dispatch.TaskID == hub.taskID && dispatch.Key != ""
	})
	runPath := "/api/runs/" + dispatch.RunID
	historyPath := "/api/notification-deliveries"
	request(http.MethodGet, historyPath+projectPath, nil, outsider, http.StatusForbidden, nil)
	awaitDelivery := func(event, status string) domain.NotificationDelivery {
		t.Helper()
		var found domain.NotificationDelivery
		awaitMongoWorkbench(t, ctx, event+" notification "+status, func() bool {
			var items []domain.NotificationDelivery
			request(http.MethodGet, historyPath+projectPath, nil, viewer, http.StatusOK, &items)
			for _, item := range items {
				if item.RunID == dispatch.RunID && item.EventType == event && item.Status == status {
					found = item
					return true
				}
			}
			return false
		})
		return found
	}
	waiting := awaitDelivery("waiting", "sent")
	var run domain.Run
	request(http.MethodGet, runPath, nil, viewer, http.StatusOK, &run)
	gate, script := run.Nodes["gate"], run.Nodes["proof"]
	if gate == nil || gate.Status != "waiting_approval" || script == nil || !strings.Contains(script.Output, "actual-runner-proof") {
		t.Fatal("notification arrived without the actual Runner and approval gate")
	}
	decision := domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}}
	browserEnabled := os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != ""
	runBrowser := func(script string, extraEnv ...string) {
		t.Helper()
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/"+script)
		browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+server.URL, "MANTIS_TEST_EXECUTION_RUN="+dispatch.RunID,
			"MANTIS_TEST_EXECUTION_PROJECT="+projectID, "MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value)
		browser.Env = append(browser.Env, extraEnv...)
		if output, err := browser.CombinedOutput(); err != nil {
			t.Fatalf("MUI notification workflow and history: %v\n%s", err, output)
		} else {
			t.Logf("packaged Chromium notification receipt %s", strings.TrimSpace(string(output)))
		}
	}
	if browserEnabled {
		runBrowser("mongodb-execution-approval.mjs", "MANTIS_TEST_EXECUTION_REVIEWER="+reviewer.Value, "MANTIS_TEST_EXECUTION_SKIP_REPLAY=1")
	} else {
		request(http.MethodPost, runPath+"/approve", decision, reviewer, http.StatusOK, nil)
	}
	terminal := awaitDelivery("succeeded", "send_unknown")
	unknownAction := fmt.Sprintf("%s&expectedGeneration=%d&requestId=terminal-action", projectPath, terminal.DeliveryGeneration)
	request(http.MethodPost, historyPath+"/"+terminal.ID+"/retry"+unknownAction, nil, owner, http.StatusConflict, nil)
	request(http.MethodPost, historyPath+"/"+terminal.ID+"/confirm"+unknownAction, nil, viewer, http.StatusForbidden, nil)
	request(http.MethodPost, historyPath+"/"+terminal.ID+"/confirm"+unknownAction, nil, owner, http.StatusOK, nil)
	request(http.MethodPost, historyPath+"/"+terminal.ID+"/confirm"+unknownAction, nil, owner, http.StatusOK, nil)
	confirmed := awaitDelivery("succeeded", "sent")
	if confirmed.ID != terminal.ID || confirmed.ConfirmedBy != ownerID || confirmed.ConfirmedAt == nil {
		t.Fatal("manual confirmation did not settle the original delivery and actor")
	}
	hub.verifyReviewedChecklist(dispatch.RunID, dispatch.Key)
	stored, err := stores.Notifications.ExecutionDelivery(ctx, projectID, waiting.ID)
	if err != nil || stored.PlatformMessageID != "fixture-waiting-receipt" || waiting.Attempts != 1 || terminal.Attempts != 1 {
		t.Fatalf("missing receipt or duplicate attempt: %v", err)
	}
	provider.assertRequests(t, dispatch.RunID)
	if browserEnabled {
		runBrowser("mongodb-execution-notifications.mjs",
			"MANTIS_TEST_EXECUTION_OWNER="+owner.Value, "MANTIS_TEST_EXECUTION_WORKFLOW="+workflowID)
	}
	if scenario.bindThroughStream {
		verifyRevocation()
	}
}

func seedVerifiedDingTalkExecutionRecipient(t *testing.T, ctx context.Context, stores *executionmongo.ExecutionStores,
	channels *botinteraction.ExecutionChannels, bot domain.NotificationBot, userID int64,
) domain.NotificationBot {
	t.Helper()
	if state, err := stores.Notifications.RecordBotTenantCandidate(bot.ID, "fixture-corp", "fixture-event", bot.CredentialVersion); err != nil || state != domain.BotTenantLocked {
		t.Fatalf("trusted enterprise event: %q %v", state, err)
	}
	bot, err := stores.Notifications.NotificationBot(bot.ID)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := stores.Notifications.RecordNotificationRecipient(ctx, bot, domain.BotUserBinding{
		ID: "trusted-recipient-fixture", ConfigID: bot.ID, BotID: bot.IdentityScope(), Channel: bot.ChannelKind(),
		SenderID: dingExecutionFixtureTarget, SenderName: "Fixture member", UserID: userID, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	trialStarted := time.Now().UTC()
	trial := channels.Push(ctx, bot, botinteraction.Credential{Secret: dingExecutionFixtureSecret}, botinteraction.OutboundMessage{
		ChatID: dingExecutionFixtureTarget, ChatType: "single", Text: dingExecutionFixtureTrial,
	})
	trialSent := time.Now().UTC()
	if trial.Outcome != botinteraction.Delivered {
		t.Fatalf("fixture received no acknowledged provider trial: %+v", trial)
	}
	if err := stores.Notifications.RecordVerifiedNotificationTrial(ctx, bot, revision, domain.NotificationDelivery{
		ID: "verified-trial-fixture", ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "test", TargetType: "single",
		TargetID: dingExecutionFixtureTarget, Status: "sent", PlatformMessageID: trial.PlatformMessageID, SendKey: "fixture-trial-key",
		SendStartedAtUS: trialStarted.UnixMicro(), DeliveryGeneration: 1, SentAt: &trialSent,
	}); err != nil {
		t.Fatal(err)
	}
	return bot
}

const (
	dingExecutionFixtureApp    = "fixture-ding-app"
	dingExecutionFixtureSecret = "fixture-ding-secret"
	dingExecutionFixtureTarget = "fixture-ding-recipient"
	dingExecutionFixtureTrial  = "fixture-delivery-trial"
)

type dingExecutionFixture struct {
	mu            sync.Mutex
	messages      []string
	oauthHits     int
	streams       chan *dingExecutionStream
	replies       chan string
	streamsOpened int
}

type dingFixtureTransport struct{ fixture *httptest.Server }

func (transport dingFixtureTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != "https" || request.URL.Host != "api.dingtalk.com" {
		return nil, fmt.Errorf("unexpected provider during DingTalk fixture: %s", request.URL.Host)
	}
	next := request.Clone(request.Context())
	next.URL.Scheme, next.URL.Host = "https", transport.fixture.Listener.Addr().String()
	return transport.fixture.Client().Transport.RoundTrip(next)
}

func startDingTalkExecutionFixture(t *testing.T, streamEnabled bool) (*dingExecutionFixture, *botinteraction.ExecutionChannels) {
	t.Helper()
	fixture := &dingExecutionFixture{streams: make(chan *dingExecutionStream, 4), replies: make(chan string, 32)}
	var server *httptest.Server
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if streamEnabled && request.URL.Path == "/stream" {
			fixture.openStream(w, request)
			return
		}
		var input struct {
			AppKey        string                              `json:"appKey"`
			AppSecret     string                              `json:"appSecret"`
			ClientID      string                              `json:"clientId"`
			ClientSecret  string                              `json:"clientSecret"`
			Subscriptions []dingtalkpayload.SubscriptionModel `json:"subscriptions"`
			RobotCode     string                              `json:"robotCode"`
			UserIDs       []string                            `json:"userIds"`
			MsgParam      string                              `json:"msgParam"`
		}
		if request.Method != http.MethodPost || json.NewDecoder(io.LimitReader(request.Body, 64<<10)).Decode(&input) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		switch request.URL.Path {
		case "/v1.0/oauth2/accessToken":
			if input.AppKey != dingExecutionFixtureApp || input.AppSecret != dingExecutionFixtureSecret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fixture.oauthHits++
			_, _ = io.WriteString(w, `{"accessToken":"fixture-ding-access-token","expireIn":7200}`)
		case "/v1.0/gateway/connections/open":
			if !streamEnabled || input.ClientID != dingExecutionFixtureApp || input.ClientSecret != dingExecutionFixtureSecret ||
				len(input.Subscriptions) != 3 || !hasDingTalkMessageSubscription(input.Subscriptions) {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(dingtalkpayload.ConnectionEndpointResponse{
				Endpoint: "wss" + strings.TrimPrefix(server.URL, "https") + "/stream", Ticket: "binding-fixture-stream-ticket",
			})
		case "/v1.0/robot/oToMessages/batchSend":
			var params struct{ Content string }
			if input.RobotCode != dingExecutionFixtureApp || len(input.UserIDs) != 1 ||
				input.UserIDs[0] != dingExecutionFixtureTarget && (!streamEnabled || input.UserIDs[0] != dingExecutionOtherSender) ||
				request.Header.Get("X-Acs-Dingtalk-Access-Token") != "fixture-ding-access-token" || json.Unmarshal([]byte(input.MsgParam), &params) != nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if streamEnabled && !strings.Contains(params.Content, "mantis.example.invalid/execution/") && !strings.HasPrefix(params.Content, "平台通知试发") {
				fixture.replies <- params.Content
				_, _ = io.WriteString(w, `{"processQueryKey":"fixture-binding-reply"}`)
				return
			}
			fixture.messages = append(fixture.messages, params.Content)
			switch len(fixture.messages) {
			case 1:
				_, _ = io.WriteString(w, `{"processQueryKey":"fixture-trial-receipt"}`)
			case 2:
				_, _ = io.WriteString(w, `{"processQueryKey":"fixture-waiting-receipt"}`)
			default:
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, `{"code":"fixture_ambiguous"}`)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	transport := &http.Client{Transport: dingFixtureTransport{fixture: server}}
	dialer := &websocket.Dialer{TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	return fixture, botinteraction.NewExecutionChannelsWithStreamClient(transport, dialer)
}

func (f *dingExecutionFixture) assertRequests(t *testing.T, runID string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.oauthHits < 1 || len(f.messages) != 3 ||
		(f.messages[0] != dingExecutionFixtureTrial && !strings.HasPrefix(f.messages[0], "平台通知试发")) ||
		!strings.Contains(f.messages[1], runID) || !strings.Contains(f.messages[2], runID) {
		t.Fatalf("expected an acknowledged trial, one waiting push and one completion push, got oauth=%d messages=%v", f.oauthHits, f.messages)
	}
	t.Logf("DingTalk adapter delivered a waiting receipt and quarantined an ambiguous completion for run %s", runID)
}
