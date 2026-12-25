// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/config"
	"agentflow/internal/credcrypt"
	"agentflow/internal/engine"
	"agentflow/internal/httpapi"
	"agentflow/internal/notification"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"github.com/gin-gonic/gin"
)

const (
	mongoRuntimeJournalEnv       = "MANTIS_EXECUTION_MONGODB_RUNTIME_JOURNAL_DATABASE"
	mongoRuntimeCandidateEnv     = "MANTIS_EXECUTION_MONGODB_RUNTIME_CANDIDATE_SHA256"
	mongoRuntimeAuthorizationEnv = "MANTIS_EXECUTION_MONGODB_RUNTIME_AUTHORIZATION_SHA256"
	mongoHandoffRuntimeURIEnv    = "MANTIS_EXECUTION_MONGODB_HANDOFF_RUNTIME_URI"
)

func (db executionDatabase) openMongoEngine(manager *runtime.Manager, keys *credcrypt.Keyring, role string) (*engine.Engine, *executionmongo.ExecutionStores, func(), error) {
	uri, setting := db.mongoURI, "MANTIS_EXECUTION_MONGODB_URI"
	handoffURI := strings.TrimSpace(os.Getenv(mongoHandoffRuntimeURIEnv))
	intent := executionmongo.MySQLMongoRuntimeIntent{
		JournalDatabase:         strings.TrimSpace(os.Getenv(mongoRuntimeJournalEnv)),
		CandidateIdentitySHA256: strings.TrimSpace(os.Getenv(mongoRuntimeCandidateEnv)),
		AuthorizationSHA256:     strings.TrimSpace(os.Getenv(mongoRuntimeAuthorizationEnv)),
	}
	var candidate []executionmongo.MySQLMongoRuntimeIntent
	if handoffURI != "" || intent != (executionmongo.MySQLMongoRuntimeIntent{}) {
		if role != "worker" || uri != "" || handoffURI == "" {
			return nil, nil, nil, errors.New("bounded MongoDB handoff runtime requires -role worker and the dedicated handoff runtime URI")
		}
		if err := intent.Validate(); err != nil {
			return nil, nil, nil, err
		}
		uri, setting = handoffURI, mongoHandoffRuntimeURIEnv
		candidate = append(candidate, intent)
	}
	selected, closeConnection, err := db.connectMongoExecution(uri, setting, "startup", "mantis-execution")
	if err != nil {
		return nil, nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	stores, audit, err := executionmongo.OpenExecutionStores(ctx, selected, keys, candidate...)
	if err != nil {
		closeConnection()
		return nil, nil, nil, sanitizeMySQLMongoCLIError("MongoDB startup", err)
	}
	// User-owned runners acquire slots from their persisted project grants.
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		closeConnection()
		return nil, nil, nil, err
	}
	worker, err := engine.NewFixedRunnerRuntime(manager, stores.Workflows, stores.Assets, engine.ExecutionConfiguration{
		Projects: stores.Projects, Accounts: stores.Accounts, Repositories: stores.Repositories, Issues: stores.Issues,
		ProjectCredentials: stores.ProjectCredentials, Runners: stores.Runners,
	}, engine.ExecutionRuntimeStores{
		Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs, Artifacts: stores.Runs, Timeline: stores.Runs,
	})
	if err != nil {
		closeConnection()
		return nil, nil, nil, err
	}
	log.Printf("storage driver=mongodb database=%s role=%s schema_version=%d mode=fixed-runner", selected.Name(), role, audit.Version)
	return worker, stores, closeConnection, nil
}

func fixedExecutionServerTLS(certPath, keyPath string) (*tls.Config, error) {
	if certPath == "" && keyPath == "" {
		return nil, nil
	}
	if certPath == "" || keyPath == "" {
		return nil, errors.New("provide both -tls-cert and -tls-key")
	}
	certificate, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	return &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}, nil
}

func mongoExecutionEndpoints(endpoints config.Endpoints, address string, secure bool) config.Endpoints {
	endpoints.ListenAddr = address
	actual := config.LoopbackURL(address)
	if secure {
		actual = strings.Replace(actual, "http://", "https://", 1)
	}
	if endpoints.Role != "worker" && strings.TrimSpace(os.Getenv("AGENTFLOW_API_URL")) == "" {
		endpoints.APIBase = actual
	}
	endpoints.ControlURL = ""
	if endpoints.Role != "api" && endpoints.ControlToken != "" {
		endpoints.ControlURL = executionSetting("", "AGENTFLOW_CONTROL_URL", actual)
	}
	return endpoints
}

func setupMongoExecutionHTTP(ctx context.Context, e *engine.Engine, stores *executionmongo.ExecutionStores, endpoints config.Endpoints,
	tlsConfig *tls.Config, executes bool, basicUser, basicPass string) (*http.Server, *httpapi.Background, func(), error) {
	controlURL := endpoints.ControlURL
	if !executes {
		controlURL = ""
	}
	e.ConfigureControl(engine.ControlConfig{Role: endpoints.Role, Token: endpoints.ControlToken, URL: controlURL,
		FallbackURL: endpoints.WorkerFallbackURL, APIURL: endpoints.APIBase})
	srv := &http.Server{Addr: endpoints.ListenAddr, ReadHeaderTimeout: 10 * time.Second, TLSConfig: tlsConfig}
	channels := botinteraction.NewExecutionChannels()
	var notificationWorker *notification.ExecutionWorker
	var notificationReceiver *notification.ExecutionReceiver
	if executes && notification.BotWorkersEnabled() {
		var err error
		notificationWorker, err = notification.NewExecutionWorker(stores.Notifications, channels)
		if err != nil {
			return nil, nil, nil, err
		}
		notificationReceiver, err = notification.NewExecutionReceiver(stores.Notifications, channels)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	var background *httpapi.Background
	storage := httpapi.ExecutionHTTPStorage{
		Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens,
		Workflows: stores.Workflows, Issues: stores.Issues, IssueCalendar: stores.Runs, Repositories: stores.Repositories,
		BusinessDomains:    stores.BusinessDomains,
		ProjectSchedules:   stores.ProjectSchedules,
		ProjectCredentials: stores.ProjectCredentials, Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs,
		GitHTTPS: stores.GitHTTPS, BasicUser: basicUser, BasicPass: basicPass,
		RunnerWorkspacePeerURL: strings.TrimSpace(os.Getenv("AGENTFLOW_RUNNER_WORKSPACE_PEER_URL")),
		Notifications:          stores.Notifications, NotificationChannels: channels, NotificationBindings: stores.Notifications,
	}
	if stores.Insights != nil {
		storage.InsightSources = stores.Insights
		storage.InsightIntake = stores.Insights
		storage.BusinessReports = stores.Deliveries
	}
	if endpoints.Role == "worker" {
		srv.Handler = workerHandler(e)
	} else {
		trial, err := notification.NewExecutionTrialService(stores.Notifications, channels)
		if err != nil {
			return nil, nil, nil, err
		}
		gin.SetMode(gin.ReleaseMode)
		storage.NotificationTrial = trial
		router, bg, err := httpapi.NewFixedExecutionServer(ctx, e, storage)
		if err != nil {
			return nil, nil, nil, err
		}
		background = bg
		srv.Handler = router
		if controlURL != "" {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /internal/runs/{id}/interrupt", e.HandleRunInterrupt)
			mux.HandleFunc("POST /internal/runs/promote", e.HandleQueuedRunPromotion)
			mux.Handle("/", router)
			srv.Handler = mux
		}
	}
	e.StartInstanceHeartbeat(ctx)
	stopWorkers := func() {}
	if executes {
		workerCtx, cancel := context.WithCancel(ctx)
		var workers sync.WaitGroup
		workers.Go(func() { stores.Runs.ReconcileIssueTaskProgress(workerCtx) })
		if stores.Deliveries != nil && stores.GitHTTPS != nil && strings.TrimSpace(os.Getenv(mongoHandoffRuntimeURIEnv)) == "" {
			workers.Go(func() { tracker.NewService().RunFixedMRPoll(workerCtx, stores.Deliveries, stores.GitHTTPS) })
		}
		workers.Go(func() { httpapi.RunFixedIssueCalendar(workerCtx, e, storage) })
		workers.Go(func() { httpapi.RunFixedProjectSchedules(workerCtx, e, storage) })
		if notificationWorker != nil {
			workers.Go(func() { notificationWorker.Run(workerCtx) })
			workers.Go(func() { notificationReceiver.Run(workerCtx) })
		}
		stopWorkers = func() {
			cancel()
			workers.Wait()
		}
	}
	return srv, background, stopWorkers, nil
}
