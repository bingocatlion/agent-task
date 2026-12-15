// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"agentflow/internal/config"
	"agentflow/internal/credcrypt"
	"agentflow/internal/httpapi"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
)

type scyllaRunnerHTTPStores struct {
	*scylladb.RunnersRepo
	*scylladb.RunnerTasksRepo
}

func runScyllaExecutionAPI(ctx context.Context, address, basicUser, basicPass, certPath, keyPath string) error {
	endpoints, err := config.LoadEndpoints("api", address)
	if err != nil {
		return err
	}
	tlsConfig, err := fixedExecutionServerTLS(certPath, keyPath)
	if err != nil {
		return err
	}
	connection, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	startup, finishStartup := context.WithTimeout(ctx, time.Minute)
	defer finishStartup()
	session, err := scylladb.OpenConnection(startup, connection)
	if err != nil {
		return err
	}
	defer session.Close()
	audit, err := scylladb.AuditCatalog(startup, session, connection.Keyspace)
	if err != nil {
		return fmt.Errorf("ScyllaDB execution catalog audit: %w", err)
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return fmt.Errorf("ScyllaDB execution catalog version %d of %d requires -db-action init or upgrade", audit.Version, audit.TargetVersion)
	}
	if err := scylladb.RequireMySQLScyllaRuntimeAllowed(startup, session, connection.Keyspace); err != nil {
		return err
	}
	core, err := openScyllaRunStores(startup, session, connection.Keyspace)
	if err != nil {
		return err
	}
	keys, err := credcrypt.FromEnv()
	if err != nil {
		return err
	}
	storage, err := openScyllaExecutionHTTPStorage(startup, session, connection.Keyspace, core, keys)
	if err != nil {
		return err
	}
	storage.BasicUser, storage.BasicPass = basicUser, basicPass
	storage.RunnerWorkspacePeerURL = os.Getenv("AGENTFLOW_RUNNER_WORKSPACE_PEER_URL")
	storage.RunnerWorkspaceControlToken = os.Getenv("AGENTFLOW_CONTROL_TOKEN")
	checkpoints, err := scylladb.OpenCheckpointArchivesRepo(startup, session, connection.Keyspace)
	if err != nil {
		return err
	}
	commands, err := httpapi.NewScyllaFixedRunCommands(core.runs, core.artifacts, core.admission, core.tasks, checkpoints)
	if err != nil {
		return err
	}
	instances, err := scylladb.OpenEngineInstancesRepo(startup, session, connection.Keyspace)
	if err != nil {
		return err
	}
	bootID, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	apiInstance := runstore.Instance{InstanceID: "scylla-api-" + bootID.String(), Role: "api"}
	const heartbeatTTL = 45 * time.Second
	if err := instances.HeartbeatInstance(startup, apiInstance, heartbeatTTL); err != nil {
		return fmt.Errorf("publish ScyllaDB execution API heartbeat: %w", err)
	}
	defer func() {
		if err := instances.DeleteEngineInstance(apiInstance.InstanceID); err != nil {
			log.Printf("ScyllaDB execution API remove heartbeat: %v", err)
		}
	}()
	if err := scylladb.RequireMySQLScyllaRuntimeAllowed(startup, session, connection.Keyspace); err != nil {
		return err
	}
	gin.SetMode(gin.ReleaseMode)
	handler, background, err := httpapi.NewScyllaExecutionServer(ctx, storage, scyllaRunnerHTTPStores{core.runners, core.tasks}, commands)
	if err != nil {
		return err
	}
	defer background.Stop()
	if err := startup.Err(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", endpoints.ListenAddr)
	if err != nil {
		return err
	}
	defer listener.Close()
	finishStartup()
	server := &http.Server{Addr: listener.Addr().String(), Handler: handler, TLSConfig: tlsConfig, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	protocol := "http"
	if tlsConfig != nil {
		protocol = "https"
	}
	log.Printf("ScyllaDB execution API ready schema_version=%d keyspace=%s", audit.Version, connection.Keyspace)
	log.Printf("Mantis execution api listening on %s://%s", protocol, listener.Addr())
	served := make(chan error, 1)
	go func() {
		if tlsConfig != nil {
			served <- server.ServeTLS(listener, "", "")
			return
		}
		served <- server.Serve(listener)
	}()
	pulseContext, stopPulse := context.WithCancel(ctx)
	pulseErrors := make(chan error, 1)
	pulseDone := make(chan struct{})
	defer func() {
		stopPulse()
		<-pulseDone
	}()
	go func() {
		defer close(pulseDone)
		tick := time.NewTicker(heartbeatTTL / 3)
		defer tick.Stop()
		for {
			select {
			case <-pulseContext.Done():
				return
			case <-tick.C:
				if err := instances.HeartbeatInstance(pulseContext, apiInstance, heartbeatTTL); err != nil {
					pulseErrors <- fmt.Errorf("renew ScyllaDB execution API heartbeat: %w", err)
					return
				}
			}
		}
	}()
	select {
	case err := <-served:
		return err
	case err := <-pulseErrors:
		return err
	case <-ctx.Done():
		background.Stop()
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		shutdownErr := server.Shutdown(drain)
		if shutdownErr != nil {
			_ = server.Close()
		}
		if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
			return errors.Join(shutdownErr, serveErr)
		}
		return shutdownErr
	}
}

func openScyllaExecutionHTTPStorage(ctx context.Context, session *gocql.Session, keyspace string, core scyllaRunStores,
	keys *credcrypt.Keyring,
) (httpapi.ExecutionHTTPStorage, error) {
	tokens, err := scylladb.OpenTokensRepo(ctx, session, keyspace, core.accounts)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	sandboxes, err := scylladb.OpenSandboxRepo(ctx, session, keyspace)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	assets, err := scylladb.OpenAssetsRepo(ctx, session, keyspace, sandboxes)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	credentials, err := scylladb.OpenProjectCredentialsRepo(ctx, session, keyspace, core.projects, core.accounts)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{
		Sandbox: assets.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes,
		CredentialBindings: credentials.ValidateWorkflowCredentialBindings,
	})
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	calendar, err := scylladb.OpenIssueCalendar(ctx, session, keyspace, core.issueDispatch, workflows)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	repositories, err := scylladb.OpenRepositoriesRepo(ctx, session, keyspace, core.projects)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	issueClosure, err := scylladb.NewIssueExecutionClosure(core.issues, core.runs, core.tasks)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	issueDeletion, err := scylladb.NewIssueExecutionDeletion(core.issues, core.admission, core.tasks)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	runs, err := scylladb.OpenExecutionRunHTTPRepo(core.runs, core.artifacts, core.tasks)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	gitHTTPS, err := scylladb.OpenGitHTTPSRepo(ctx, session, keyspace, core.accounts, keys)
	if err != nil {
		return httpapi.ExecutionHTTPStorage{}, err
	}
	return httpapi.ExecutionHTTPStorage{
		GitHTTPS: gitHTTPS,
		Runs:     runs, Projects: core.projects, Accounts: core.accounts, Tokens: tokens, Workflows: workflows,
		Issues: core.issues, IssueDispatch: core.issueDispatch, IssueClosure: issueClosure, IssueDeletion: issueDeletion, IssueCalendar: calendar,
		Repositories:       repositories,
		ProjectCredentials: credentials, Assets: assets, Sandboxes: sandboxes,
	}, nil
}
