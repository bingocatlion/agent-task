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
	bootID, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	apiInstance := runstore.Instance{InstanceID: "scylla-api-" + bootID.String(), Role: "api"}
	recoverHeartbeat := !scyllaCutoverRuntimeConfigured()
	var heartbeat scyllaAPIHeartbeat
	var resources scyllaExecutionAPIResources
	var cleanup func()
	prepare := func(ctx context.Context, session *gocql.Session) (func(), error) {
		var err error
		resources, err = openScyllaExecutionAPIResources(ctx, session, connection.Keyspace)
		if err != nil {
			return nil, err
		}
		cleanup = func() {
			if err := resources.instances.DeleteEngineInstance(apiInstance.InstanceID); err != nil {
				log.Printf("ScyllaDB execution API remove heartbeat: %v", err)
			}
		}
		started := time.Now()
		if err := resources.instances.HeartbeatInstance(ctx, apiInstance, scyllaAPIHeartbeatTTL); err != nil {
			return cleanup, fmt.Errorf("publish ScyllaDB execution API heartbeat: %w", err)
		}
		heartbeat.confirmed.Store(&started)
		return cleanup, nil
	}
	var session *gocql.Session
	var version int
	if !recoverHeartbeat {
		session, err = openScyllaCutoverRuntime(startup, connection, "api", func(ctx context.Context, runtime *gocql.Session) (func(), error) {
			audit, err := scylladb.AuditCatalog(ctx, runtime, connection.Keyspace)
			if err != nil {
				return nil, err
			}
			version = audit.Version
			return prepare(ctx, runtime)
		})
		if err != nil {
			return err
		}
		defer session.Close()
		defer cleanup()
	} else {
		session, err = scylladb.OpenConnection(startup, connection)
		if err != nil {
			return err
		}
		defer session.Close()
		version, err = verifyOrdinaryScyllaExecutionAPI(startup, session, connection.Keyspace)
		if err != nil {
			return err
		}
		stopHeartbeat, err := prepare(startup, session)
		if stopHeartbeat != nil {
			defer stopHeartbeat()
		}
		if err != nil {
			return err
		}
		if err := scylladb.RequireMySQLScyllaRuntimeAllowed(startup, session, connection.Keyspace); err != nil {
			return err
		}
	}
	resources.storage.BasicUser, resources.storage.BasicPass = basicUser, basicPass
	resources.storage.RunnerWorkspacePeerURL = os.Getenv("AGENTFLOW_RUNNER_WORKSPACE_PEER_URL")
	resources.storage.RunnerWorkspaceControlToken = os.Getenv("AGENTFLOW_CONTROL_TOKEN")
	if recoverHeartbeat {
		resources.storage.Ready = heartbeat.ready
	}
	gin.SetMode(gin.ReleaseMode)
	handler, background, err := httpapi.NewScyllaExecutionServer(ctx, resources.storage, resources.runners, resources.commands)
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
	defer server.Close()
	protocol := "http"
	if tlsConfig != nil {
		protocol = "https"
	}
	log.Printf("ScyllaDB execution API ready schema_version=%d keyspace=%s", version, connection.Keyspace)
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
		const interval = scyllaAPIHeartbeatTTL / 3
		tick := time.NewTimer(interval)
		defer tick.Stop()
		publish := func(ctx context.Context) error {
			return resources.instances.HeartbeatInstance(ctx, apiInstance, scyllaAPIHeartbeatTTL)
		}
		checkRuntime := func(ctx context.Context) error {
			return scylladb.RequireMySQLScyllaRuntimeAllowed(ctx, session, connection.Keyspace)
		}
		retrying := false
		for {
			select {
			case <-pulseContext.Done():
				return
			case <-tick.C:
			}
			var err error
			if recoverHeartbeat {
				err = heartbeat.renew(pulseContext, publish, checkRuntime)
			} else {
				err = publish(pulseContext)
			}
			if pulseContext.Err() != nil {
				return
			}
			if err != nil {
				if !recoverHeartbeat || !scyllaAPIHeartbeatTransient(err) {
					pulseErrors <- fmt.Errorf("renew ScyllaDB execution API heartbeat: %w", err)
					return
				}
				if !retrying {
					log.Printf("ScyllaDB execution API heartbeat unavailable; requests suspended: %v", err)
				}
				retrying = true
				tick.Reset(scyllaAPIHeartbeatRetry)
				continue
			}
			if retrying {
				log.Print("ScyllaDB execution API heartbeat recovered; requests resumed")
				retrying = false
			}
			tick.Reset(interval)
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

func verifyOrdinaryScyllaExecutionAPI(ctx context.Context, session *gocql.Session, keyspace string) (int, error) {
	audit, err := scylladb.AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return 0, fmt.Errorf("ScyllaDB execution catalog audit: %w", err)
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return 0, fmt.Errorf("ScyllaDB execution catalog version %d of %d requires -db-action init or upgrade", audit.Version, audit.TargetVersion)
	}
	return audit.Version, scylladb.RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace)
}

type scyllaExecutionAPIResources struct {
	storage   httpapi.ExecutionHTTPStorage
	runners   scyllaRunnerHTTPStores
	commands  httpapi.NativeFixedRunCommands
	instances *scylladb.EngineInstancesRepo
}

func openScyllaExecutionAPIResources(ctx context.Context, session *gocql.Session, keyspace string) (scyllaExecutionAPIResources, error) {
	var result scyllaExecutionAPIResources
	core, err := openScyllaRunStores(ctx, session, keyspace)
	if err != nil {
		return result, err
	}
	keys, err := credcrypt.FromEnv()
	if err != nil {
		return result, err
	}
	repositories, err := scylladb.OpenRepositoriesRepo(ctx, session, keyspace, core.projects)
	if err != nil {
		return result, err
	}
	result.storage, err = openScyllaExecutionHTTPStorage(ctx, session, keyspace, core, repositories, keys)
	if err != nil {
		return result, err
	}
	// Only API admission binds the independently verified cutover report archive.
	businessDomains, businessReports, err := scylladb.OpenBusinessDomainHTTPStorage(ctx, session, keyspace, core.projects,
		core.issueDispatch, repositories, core.artifacts)
	if err != nil {
		return result, fmt.Errorf("open ScyllaDB business domain HTTP storage: %w", err)
	}
	if businessDomains != nil {
		result.storage.BusinessDomains = businessDomains
	}
	if businessReports != nil {
		result.storage.BusinessReports = businessReports
	}
	result.storage.InsightManagement, result.storage.InsightIntake, err =
		scylladb.OpenInsightHTTPStorage(ctx, session, keyspace, core.projects, core.accounts)
	if err != nil {
		return result, fmt.Errorf("open ScyllaDB Insight source management and intake: %w", err)
	}
	checkpoints, err := scylladb.OpenCheckpointArchivesRepo(ctx, session, keyspace)
	if err != nil {
		return result, err
	}
	result.commands, err = httpapi.NewScyllaFixedRunCommands(core.runs, core.artifacts, core.admission, core.tasks, checkpoints)
	if err != nil {
		return result, err
	}
	result.runners = scyllaRunnerHTTPStores{core.runners, core.tasks}
	result.instances, err = scylladb.OpenEngineInstancesRepo(ctx, session, keyspace)
	return result, err
}

func openScyllaExecutionHTTPStorage(ctx context.Context, session *gocql.Session, keyspace string, core scyllaRunStores,
	repositories *scylladb.RepositoriesRepo, keys *credcrypt.Keyring,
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
