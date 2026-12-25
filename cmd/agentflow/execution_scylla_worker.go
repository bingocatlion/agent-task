// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"agentflow/internal/httpapi"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/scyllaworker"

	"github.com/gocql/gocql"
)

const scyllaHandoffWorkerEnv = executionScyllaEnv + "HANDOFF_WORKER_"

func runScyllaExecutionWorker(ctx context.Context, concurrency int) error {
	leaseTTL, err := scyllaWorkerDuration("WORKER_LEASE_TTL", "30s")
	if err != nil {
		return err
	}
	poll, err := scyllaWorkerDuration("WORKER_POLL_INTERVAL", "500ms")
	if err != nil {
		return err
	}
	if concurrency < 1 || leaseTTL < time.Second {
		return errors.New("ScyllaDB execution Worker requires positive concurrency and a lease TTL of at least one second")
	}
	bootID, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	workerID := executionSetting("", "AGENTFLOW_INSTANCE_ID", "scylla-worker") + "-" + bootID.String()
	if len(workerID) > 191 || strings.ContainsAny(workerID, " \t\r\n") {
		return errors.New("invalid ScyllaDB execution Worker instance ID")
	}
	config, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	startup, finishStartup := context.WithTimeout(ctx, time.Minute)
	defer finishStartup()
	host, _ := os.Hostname()
	instance := runstore.Instance{InstanceID: workerID, Role: "worker", WorkspaceHost: host}
	run := func(worker scyllaworker.Service, version int) error {
		worker.Instance = instance
		worker.LeaseTTL, worker.Poll, worker.Concurrency = leaseTTL, poll, concurrency
		if err := worker.CheckStartupHeartbeat(); err != nil {
			return err
		}
		finishStartup()
		log.Printf("ScyllaDB execution Worker ready worker_id=%s schema_version=%d keyspace=%s", workerID, version, config.Keyspace)
		return worker.Run(ctx)
	}
	if scyllaCutoverRuntimeConfigured() {
		var worker scyllaworker.Service
		var cleanup func()
		var version int
		session, err := openScyllaCutoverRuntime(startup, config, "worker", func(ctx context.Context, session *gocql.Session) (func(), error) {
			audit, err := scylladb.AuditCatalog(ctx, session, config.Keyspace)
			if err != nil {
				return nil, err
			}
			version = audit.Version
			worker, err = openScyllaExecutionWorker(ctx, session, config.Keyspace, false)
			if err != nil {
				return nil, err
			}
			cleanup = func() { removeScyllaWorkerHeartbeat(worker.Instances, workerID) }
			worker.RequireHeartbeat, worker.FirstHeartbeatAt = true, time.Now()
			if err := worker.Instances.HeartbeatInstance(ctx, instance, scyllaworker.ServiceHeartbeatTTL); err != nil {
				return cleanup, fmt.Errorf("publish ScyllaDB execution Worker heartbeat: %w", err)
			}
			return cleanup, nil
		})
		if err != nil {
			return err
		}
		defer session.Close()
		defer cleanup()
		return run(worker, version)
	}
	if scyllaRecommissionWorkerConfigured() {
		stores, err := startScyllaRecommissionWorker(startup, config, instance)
		if err != nil {
			return err
		}
		defer stores.Close()
		worker := scyllaRecommissionService(stores)
		return func() (result error) {
			defer func() {
				if err := worker.Instances.DeleteEngineInstance(workerID); err != nil {
					result = errors.Join(result, fmt.Errorf("remove recommissioned ScyllaDB Worker heartbeat: %w", err))
				}
			}()
			return run(worker, 28)
		}()
	}
	session, receipt, err := openScyllaWorkerConnection(startup, config)
	if err != nil {
		return err
	}
	defer session.Close()
	audit, err := scylladb.AuditCatalog(startup, session, config.Keyspace)
	if err != nil {
		return fmt.Errorf("ScyllaDB execution catalog audit: %w", err)
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return fmt.Errorf("ScyllaDB execution catalog version %d of %d requires -db-action init or upgrade", audit.Version, audit.TargetVersion)
	}
	bounded := receipt.Kind != ""
	if !bounded {
		if err := scylladb.RequireMySQLScyllaRuntimeAllowed(startup, session, config.Keyspace); err != nil {
			return err
		}
	}
	worker, err := openScyllaExecutionWorker(startup, session, config.Keyspace, bounded)
	if err != nil {
		return err
	}
	heartbeat := func() error {
		if err := worker.Instances.HeartbeatInstance(startup, instance, scyllaworker.ServiceHeartbeatTTL); err != nil {
			return fmt.Errorf("publish ScyllaDB execution Worker heartbeat: %w", err)
		}
		return nil
	}
	if bounded {
		if err := publishScyllaHandoffWorkerHeartbeat(startup, receipt, heartbeat); err != nil {
			return err
		}
	} else if err := heartbeat(); err != nil {
		return err
	}
	defer removeScyllaWorkerHeartbeat(worker.Instances, workerID)
	if !bounded {
		if err := scylladb.RequireMySQLScyllaRuntimeAllowed(startup, session, config.Keyspace); err != nil {
			return err
		}
	}
	return run(worker, audit.Version)
}

func removeScyllaWorkerHeartbeat(instances *scylladb.EngineInstancesRepo, workerID string) {
	if err := instances.DeleteEngineInstance(workerID); err != nil {
		log.Printf("ScyllaDB execution Worker remove heartbeat: %v", err)
	}
}

func openScyllaWorkerConnection(ctx context.Context, cfg scylladb.ConnectionConfig) (*gocql.Session, scylladb.MySQLScyllaHandoffReceipt, error) {
	zero := scylladb.MySQLScyllaHandoffReceipt{}
	role := strings.TrimSpace(os.Getenv(scyllaHandoffWorkerEnv + "USERNAME"))
	password := os.Getenv(scyllaHandoffWorkerEnv + "PASSWORD")
	identity := strings.TrimSpace(os.Getenv(scyllaHandoffWorkerEnv + "CANDIDATE_SHA256"))
	authorization := strings.TrimSpace(os.Getenv(scyllaHandoffWorkerEnv + "AUTHORIZATION_SHA256"))
	if role != "" || password != "" || identity != "" || authorization != "" {
		if cfg.Username != "" || cfg.Password != "" {
			return nil, zero, errors.New("bounded ScyllaDB handoff Worker requires its dedicated credentials")
		}
		session, receipt, err := scylladb.OpenMySQLScyllaHandoffWorker(ctx, mysqlScyllaCandidateConfig(cfg), role, password, identity, authorization)
		if err != nil {
			return nil, zero, sanitizeMySQLScyllaError("ScyllaDB candidate Worker startup", err)
		}
		return session, receipt, nil
	}
	session, err := scylladb.OpenConnection(ctx, cfg)
	return session, zero, err
}

func publishScyllaHandoffWorkerHeartbeat(ctx context.Context, receipt scylladb.MySQLScyllaHandoffReceipt, heartbeat func() error) error {
	source, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer source.Close()
	err = scylladb.WithMySQLScyllaWorkerSource(ctx, source, receipt, heartbeat)
	return sanitizeMySQLScyllaError("ScyllaDB candidate Worker startup", err)
}

func scyllaWorkerDuration(setting, fallback string) (time.Duration, error) {
	name := executionScyllaEnv + setting
	value, err := time.ParseDuration(executionSetting("", name, fallback))
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s requires a positive duration", name)
	}
	return value, nil
}

func openScyllaExecutionWorker(ctx context.Context, session *gocql.Session, keyspace string, bounded bool) (scyllaworker.Service, error) {
	core, err := openScyllaRunStores(ctx, session, keyspace)
	if err != nil {
		return scyllaworker.Service{}, err
	}
	claims, err := scylladb.OpenFixedWorkerClaims(core.admission)
	if err != nil {
		return scyllaworker.Service{}, err
	}
	instances, err := scylladb.OpenEngineInstancesRepo(ctx, session, keyspace)
	if err != nil {
		return scyllaworker.Service{}, err
	}
	worker := scyllaworker.Service{
		NativeScript: scyllaworker.NativeScript{Runs: core.runs, Tasks: core.tasks, Artifacts: core.artifacts},
		Admission:    core.admission, Claims: claims, Runners: core.runners, Instances: instances, FixedRunnerOnly: bounded,
	}
	if bounded {
		return worker, nil
	}
	storage, err := openScyllaExecutionHTTPStorage(ctx, session, keyspace, core, nil)
	if err != nil {
		return scyllaworker.Service{}, err
	}
	worker.Issues = core.issueDispatch
	worker.RunCalendar = func(ctx context.Context) { httpapi.RunScyllaIssueCalendar(ctx, storage) }
	if core.issues.NativeMRDiscoveryAvailable() {
		repositories, ok := storage.Repositories.(*scylladb.RepositoriesRepo)
		if !ok {
			return scyllaworker.Service{}, errors.New("ScyllaDB native MR discovery requires native repository authority")
		}
		worker.RunNativeMR, err = openScyllaNativeMRObserver(ctx, session, keyspace, core, repositories)
		if err != nil {
			return scyllaworker.Service{}, fmt.Errorf("open ScyllaDB native MR observer: %w", err)
		}
	}
	return worker, nil
}

type scyllaRunStores struct {
	accounts      *scylladb.AccountsRepo
	projects      *scylladb.ProjectsRepo
	runners       *scylladb.RunnersRepo
	runs          *scylladb.RunsRepo
	tasks         *scylladb.RunnerTasksRepo
	artifacts     *scylladb.ArtifactsRepo
	admission     *scylladb.FixedAdmissionCoordinator
	issues        *scylladb.IssuesRepo
	issueDispatch *scylladb.IssueDispatches
}

func openScyllaRunStores(ctx context.Context, session *gocql.Session, keyspace string) (scyllaRunStores, error) {
	accounts, err := scylladb.OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		return scyllaRunStores{}, err
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		return scyllaRunStores{}, err
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	if err != nil {
		return scyllaRunStores{}, err
	}
	runs, err := scylladb.OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		return scyllaRunStores{}, err
	}
	tasks, err := scylladb.OpenRunnerTasksRepo(ctx, session, keyspace, runners)
	if err != nil {
		return scyllaRunStores{}, err
	}
	artifacts, err := scylladb.OpenArtifactsRepo(ctx, session, keyspace)
	if err != nil {
		return scyllaRunStores{}, err
	}
	admission, err := scylladb.OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, runners)
	if err != nil {
		return scyllaRunStores{}, err
	}
	issues, err := scylladb.OpenIssuesRepo(ctx, session, keyspace, projects, accounts)
	if err != nil {
		return scyllaRunStores{}, err
	}
	issueDispatch, err := scylladb.NewIssueDispatches(issues, admission, tasks, repo.IsAllowlistedPlatformAdmin)
	if err != nil {
		return scyllaRunStores{}, err
	}
	return scyllaRunStores{accounts: accounts, projects: projects, runners: runners, runs: runs, tasks: tasks,
		artifacts: artifacts, admission: admission, issues: issues, issueDispatch: issueDispatch}, nil
}
