// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"

	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"github.com/go-sql-driver/mysql"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	mysqlNativeFamilyWorkerDSNEnv  = "MANTIS_EXECUTION_MYSQL_NATIVE_FAMILY_WORKER_DSN"
	mysqlNativeFamilyWorkerPlanEnv = "MANTIS_EXECUTION_MYSQL_NATIVE_FAMILY_WORKER_PLAN"
)

type mysqlNativeFamilyWorkerSettings struct {
	dsn, planPath string
}

func loadMySQLNativeFamilyWorkerSettings() mysqlNativeFamilyWorkerSettings {
	return mysqlNativeFamilyWorkerSettings{
		dsn:      strings.TrimSpace(os.Getenv(mysqlNativeFamilyWorkerDSNEnv)),
		planPath: strings.TrimSpace(os.Getenv(mysqlNativeFamilyWorkerPlanEnv)),
	}
}

func (s mysqlNativeFamilyWorkerSettings) configured() bool {
	return s.dsn != "" || s.planPath != ""
}

type mysqlNativeFamilyWorkerPlan struct {
	Version                 int                                          `json:"version"`
	CandidateIdentitySHA256 string                                       `json:"candidateIdentitySha256"`
	AuthorizationSHA256     string                                       `json:"authorizationSha256"`
	ReturnPlanSHA256        string                                       `json:"returnPlanSha256"`
	Source                  executionmongo.MySQLMongoOfflineFamilyReturn `json:"source"`
}

func readMySQLNativeFamilyWorkerPlan(path string) (mysqlNativeFamilyWorkerPlan, error) {
	const maxSize = 128 << 10
	var plan mysqlNativeFamilyWorkerPlan
	invalid := errors.New("native family MySQL Worker requires the exact versioned return plan file")
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSize {
		return plan, invalid
	}
	file, err := os.Open(path)
	if err != nil {
		return plan, invalid
	}
	defer file.Close()

	reader := &io.LimitedReader{R: file, N: maxSize + 1}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&plan) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		reader.N == 0 || plan.Version != 1 || plan.Source.VerifiedNativeLineageSHA256 == "" {
		return mysqlNativeFamilyWorkerPlan{}, invalid
	}
	return plan, nil
}

// The CLI permits local sockets and literal loopback addresses for standalone
// installs. Networked MySQL endpoints must use standard certificate verification.
func checkMySQLNativeFamilyWorkerTransport(dsn string) error {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" || cfg.AllowFallbackToPlaintext || cfg.MultiStatements {
		return errors.New("native family MySQL Worker requires a dedicated MySQL DSN with a database and safe connection options")
	}
	switch cfg.Net {
	case "unix":
		if cfg.TLSConfig == "" || cfg.TLSConfig == "false" || cfg.TLSConfig == "true" {
			return nil
		}
	case "tcp":
		host, _, err := net.SplitHostPort(cfg.Addr)
		if err == nil && (cfg.TLSConfig == "true" ||
			(net.ParseIP(host).IsLoopback() && (cfg.TLSConfig == "" || cfg.TLSConfig == "false"))) {
			return nil
		}
	}
	return errors.New("native family MySQL Worker requires verified MySQL TLS outside a Unix socket or loopback")
}

func (s mysqlNativeFamilyWorkerSettings) open(ctx context.Context, db executionDatabase, manager *runtime.Manager) (*repo.Store, *engine.Engine, error) {
	if err := checkMySQLNativeFamilyWorkerTransport(s.dsn); err != nil {
		return nil, nil, err
	}
	if err := checkMySQLNativeFamilyWorkerTransport(strings.TrimSpace(os.Getenv(mongoMigrationSourceEnv))); err != nil {
		return nil, nil, errors.New("native family MySQL Worker requires its original MySQL source DSN with safe connection options")
	}
	plan, err := readMySQLNativeFamilyWorkerPlan(s.planPath)
	if err != nil {
		return nil, nil, err
	}
	db.mongoDatabase = plan.Source.Candidate.Database
	i := executionstorage.MongoMySQLNativeFamilyRuntimeIntent{
		ProcessRole: "worker", ProjectID: plan.Source.Stage.ProjectID,
		CandidateIdentitySHA256: plan.CandidateIdentitySHA256, AuthorizationSHA256: plan.AuthorizationSHA256,
	}
	const operation = "native family MySQL Worker startup"
	source := func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
		return db.withMySQLMongoOfflineFamilySources(ctx, operation, func(mongodb *mongo.Database, original *sql.DB) error {
			return executionmongo.WithMySQLMongoOfflineFamilyReturn(ctx, mongodb, original, plan.Source, plan.ReturnPlanSHA256, consume)
		})
	}
	store, lifecycle, err := repo.OpenMySQLNativeFamilyWorker(ctx, s.dsn, i, source)
	if err != nil {
		return nil, nil, sanitizeMySQLMongoCLIError(operation, err)
	}
	executor := engine.NewWithExecutionRuntime(store, manager, store.CatalogRepo, store.CatalogRepo,
		engine.ExecutionConfiguration{Runners: lifecycle.RunnerBackend()}, engine.ExecutionRuntimeStores{Lifecycle: lifecycle})
	return store, executor, nil
}
