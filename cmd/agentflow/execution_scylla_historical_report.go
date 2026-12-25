// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"agentflow/internal/httpapi"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

const (
	scyllaHistoricalReportReceiptEnv = executionScyllaEnv + "HISTORICAL_REPORT_STAGE_FILE"
	scyllaHistoricalReportSHAEnv     = executionScyllaEnv + "HISTORICAL_REPORT_STAGE_SHA256"
)

func runScyllaFrozenHistoricalReportAPI(ctx context.Context, address, certPath, keyPath string) error {
	address = strings.TrimSpace(address)
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("ScyllaDB historical MR API requires an explicit -addr")
	}
	tlsConfig, err := fixedExecutionServerTLS(certPath, keyPath)
	if err != nil {
		return err
	}
	if tlsConfig == nil && !net.ParseIP(host).IsLoopback() {
		return errors.New("ScyllaDB historical MR API requires TLS on a non-loopback listener")
	}
	secret := strings.TrimSpace(os.Getenv("AGENTFLOW_SESSION_SECRET"))
	if secret == "" {
		secret = strings.TrimSpace(os.Getenv("SESSION_SECRET"))
	}
	if secret == "" {
		return errors.New("ScyllaDB historical MR API requires the configured execution session secret")
	}
	approved, insight, err := readScyllaHistoricalReportStage(strings.TrimSpace(os.Getenv(scyllaHistoricalReportReceiptEnv)),
		strings.TrimSpace(os.Getenv(scyllaHistoricalReportSHAEnv)))
	if err != nil {
		return err
	}
	cfg, err := executionScyllaConfig(true)
	if err != nil {
		return err
	}
	if cfg.Username != "" || cfg.Password != "" || os.Getenv(scyllaOfflineStagePasswordEnv) != "" ||
		os.Getenv(executionScyllaEnv+"USERNAME") != "" || os.Getenv(executionScyllaEnv+"PASSWORD") != "" {
		return errors.New("ScyllaDB historical MR API requires the independent verification account")
	}
	for _, name := range []string{"USERNAME", "PASSWORD", "CANDIDATE_SHA256", "AUTHORIZATION_SHA256"} {
		if os.Getenv(scyllaHandoffWorkerEnv+name) != "" {
			return errors.New("ScyllaDB historical MR API cannot use handoff Worker settings")
		}
	}
	startup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	reports, accounts, err := scylladb.OpenFrozenHistoricalReports(startup, mysqlScyllaCandidateConfig(cfg),
		os.Getenv(scyllaOfflineVerifyPasswordEnv), approved, insight, openMySQLScyllaSource)
	if err != nil {
		return sanitizeMySQLScyllaError("ScyllaDB historical MR API startup", err)
	}
	defer reports.Close()
	cancel()
	gin.SetMode(gin.ReleaseMode)
	handler, err := httpapi.NewHistoricalMRReportHandler(accounts, reports, secret)
	if err != nil {
		return err
	}
	if insight != nil {
		insightHandler, err := httpapi.NewHistoricalInsightReportHandler(accounts, reports, secret)
		if err != nil {
			return err
		}
		routes := http.NewServeMux()
		routes.Handle("/api/business-domain-report/historical-mr", handler)
		routes.Handle("/api/business-domain-report/historical-insight", insightHandler)
		handler = routes
	}
	return serveHistoricalReportHTTP(ctx, address, "ScyllaDB historical MR API", handler, tlsConfig)
}

func readScyllaHistoricalReportStage(path, approvedSHA string) (scylladb.MySQLScyllaProjectReceipt, *scylladb.MySQLScyllaFrozenInsightVerification, error) {
	var zero scylladb.MySQLScyllaProjectReceipt
	if path == "" || len(approvedSHA) != 64 {
		return zero, nil, errors.New("ScyllaDB historical MR API requires its approved stage file and SHA-256")
	}
	file, err := os.Open(path)
	if err != nil {
		return zero, nil, errors.New("could not open the ScyllaDB historical report stage file")
	}
	defer file.Close()
	const maxSize = 64 << 10
	body, err := io.ReadAll(io.LimitReader(file, maxSize+1))
	digest := sha256.Sum256(body)
	if err != nil || len(body) > maxSize || hex.EncodeToString(digest[:]) != approvedSHA {
		return zero, nil, errors.New("ScyllaDB historical report stage differs from the approved SHA-256")
	}
	var shape struct{ Stage json.RawMessage }
	if err := json.Unmarshal(body, &shape); err != nil {
		return zero, nil, errors.New("ScyllaDB historical report stage file is malformed")
	}
	var stage scylladb.MySQLScyllaProjectReceipt
	var insight *scylladb.MySQLScyllaFrozenInsightVerification
	var report any = &stage
	if len(shape.Stage) != 0 {
		insight = new(scylladb.MySQLScyllaFrozenInsightVerification)
		report = insight
	}
	if err := json.Unmarshal(body, report); err != nil {
		return zero, nil, errors.New("ScyllaDB historical report stage file is malformed")
	}
	exact, err := json.Marshal(report)
	if err != nil || !bytes.Equal(body, append(exact, '\n')) {
		return zero, nil, errors.New("ScyllaDB historical report stage file must be the exact independent CLI receipt")
	}
	if insight != nil {
		stage = insight.Stage
	}
	return stage, insight, nil
}
