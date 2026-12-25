// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"agentflow/internal/httpapi"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
)

const (
	mongoHistoricalReportURIEnv      = "MANTIS_EXECUTION_MONGODB_HISTORICAL_REPORT_URI"
	mongoHistoricalInsightReceiptEnv = "MANTIS_EXECUTION_MONGODB_HISTORICAL_INSIGHT_PREFLIGHT_FILE"
	mongoHistoricalInsightSHAEnv     = "MANTIS_EXECUTION_MONGODB_HISTORICAL_INSIGHT_PREFLIGHT_SHA256"
)

func (db executionDatabase) runMongoHistoricalReportAPI(ctx context.Context, uri, address, certPath, keyPath string) error {
	address = strings.TrimSpace(address)
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("historical MR API requires an explicit -addr")
	}
	tlsConfig, err := fixedExecutionServerTLS(certPath, keyPath)
	if err != nil {
		return err
	}
	if tlsConfig == nil && !net.ParseIP(host).IsLoopback() {
		return errors.New("historical MR API requires TLS on a non-loopback listener")
	}
	secret := strings.TrimSpace(os.Getenv("AGENTFLOW_SESSION_SECRET"))
	if secret == "" {
		secret = strings.TrimSpace(os.Getenv("SESSION_SECRET"))
	}
	if secret == "" {
		return errors.New("historical MR API requires the configured execution session secret")
	}
	intent := executionmongo.MySQLMongoRuntimeIntent{
		JournalDatabase:         strings.TrimSpace(os.Getenv(mongoRuntimeJournalEnv)),
		CandidateIdentitySHA256: strings.TrimSpace(os.Getenv(mongoRuntimeCandidateEnv)),
		AuthorizationSHA256:     strings.TrimSpace(os.Getenv(mongoRuntimeAuthorizationEnv)),
	}
	startup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	selected, disconnect, err := db.connectMongoExecution(uri, mongoHistoricalReportURIEnv, "historical MR API", "mantis-historical-mr-report")
	if err != nil {
		return err
	}
	defer disconnect()
	gin.SetMode(gin.ReleaseMode)
	var handler http.Handler
	service := "historical MR API"
	path := strings.TrimSpace(os.Getenv(mongoHistoricalInsightReceiptEnv))
	proofSHA := strings.TrimSpace(os.Getenv(mongoHistoricalInsightSHAEnv))
	if path != "" || proofSHA != "" {
		if intent != (executionmongo.MySQLMongoRuntimeIntent{}) {
			return errors.New("frozen Insight preflight and runtime handoff receipt settings cannot be combined")
		}
		approved, err := readInsightReportPreflight(path, proofSHA)
		if err != nil {
			return err
		}
		reports, accounts, err := executionmongo.OpenFrozenInsightReports(startup, selected, approved, openMySQLMongoExportSource)
		if err != nil {
			return sanitizeMySQLMongoCLIError("historical Insight API startup", err)
		}
		handler, err = httpapi.NewHistoricalInsightReportHandler(accounts, reports, secret)
		if err != nil {
			return err
		}
		service = "historical Insight API"
	} else {
		reports, accounts, err := executionmongo.OpenHistoricalMRReports(startup, selected, intent)
		if err != nil {
			return sanitizeMySQLMongoCLIError("historical MR API startup", err)
		}
		handler, err = httpapi.NewHistoricalMRReportHandler(accounts, reports, secret)
		if err != nil {
			return err
		}
	}
	cancel()
	return serveHistoricalReportHTTP(ctx, address, service, handler, tlsConfig)
}

func serveHistoricalReportHTTP(ctx context.Context, address, service string, handler http.Handler, tlsConfig *tls.Config) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, TLSConfig: tlsConfig}
	shutdown := context.AfterFunc(ctx, func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(closeCtx)
	})
	defer shutdown()

	log.Printf("%s listening on %s", service, listener.Addr())
	if tlsConfig == nil {
		err = server.Serve(listener)
	} else {
		err = server.ServeTLS(listener, "", "")
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func readInsightReportPreflight(path, approvedSHA string) (executionmongo.MySQLMongoFrozenInsightVerification, error) {
	var zero executionmongo.MySQLMongoFrozenInsightVerification
	if path == "" || len(approvedSHA) != 64 {
		return zero, errors.New("historical Insight API requires its preflight file and approved SHA-256")
	}
	file, err := os.Open(path)
	if err != nil {
		return zero, errors.New("could not open the configured historical Insight preflight")
	}
	defer file.Close()
	const maxSize = 64 << 10
	body, err := io.ReadAll(io.LimitReader(file, maxSize+1))
	digest := sha256.Sum256(body)
	if err != nil || len(body) > maxSize || hex.EncodeToString(digest[:]) != approvedSHA {
		return zero, errors.New("historical Insight preflight differs from the approved SHA-256")
	}
	var receipt executionmongo.MySQLMongoFrozenInsightVerification
	if err := json.Unmarshal(body, &receipt); err != nil {
		return zero, errors.New("historical Insight preflight is malformed")
	}
	exact, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(body, append(exact, '\n')) {
		return zero, errors.New("historical Insight preflight must be the exact independent CLI receipt")
	}
	return receipt, nil
}
