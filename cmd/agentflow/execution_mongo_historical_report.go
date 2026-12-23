// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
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

const mongoHistoricalReportURIEnv = "MANTIS_EXECUTION_MONGODB_HISTORICAL_REPORT_URI"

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
	reports, accounts, err := executionmongo.OpenHistoricalMRReports(startup, selected, intent)
	if err != nil {
		return sanitizeMySQLMongoCLIError("historical MR API startup", err)
	}
	gin.SetMode(gin.ReleaseMode)
	handler, err := httpapi.NewHistoricalMRReportHandler(accounts, reports, secret)
	if err != nil {
		return err
	}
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

	log.Printf("historical MR API listening on %s", listener.Addr())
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
