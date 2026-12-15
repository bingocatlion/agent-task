// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const executionMongoSelectionTimeout = 10 * time.Second

func (db executionDatabase) administerMongoDB(ctx context.Context, action string) (executionstorage.Audit, error) {
	status := executionstorage.Audit{Service: "execution", Driver: "mongodb", History: []executionstorage.Migration{}, Pending: []executionstorage.Migration{}}
	if action != "status" && action != "init" && action != "upgrade" {
		return status, errors.New("unknown MongoDB execution database action; use status, init, or upgrade")
	}
	uri, setting := db.mongoURI, "MANTIS_EXECUTION_MONGODB_URI"
	if action != "status" {
		uri, setting = db.mongoMigrationURI, "MANTIS_EXECUTION_MONGODB_MIGRATION_URI"
	}
	selected, closeConnection, err := db.connectMongoExecution(uri, setting, action, "mantis-execution-admin")
	if err != nil {
		return status, err
	}
	defer closeConnection()
	if action == "status" {
		return executionmongo.AuditExecutionCatalog(ctx, selected)
	}
	return executionmongo.ApplyExecutionCatalog(ctx, selected, action == "init")
}

func (db executionDatabase) connectMongoExecution(uri, setting, action, appName string) (*mongo.Database, func(), error) {
	if err := validateExecutionMongoDatabase(db.mongoDatabase); err != nil {
		return nil, nil, err
	}
	if uri == "" {
		return nil, nil, errors.New("set " + setting + " for MongoDB execution " + action)
	}
	config, err := executionMongoOptions(uri, db.mongoDatabase)
	if err != nil {
		return nil, nil, err
	}
	if err := validateExecutionMongoIsolation(db.mongoDatabase, os.Getenv("MANTIS_MONGODB_DATABASE"), os.Getenv("MANTIS_MONGODB_URI"), config.ReplicaSet); err != nil {
		return nil, nil, err
	}
	client, err := mongo.Connect(config.SetAppName(appName))
	if err != nil {
		return nil, nil, errors.New("could not initialize the MongoDB execution client")
	}
	closeConnection := func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = client.Disconnect(cleanup)
	}
	return client.Database(db.mongoDatabase), closeConnection, nil
}

func validateExecutionMongoDatabase(database string) error {
	if database == "" || len(database) >= 64 || !utf8.ValidString(database) ||
		strings.ContainsAny(database, "/\\.\"$*<>:|?\x00") || strings.ContainsFunc(database, unicode.IsSpace) {
		return errors.New("set MANTIS_EXECUTION_MONGODB_DATABASE to a valid application database name")
	}
	switch strings.ToLower(database) {
	case "admin", "local", "config":
		return errors.New("MongoDB execution requires a dedicated application database")
	}
	return nil
}

func validateExecutionMongoIsolation(database, hubDatabase, hubURI string, executionReplica *string) error {
	hubDatabase = strings.TrimSpace(hubDatabase)
	if hubDatabase == "" {
		hubDatabase = "mantis"
	}
	if !strings.EqualFold(database, hubDatabase) {
		return nil
	}
	// Distinct pinned replica-set names prove separate clusters without a Hub
	// connection. Host lists alone may be different seeds of the same cluster.
	hubReplica := configuredMongoReplica(hubURI)
	if executionReplica != nil && *executionReplica != "" && hubReplica != "" && *executionReplica != hubReplica {
		return nil
	}
	return errors.New("execution and Hub must use distinct MongoDB database names unless both URIs pin different replica sets")
}

func configuredMongoReplica(uri string) string {
	parsed, err := url.Parse(strings.TrimSpace(uri))
	if err != nil || parsed.Scheme != "mongodb" && parsed.Scheme != "mongodb+srv" {
		return ""
	}
	query, err := url.ParseQuery(parsed.RawQuery)
	if err != nil {
		return ""
	}
	var replica string
	for key, values := range query {
		if strings.EqualFold(key, "replicaSet") {
			if len(values) != 1 || replica != "" || values[0] == "" {
				return ""
			}
			replica = values[0]
		}
	}
	return replica
}

func executionMongoOptions(uri, database string) (*options.ClientOptions, error) {
	// The explicit name determines the selected database. A different URI path
	// signals a configuration mix-up; use authSource for an authentication DB.
	parsed, err := url.Parse(uri)
	if err != nil || parsed.Scheme != "mongodb" && parsed.Scheme != "mongodb+srv" {
		return nil, errors.New("invalid MongoDB execution URI")
	}
	if path := strings.TrimPrefix(parsed.Path, "/"); path != "" && path != database {
		return nil, errors.New("MongoDB URI database path must match MANTIS_EXECUTION_MONGODB_DATABASE; use authSource for authentication")
	}
	config := options.Client().ApplyURI(uri)
	if err := config.Validate(); err != nil {
		return nil, errors.New("invalid MongoDB execution URI or connection options")
	}
	if (config.Direct != nil && *config.Direct) || (config.LoadBalanced != nil && *config.LoadBalanced) {
		return nil, errors.New("MongoDB execution requires replica set discovery without directConnection or loadBalanced mode")
	}
	if config.TLSConfig != nil && config.TLSConfig.InsecureSkipVerify {
		return nil, errors.New("MongoDB execution TLS must verify the server certificate and hostname")
	}
	if config.TLSConfig == nil {
		for _, host := range config.Hosts {
			if !executionMongoLoopback(host) {
				return nil, errors.New("MongoDB execution requires verified TLS outside a loopback replica set")
			}
		}
		config.SetDialer(&executionMongoLoopbackDialer{})
	}
	if timeout := config.ServerSelectionTimeout; timeout == nil || *timeout <= 0 || *timeout > executionMongoSelectionTimeout {
		config.SetServerSelectionTimeout(executionMongoSelectionTimeout)
	}
	return config.SetAppName("mantis-execution-admin").SetReadPreference(readpref.Primary()).
		SetLoggerOptions(options.Logger().SetSink(executionMongoPrivateLogSink{})), nil
}

func executionMongoLoopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = strings.Trim(address, "[]")
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

type executionMongoLoopbackDialer struct{ net.Dialer }

func (d *executionMongoLoopbackDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if !executionMongoLoopback(address) {
		return nil, errors.New("MongoDB execution discovered a non-loopback member without TLS")
	}
	conn, err := d.Dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if peer, ok := conn.RemoteAddr().(*net.TCPAddr); !ok || !peer.IP.IsLoopback() {
		_ = conn.Close()
		return nil, errors.New("MongoDB execution connection resolved outside loopback without TLS")
	}
	return conn, nil
}

// CLI diagnostics use sanitized errors even if driver logging is enabled by
// environment variables.
type executionMongoPrivateLogSink struct{}

func (executionMongoPrivateLogSink) Info(int, string, ...any)    {}
func (executionMongoPrivateLogSink) Error(error, string, ...any) {}
