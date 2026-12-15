// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestExecutionMongoConnectionOptions(t *testing.T) {
	const secret = "a-fixture-secret-not-for-output"
	const database = "execution_test"
	for _, tt := range []struct{ name, uri, want string }{
		{"loopback", "mongodb://localhost:27018/?replicaSet=dev", ""},
		{"multiple seeds", "mongodb://127.0.0.1:27018,127.0.0.1:27019/", ""},
		{"IPv6 loopback", "mongodb://[::1]:27018/", ""},
		{"verified remote TLS", "mongodb://user:" + secret + "@server.example.invalid/execution_test?tls=true&authSource=admin", ""},
		{"plaintext remote", "mongodb://user:" + secret + "@server.example.invalid/", "verified TLS"},
		{"direct mode", "mongodb://localhost/?directConnection=true", "replica set discovery"},
		{"load balancer", "mongodb://localhost/?loadBalanced=true", "replica set discovery"},
		{"insecure TLS", "mongodb://localhost/?tls=true&tlsInsecure=true", "certificate and hostname"},
		{"mismatched database path", "mongodb://user:" + secret + "@localhost/mantis", "must match"},
		{"malformed URI secret", "http://user:" + secret + "@localhost/", "invalid MongoDB execution URI"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config, err := executionMongoOptions(tt.uri, database)
			if tt.want != "" {
				if err == nil || !strings.Contains(err.Error(), tt.want) || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "mongodb://") {
					t.Fatalf("connection policy rejected the wrong condition or disclosed a URI: %v", err)
				}
				return
			}
			if err != nil || config == nil || config.LoggerOptions.Sink == nil {
				t.Fatalf("valid connection options were rejected or have no private log sink: %v", err)
			}
			if config.TLSConfig == nil {
				if config.Dialer == nil {
					t.Fatal("plaintext replica discovery was not confined to loopback")
				}
				if _, err := config.Dialer.DialContext(t.Context(), "tcp", "192.0.2.1:27017"); err == nil || !strings.Contains(err.Error(), "non-loopback") {
					t.Fatalf("plaintext discovery did not block a remote advertised member: %v", err)
				}
			}
		})
	}
}

func TestExecutionMongoAdministrationConfiguration(t *testing.T) {
	const hub = "custom_hub"
	t.Setenv("MANTIS_MONGODB_DATABASE", hub)
	for _, name := range []string{"", "admin", "local", "config", "execution database", "bad/name"} {
		if err := validateExecutionMongoDatabase(name); err == nil {
			t.Fatalf("unsupported database name %q was accepted", name)
		}
	}
	const hubURI = "mongodb://localhost:27017/?replicaSet=hub-set"
	hubReplica, otherReplica := "hub-set", "execution-set"
	if err := validateExecutionMongoIsolation("CUSTOM_HUB", hub, hubURI, &hubReplica); err == nil {
		t.Fatal("same replica set and database were accepted")
	}
	if err := validateExecutionMongoIsolation("mantis", "", "", &otherReplica); err == nil {
		t.Fatal("accepted the default Hub database name without enough topology information")
	}
	if err := validateExecutionMongoIsolation(hub, hub, hubURI, &otherReplica); err != nil {
		t.Fatalf("distinct explicitly pinned replica sets cannot use the same independent database name: %v", err)
	}
	if err := validateExecutionMongoIsolation(hub, hub, "mongodb://localhost:27017/?replicaSet=hub-set&REPLICASET=ambiguous", &otherReplica); err == nil {
		t.Fatal("ambiguous Hub topology was treated as distinct")
	}
	db := executionDatabase{driver: "mongodb", mongoDatabase: "dedicated_execution"}
	for _, action := range []string{"status", "init", "upgrade"} {
		var output bytes.Buffer
		err := db.administer(t.Context(), action, &output)
		setting := "MANTIS_EXECUTION_MONGODB_MIGRATION_URI"
		if action == "status" {
			setting = "MANTIS_EXECUTION_MONGODB_URI"
		}
		var status executionstorage.Audit
		if err == nil || !strings.Contains(err.Error(), setting) || json.Unmarshal(output.Bytes(), &status) != nil || status.Driver != "mongodb" {
			t.Fatalf("%s selected the wrong URI or lost its audit output: %s, %v", action, output.String(), err)
		}
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	db.mongoMigrationURI = "mongodb://127.0.0.1:1/?replicaSet=migration-only"
	if e, store, _, err := db.openMongoEngine(nil, nil, "all"); e != nil || store != nil || err == nil ||
		!strings.Contains(err.Error(), "MANTIS_EXECUTION_MONGODB_URI") {
		t.Fatalf("MongoDB runtime did not require its own connection: %v", err)
	}
}
