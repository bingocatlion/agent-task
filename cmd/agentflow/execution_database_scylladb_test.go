// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"agentflow/internal/executionstorage"
)

func TestExecutionScyllaConfigSeparatesHubKeyspaceAndDatabaseRoles(t *testing.T) {
	for name, value := range map[string]string{
		"HOSTS": "127.0.0.1, ::1", "PORT": "19042", "DATACENTER": "dc1", "DEVELOPMENT": "false",
		"KEYSPACE": "mantis_execution", "USERNAME": "runtime_role", "PASSWORD": "runtime password ",
		"MIGRATION_USERNAME": "migration_role", "MIGRATION_PASSWORD": "migration password",
	} {
		t.Setenv(executionScyllaEnv+name, value)
	}
	t.Setenv("MANTIS_SCYLLADB_KEYSPACE", "mantis_hub_fixture")
	runtime, err := executionScyllaConfig(false)
	if err != nil {
		t.Fatal(err)
	}
	migration, err := executionScyllaConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.Username != "runtime_role" || runtime.Password != "runtime password " || migration.Username != "migration_role" || migration.Password != "migration password" {
		t.Fatal("ScyllaDB runtime and migration roles were interchanged or transformed")
	}
	if runtime.Port != 19042 || migration.Keyspace != "mantis_execution" || !reflect.DeepEqual(runtime.Hosts, []string{"127.0.0.1", "::1"}) {
		t.Fatal("ScyllaDB execution selected the wrong endpoint")
	}
	t.Setenv(executionScyllaEnv+"KEYSPACE", "mantis_hub_fixture")
	if _, err := executionScyllaConfig(true); err == nil {
		t.Fatal("ScyllaDB execution migration accepted a Hub keyspace")
	}
	t.Setenv("MANTIS_SCYLLADB_KEYSPACE", "")
	t.Setenv(executionScyllaEnv+"KEYSPACE", "mantis")
	if _, err := executionScyllaConfig(false); err == nil {
		t.Fatal("ScyllaDB execution accepted the default Hub keyspace")
	}
}

func TestExecutionScyllaDatabaseAdminReportsDriverWhenActionIsInvalid(t *testing.T) {
	var output bytes.Buffer
	database := executionDatabase{driver: "scylladb"}
	if err := database.administer(context.Background(), "invalid", &output); err == nil {
		t.Fatal("invalid database action succeeded")
	}
	var audit executionstorage.Audit
	if err := json.Unmarshal(output.Bytes(), &audit); err != nil || audit.Service != "execution" || audit.Driver != "scylladb" {
		t.Fatalf("unexpected invalid-action audit: %s (%v)", output.String(), err)
	}
}
