// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"strings"
	"testing"

	"agentflow/internal/runstore/scylladb"
)

func TestMySQLScyllaCutoverRuntimeCredentials(t *testing.T) {
	const authorization = scyllaCutoverRuntimeEnv + "AUTHORIZATION_SHA256"
	settings := map[string]string{
		authorization:                                strings.Repeat("a", 64),
		scyllaCutoverRuntimeEnv + "USERNAME":         "dedicated_runtime",
		scyllaCutoverRuntimeEnv + "PASSWORD":         "private-runtime-secret",
		scyllaCutoverRuntimeEnv + "AUDITOR_USERNAME": "dedicated_auditor",
		scyllaReturnAuditorPasswordEnv:               "private-auditor-secret",
		scyllaMigrationSourceEnv:                     "private-original",
		reverseMySQLReaderEnv:                        "private-returned",
	}
	for name := range settings {
		t.Setenv(name, "")
	}
	t.Setenv(scyllaCutoverBusinessDigest, "")
	t.Setenv(scyllaReturnAuditorPasswordEnv, settings[scyllaReturnAuditorPasswordEnv])
	if scyllaCutoverRuntimeConfigured() {
		t.Fatal("auditor credentials selected the v29 runtime")
	}
	t.Setenv(scyllaCutoverBusinessDigest, strings.Repeat("b", 64))
	if !scyllaCutoverRuntimeConfigured() {
		t.Fatal("report directory receipt alone fell through to ordinary runtime configuration")
	}
	t.Setenv(scyllaCutoverBusinessDigest, "")
	for _, name := range []string{authorization, scyllaCutoverRuntimeEnv + "USERNAME", scyllaCutoverRuntimeEnv + "PASSWORD", scyllaCutoverRuntimeEnv + "AUDITOR_USERNAME"} {
		t.Setenv(name, settings[name])
		if !scyllaCutoverRuntimeConfigured() {
			t.Fatalf("partial %s could fall back to the ordinary startup path", name)
		}
		t.Setenv(name, "")
	}
	for name, value := range settings {
		t.Setenv(name, value)
	}
	cfg := scylladb.ConnectionConfig{}
	if err := validateScyllaCutoverRuntime(cfg); err != nil {
		t.Fatal(err)
	}
	reject := func(cfg scylladb.ConnectionConfig, expected string) {
		t.Helper()
		err := validateScyllaCutoverRuntime(cfg)
		if err == nil || !strings.Contains(err.Error(), expected) || strings.Contains(err.Error(), "private-") {
			t.Fatalf("expected safe rejection containing %q, got %v", expected, err)
		}
	}
	for name, value := range settings {
		t.Setenv(name, "")
		reject(cfg, name)
		t.Setenv(name, value)
	}
	t.Setenv(authorization, strings.Repeat("A", 64))
	reject(cfg, authorization)
	t.Setenv(authorization, settings[authorization])
	t.Setenv(scyllaCutoverBusinessDigest, "private-invalid-receipt")
	reject(cfg, scyllaCutoverBusinessDigest)
	t.Setenv(scyllaCutoverBusinessDigest, strings.Repeat("b", 64))
	if err := validateScyllaCutoverRuntime(cfg); err != nil {
		t.Fatal(err)
	}
	reject(scylladb.ConnectionConfig{Username: "private-ordinary-role"}, "dedicated credentials")
	for _, name := range []string{scyllaHandoffWorkerEnv + "USERNAME", scyllaCutoverDecisionPasswordEnv, "AGENTFLOW_MYSQL_DSN"} {
		t.Setenv(name, "private-conflict")
		reject(cfg, name)
		t.Setenv(name, "")
	}
	t.Setenv(scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256", "private-v28")
	reject(cfg, "v28 Worker settings")
}
