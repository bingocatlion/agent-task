// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/runstore/scylladb"
)

func TestScyllaRuntimeHistoricalCommandsUseOnlyExactPlanFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "restore-plan.json")
	digest := strings.Repeat("a", 64)
	flags := scyllaRuntimeRestoreFlags{file: file, verified: digest, restorer: "isolated_restorer"}
	write := func(raw []byte) {
		t.Helper()
		if err := os.WriteFile(file, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	plan := scylladb.MySQLScyllaRuntimeRestorePlan{Kind: "scylladb-mysql-runtime-restore-plan", Version: 3, PlanSHA256: digest}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	write(raw)
	if exact, err := flags.readPlan(); err != nil || exact.PlanSHA256 != digest || exact.RuntimeWriterAuthorized {
		t.Fatalf("historical commands did not load the exact plan: %v", err)
	}
	wrong := flags
	wrong.verified = strings.Repeat("b", 64)
	if _, err := wrong.readPlan(); err == nil {
		t.Fatal("historical commands accepted a different SHA-256")
	}
	write(append(raw, []byte("\n{}")...))
	if _, err := flags.readPlan(); err == nil {
		t.Fatal("historical commands accepted an ambiguous second report")
	}
	for _, action := range []string{migrationRuntimeRestoreApply, migrationRuntimeRestoreVerify} {
		if !isScyllaRecoveryAction(action) || !isScyllaReverseCandidateFlag(runtimeRestoreRestorerFlag, action) ||
			!isScyllaReverseCandidateFlag(runtimeRestoreVerifiedPlanFlag, action) || isScyllaReverseCandidateFlag(runtimeRestoreAuditFlag, action) {
			t.Fatalf("incorrect historical command scope: %s", action)
		}
	}
	if isScyllaReverseCandidateFlag(runtimeRestoreRestorerFlag, migrationScyllaRestoreApply) {
		t.Fatal("legacy name-only restore accepted the SQL 065 historical restorer")
	}
}
