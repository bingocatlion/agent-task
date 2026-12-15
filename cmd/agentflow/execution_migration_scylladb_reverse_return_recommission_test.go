// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"io"
	"strings"
	"testing"

	"agentflow/internal/runstore/scylladb"
)

func TestMySQLScyllaRecommissionCommandFlags(t *testing.T) {
	for _, test := range []struct {
		action                                 string
		recommission, planDigest, decisionRole bool
	}{
		{migrationScyllaRecommissionPlan, true, false, false},
		{migrationScyllaRecommissionCatalog, true, true, false},
		{migrationScyllaRecommissionAuthorize, true, true, true},
		{migrationScyllaRecommissionVerify, true, true, true},
		{migrationScyllaRecommissionWorkerCheck, true, true, true},
		{migrationScyllaRestoreVerify, false, false, false},
		{migrationScyllaReturnAuthorize, false, false, false},
		{migrationScyllaReconciliationStage, false, false, false},
	} {
		t.Run(test.action, func(t *testing.T) {
			if !isMySQLScyllaMigrationAction(test.action) {
				t.Fatal("not routed to the maintenance CLI")
			}
			for option, allowed := range map[string]bool{
				scyllaRecommissionRoleFlag:             test.recommission,
				scyllaVerifiedRestoreFlag:              test.recommission,
				scyllaVerifiedRecommissionPlanFlag:     test.planDigest,
				scyllaVerifiedRecommissionDecisionFlag: test.action == migrationScyllaRecommissionWorkerCheck,
				scyllaRecommissionDecisionRoleFlag:     test.decisionRole,
				scyllaReverseFormatFlag:                true,
			} {
				fs := flag.NewFlagSet(test.action, flag.ContinueOnError)
				fs.SetOutput(io.Discard)
				registerMySQLScyllaMigrationFlags(fs)
				if err := fs.Parse([]string{"-" + option + "=3"}); err != nil {
					t.Fatal(err)
				}
				err := validateMySQLScyllaCommandFlags(fs, test.action)
				if allowed && err != nil || !allowed && (err == nil || !strings.Contains(err.Error(), "cannot be used")) {
					t.Errorf("-%s allowed=%v: %v", option, allowed, err)
				}
			}
		})
	}
}

func TestMySQLScyllaRecommissionRequiredInputs(t *testing.T) {
	for _, action := range []string{migrationScyllaRecommissionPlan, migrationScyllaRecommissionCatalog,
		migrationScyllaRecommissionAuthorize, migrationScyllaRecommissionVerify, migrationScyllaRecommissionWorkerCheck} {
		t.Run(action, func(t *testing.T) {
			t.Setenv(scyllaRecommissionDecisionPasswordEnv, "fixture-decision")
			t.Setenv(scyllaRecommissionWorkerPasswordEnv, "fixture-worker")
			settings := scyllaReturnFlags{recommissionRole: "next_worker", verifiedRestore: strings.Repeat("a", 64)}
			required := map[string]*string{scyllaRecommissionRoleFlag: &settings.recommissionRole, scyllaVerifiedRestoreFlag: &settings.verifiedRestore}
			if action != migrationScyllaRecommissionPlan {
				settings.verifiedRecommissionPlan = strings.Repeat("b", 64)
				required[scyllaVerifiedRecommissionPlanFlag] = &settings.verifiedRecommissionPlan
			}
			if action == migrationScyllaRecommissionAuthorize || action == migrationScyllaRecommissionVerify || action == migrationScyllaRecommissionWorkerCheck {
				settings.decisionRole = "decision_writer"
				required[scyllaRecommissionDecisionRoleFlag] = &settings.decisionRole
			}
			if action == migrationScyllaRecommissionWorkerCheck {
				settings.verifiedRecommissionDecision = strings.Repeat("c", 64)
				required[scyllaVerifiedRecommissionDecisionFlag] = &settings.verifiedRecommissionDecision
			}
			for option, value := range required {
				saved := *value
				*value = ""
				if password, err := settings.validateRecommission(action); err == nil || !strings.Contains(err.Error(), option) || password != "" {
					t.Errorf("missing -%s did not block credential selection: %v", option, err)
				}
				*value = saved
			}
			want, credential := "", ""
			switch action {
			case migrationScyllaRecommissionAuthorize:
				want, credential = "fixture-decision", scyllaRecommissionDecisionPasswordEnv
			case migrationScyllaRecommissionWorkerCheck:
				want, credential = "fixture-worker", scyllaRecommissionWorkerPasswordEnv
			}
			if password, err := settings.validateRecommission(action); err != nil || password != want {
				t.Fatalf("unexpected recommission credential selection: %v", err)
			}
			if credential != "" {
				// Keep the other credential present to catch accidental fallback.
				t.Setenv(credential, "")
				if password, err := settings.validateRecommission(action); err == nil || !strings.Contains(err.Error(), credential) || password != "" {
					t.Fatalf("missing %s did not block the operation", credential)
				}
			} else {
				t.Setenv(scyllaRecommissionDecisionPasswordEnv, "")
				t.Setenv(scyllaRecommissionWorkerPasswordEnv, "")
				if _, err := settings.validateRecommission(action); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestMySQLScyllaRecommissionCandidateExcludesAdminPassword(t *testing.T) {
	t.Setenv(scyllaOfflineEnv+"ADMIN_USERNAME", "offline_admin")
	t.Setenv(scyllaOfflineEnv+"ADMIN_PASSWORD", "fixture-admin")
	cfg := scylladb.ConnectionConfig{Password: "fixture-migration"}
	candidate := mysqlScyllaCandidateWithoutPassword(cfg)
	if candidate.Administrator.Username != "offline_admin" || candidate.Administrator.Password != "" {
		t.Fatal("recommission checks require only the administrator identity")
	}
	if mysqlScyllaCandidateConfig(cfg).Administrator.Password != "fixture-admin" {
		t.Fatal("catalog installation lost the isolated administrator credential")
	}
}
