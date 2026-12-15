// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"flag"
	"io"
	"strings"
	"testing"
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
		{migrationScyllaRestoreVerify, false, false, false},
		{migrationScyllaReturnAuthorize, false, false, false},
		{migrationScyllaReconciliationStage, false, false, false},
	} {
		t.Run(test.action, func(t *testing.T) {
			if !isMySQLScyllaMigrationAction(test.action) {
				t.Fatal("not routed to the maintenance CLI")
			}
			for option, allowed := range map[string]bool{
				scyllaRecommissionRoleFlag:         test.recommission,
				scyllaVerifiedRestoreFlag:          test.recommission,
				scyllaVerifiedRecommissionPlanFlag: test.planDigest,
				scyllaRecommissionDecisionRoleFlag: test.decisionRole,
				scyllaReverseFormatFlag:            true,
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
		migrationScyllaRecommissionAuthorize, migrationScyllaRecommissionVerify} {
		t.Run(action, func(t *testing.T) {
			t.Setenv(scyllaRecommissionDecisionPasswordEnv, "fixture-decision")
			settings := scyllaReturnFlags{recommissionRole: "next_worker", verifiedRestore: strings.Repeat("a", 64)}
			required := map[string]*string{scyllaRecommissionRoleFlag: &settings.recommissionRole, scyllaVerifiedRestoreFlag: &settings.verifiedRestore}
			if action != migrationScyllaRecommissionPlan {
				settings.verifiedRecommissionPlan = strings.Repeat("b", 64)
				required[scyllaVerifiedRecommissionPlanFlag] = &settings.verifiedRecommissionPlan
			}
			if action == migrationScyllaRecommissionAuthorize || action == migrationScyllaRecommissionVerify {
				settings.decisionRole = "decision_writer"
				required[scyllaRecommissionDecisionRoleFlag] = &settings.decisionRole
			}
			for option, value := range required {
				saved := *value
				*value = ""
				if password, err := settings.validateRecommission(action); err == nil || !strings.Contains(err.Error(), option) || password != "" {
					t.Errorf("missing -%s did not block credential selection: %v", option, err)
				}
				*value = saved
			}
			want := ""
			if action == migrationScyllaRecommissionAuthorize {
				want = "fixture-decision"
			}
			if password, err := settings.validateRecommission(action); err != nil || password != want {
				t.Fatalf("unexpected decision credential selection: %v", err)
			}
			t.Setenv(scyllaRecommissionDecisionPasswordEnv, "")
			_, err := settings.validateRecommission(action)
			if action == migrationScyllaRecommissionAuthorize {
				if err == nil || !strings.Contains(err.Error(), scyllaRecommissionDecisionPasswordEnv) {
					t.Fatal("missing decision credential could fall through to verification")
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
