// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestScyllaFamilyRuntimeJournalHasOneTerminal(t *testing.T) {
	pin := strings.Repeat("a", 64)
	applied := ScyllaMySQLFamilyMaterializationReceipt{Kind: familyMaterializationKind, Version: 1, StageSHA256: pin, AppliedAt: time.Now().UTC()}
	materialization, err := mysqlReverseReceiptSHA256(applied)
	if err != nil {
		t.Fatal(err)
	}
	authority := ScyllaMySQLFamilyRuntimeAuthority{Kind: scyllaFamilyRuntimeAuthorityKind, Version: 1, StageSHA256: pin,
		CandidateIdentitySHA256: pin, SourceFenceSHA256: pin, MaterializationSHA256: materialization, RetainedHistorySHA256: pin,
		GrantManifestSHA256: pin, TLSIdentitySHA256: pin, APIAccount: "execution_api@%", WorkerAccount: "execution_worker@%",
		AuthorizedAt: applied.AppliedAt.Add(time.Second)}
	rolledBack := applied
	rolledBack.RolledBackAt = authority.AuthorizedAt
	encode := func(value any) []byte {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, tt := range []struct {
		name           string
		first, refused any
	}{
		{"authorize-before-rollback", authority, rolledBack},
		{"rollback-before-authorization", rolledBack, authority},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var journal scyllaFamilyMaterializationJournal
			if err := journal.readSlot(1, encode(applied)); err != nil {
				t.Fatal(err)
			}
			if err := journal.readSlot(2, encode(tt.first)); err != nil {
				t.Fatal(err)
			}
			original := journal
			if err := journal.readSlot(2, encode(tt.refused)); err == nil || journal != original {
				t.Fatal("journal accepted a second terminal decision")
			}
		})
	}
	journal := scyllaFamilyMaterializationJournal{applied: applied}
	authority.MaterializationSHA256 = pin
	if err := journal.readSlot(2, encode(authority)); !errors.Is(err, ErrScyllaMySQLFamilyRuntimeAuthority) || journal.authority.Kind != "" {
		t.Fatal("journal accepted an authority for a different materialization")
	}
}

func TestScyllaFamilyRuntimeGrantsKeepJournalReadOnly(t *testing.T) {
	candidate := MySQLReverseCandidate{ServerUUID: "ac85c81a-72fd-4fca-8c31-91c95bdc7e0e", Database: "candidate",
		WriterAccount: "maintenance@%", ReaderAccount: "auditor@%"}
	intent := ScyllaMySQLFamilyRuntimeIntent{APIAccount: "execution_api@%", WorkerAccount: "execution_worker@%"}
	for _, profile := range []map[string][]string{firstWriteSharedMutations, firstWriteAPIMutations, firstWriteWorkerMutations} {
		for table := range profile {
			intent.CatalogTables = append(intent.CatalogTables, table)
		}
	}
	if _, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, candidate); !errors.Is(err, ErrScyllaMySQLFamilyRuntimeAuthority) {
		t.Fatalf("runtime grant plan without checkpoint storage: %v", err)
	}
	intent.CatalogTables = append(intent.CatalogTables, "run_workspace_checkpoints", "run_workspace_checkpoint_chunks")
	if _, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, candidate); !errors.Is(err, ErrScyllaMySQLFamilyRuntimeAuthority) {
		t.Fatalf("runtime grant plan without project Runner preferences: %v", err)
	}
	intent.CatalogTables = append(intent.CatalogTables, "user_project_runner_prefs")
	plan, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, candidate)
	if err != nil {
		t.Fatal(err)
	}
	assertGrant := func(grants ScyllaMySQLFirstWriteRoleGrants, table string, privileges ...string) {
		t.Helper()
		i := slices.IndexFunc(grants.Tables, func(grant ScyllaMySQLFirstWriteTableGrant) bool { return grant.Table == table })
		if i < 0 || !slices.Equal(grants.Tables[i].Privileges, privileges) {
			t.Fatalf("%s grant differs for %s", grants.Role, table)
		}
	}
	assertGrant(plan.API, ScyllaMySQLFamilyReturnRowsTable, "SELECT")
	assertGrant(plan.Worker, ScyllaMySQLFamilyReturnRowsTable, "SELECT")
	assertGrant(plan.API, "run_dispatch_keys", "INSERT", "SELECT", "UPDATE")
	assertGrant(plan.Worker, "run_dispatch_keys", "SELECT")
	assertGrant(plan.Worker, "engine_instances", "DELETE", "INSERT", "SELECT", "UPDATE")
	assertGrant(plan.API, "run_workspace_checkpoints", "SELECT")
	assertGrant(plan.API, "run_workspace_checkpoint_chunks", "SELECT")
	assertGrant(plan.Worker, "run_workspace_checkpoints", "INSERT", "SELECT", "UPDATE")
	assertGrant(plan.Worker, "run_workspace_checkpoint_chunks", "DELETE", "INSERT", "SELECT")
	assertGrant(plan.API, "user_project_runner_prefs", "DELETE", "SELECT")
	assertGrant(plan.Worker, "user_project_runner_prefs", "SELECT")
	pin := strings.Repeat("a", 64)
	applied := ScyllaMySQLFamilyMaterializationReceipt{Kind: familyMaterializationKind, Version: 1, StageSHA256: pin, AppliedAt: time.Now().UTC()}
	materialization, err := mysqlReverseReceiptSHA256(applied)
	if err != nil {
		t.Fatal(err)
	}
	grantSHA, err := mysqlReverseReceiptSHA256(plan)
	if err != nil {
		t.Fatal(err)
	}
	identity := mysqlReverseCandidateIdentity(candidate)
	journal := scyllaFamilyMaterializationJournal{applied: applied, authority: ScyllaMySQLFamilyRuntimeAuthority{
		Kind: scyllaFamilyRuntimeAuthorityKind, Version: 1, StageSHA256: pin, CandidateIdentitySHA256: identity, SourceFenceSHA256: pin,
		MaterializationSHA256: materialization, RetainedHistorySHA256: pin, GrantManifestSHA256: grantSHA, TLSIdentitySHA256: pin,
		APIAccount: intent.APIAccount, WorkerAccount: intent.WorkerAccount, AuthorizedAt: applied.AppliedAt.Add(time.Second),
	}}
	authoritySHA, err := mysqlReverseReceiptSHA256(journal.authority)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range []struct {
		name, role, account, tls, candidate string
		want                                error
	}{
		{"api", "api", intent.APIAccount, pin, identity, nil},
		{"worker", "worker", intent.WorkerAccount, pin, identity, nil},
		{"role crossed", "api", intent.WorkerAccount, pin, identity, ErrScyllaMySQLRuntimeSession},
		{"changed TLS", "api", intent.APIAccount, strings.Repeat("b", 64), identity, ErrScyllaMySQLFamilyRuntimeAuthority},
		{"different server", "api", intent.APIAccount, pin, strings.Repeat("b", 64), ErrScyllaMySQLFamilyRuntimeAuthority},
	} {
		t.Run(attempt.name, func(t *testing.T) {
			grant, err := scyllaMySQLFamilyRuntimeRole(journal, attempt.role, authoritySHA, attempt.tls, attempt.candidate, attempt.account, intent.CatalogTables)
			if !errors.Is(err, attempt.want) || attempt.want == nil && (grant.Role != attempt.role || grant.Account != attempt.account) {
				t.Fatalf("runtime role returned %q with %v, want %v", grant.Role, err, attempt.want)
			}
		})
	}
	previous := plan
	previous.Version = 2
	previous.API.Tables = slices.Clone(plan.API.Tables)
	for i, table := range previous.API.Tables {
		if table.Table == "user_project_runner_prefs" {
			previous.API.Tables[i].Privileges = []string{"SELECT"}
		}
	}
	legacy := journal
	legacy.authority.GrantManifestSHA256, err = mysqlReverseReceiptSHA256(previous)
	if err != nil {
		t.Fatal(err)
	}
	legacySHA, err := mysqlReverseReceiptSHA256(legacy.authority)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scyllaMySQLFamilyRuntimeRole(legacy, "api", legacySHA, pin, identity, intent.APIAccount, intent.CatalogTables); !errors.Is(err, ErrScyllaMySQLFamilyRuntimeAuthority) {
		t.Fatalf("old Runner sharing read-only authority was unexpectedly accepted: %v", err)
	}
	slices.Reverse(intent.CatalogTables)
	reversed, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, candidate)
	originalSHA, originalErr := mysqlReverseReceiptSHA256(plan)
	reversedSHA, reversedErr := mysqlReverseReceiptSHA256(reversed)
	if err != nil || originalErr != nil || reversedErr != nil || originalSHA != reversedSHA {
		t.Fatal("grant manifest changed with input table order")
	}
	intent.WorkerAccount = "execution_api@localhost"
	if _, err := PlanScyllaMySQLFamilyRuntimeGrants(intent, candidate); !errors.Is(err, ErrScyllaMySQLFamilyRuntimeAuthority) {
		t.Fatal("grant plan accepted the same login name for both services")
	}
}
