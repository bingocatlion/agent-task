// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"strings"
	"testing"

	"agentflow/migrations"
)

func testScyllaMySQLOrdinaryReturnBaseline(t *testing.T) (ScyllaMySQLOrdinaryReturnIntent, ScyllaMySQLActivationBaseline) {
	t.Helper()
	digest := strings.Repeat("a", 64)
	source := ScyllaMySQLReverseSourceProof{
		ProjectID: "project", ForwardBatchID: "batch", Keyspace: "target",
		OriginalMySQLIdentitySHA256: digest, OriginalMySQLSHA256: digest, ScyllaCandidateSHA256: digest,
		AuthorizationSHA256: digest, FenceSHA256: digest, SourceSHA256: digest, NativeEvidenceSHA256: digest,
	}
	intent := ScyllaMySQLOrdinaryReturnIntent{
		Baseline: ScyllaMySQLActivationBaselineIntent{
			Return: ScyllaMySQLReturnIntent{
				Stage: ScyllaMySQLReverseCandidateIntent{
					Source: source,
					Candidate: MySQLReverseCandidate{ServerUUID: "11111111-2222-4333-8444-555555555555",
						Database: "candidate", WriterAccount: "stage@%", ReaderAccount: "reader@%"},
				},
				VerifiedStageSHA256: digest, VerifiedReconciliationSHA256: digest,
				OperatorAccount: "operator@%", RuntimeAccount: "recovery@%", ScyllaAuditor: "scylla_reader",
			},
			VerifiedRecoverySHA256: digest, ProspectiveRuntime: "prospective_worker@%",
		},
		ProspectiveAPI: "prospective_api@%",
	}
	baseline := ScyllaMySQLActivationBaseline{
		Kind: "scylladb-mysql-activation-baseline", Version: 1, Binding: intent.Baseline.Return.Binding(),
		ProspectiveRuntime: intent.Baseline.ProspectiveRuntime, VerifiedRecoverySHA256: digest,
		RecoveryOperationSHA256: digest, SourceBindingSHA256: digest, OriginalMySQLSHA256: digest,
		NativeSnapshotSHA256: digest, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaActivationBaselineRelease),
	}
	intent.VerifiedBaselineSHA256 = testScyllaReceiptHash(t, baseline)
	return intent, baseline
}

func testScyllaReceiptHash(t *testing.T, value any) string {
	t.Helper()
	sha, err := mysqlReverseReceiptSHA256(value)
	if err != nil {
		t.Fatal(err)
	}
	return sha
}

func TestScyllaMySQLOrdinaryReturnDecisionBindsVerifiedBaseline(t *testing.T) {
	intent, baseline := testScyllaMySQLOrdinaryReturnBaseline(t)
	decision, err := makeScyllaMySQLOrdinaryReturnDecision(intent, baseline)
	if err != nil || decision.State != "prepared" || decision.RuntimeWriterAuthorized ||
		decision.Baseline != baseline || decision.VerifiedBaselineSHA256 != intent.VerifiedBaselineSHA256 ||
		decision.ProspectiveAPI != intent.ProspectiveAPI || decision.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaOrdinaryReturnRelease) {
		t.Fatalf("unexpected prepared decision: %+v %v", decision, err)
	}
	if again, err := makeScyllaMySQLOrdinaryReturnDecision(intent, baseline); err != nil || again != decision {
		t.Fatalf("same preparation did not reproduce its decision: %v", err)
	}

	for _, tc := range []struct {
		name   string
		change func(*ScyllaMySQLOrdinaryReturnIntent, *ScyllaMySQLActivationBaseline)
	}{
		{"missing digest", func(i *ScyllaMySQLOrdinaryReturnIntent, _ *ScyllaMySQLActivationBaseline) {
			i.VerifiedBaselineSHA256 = ""
		}},
		{"changed archive", func(_ *ScyllaMySQLOrdinaryReturnIntent, b *ScyllaMySQLActivationBaseline) {
			b.NativeSnapshotSHA256 = strings.Repeat("b", 64)
		}},
		{"another project", func(i *ScyllaMySQLOrdinaryReturnIntent, _ *ScyllaMySQLActivationBaseline) {
			i.Baseline.Return.Stage.Source.ProjectID = "other"
		}},
		{"another operation", func(i *ScyllaMySQLOrdinaryReturnIntent, _ *ScyllaMySQLActivationBaseline) {
			i.Baseline.VerifiedRecoverySHA256 = strings.Repeat("b", 64)
		}},
		{"baseline claimed runtime authorization", func(i *ScyllaMySQLOrdinaryReturnIntent, b *ScyllaMySQLActivationBaseline) {
			b.RuntimeWriterAuthorized = true
			i.VerifiedBaselineSHA256 = testScyllaReceiptHash(t, *b)
		}},
		{"changed release independently rehashed", func(i *ScyllaMySQLOrdinaryReturnIntent, b *ScyllaMySQLActivationBaseline) {
			b.ReleaseSHA256 = strings.Repeat("b", 64)
			i.VerifiedBaselineSHA256 = testScyllaReceiptHash(t, *b)
		}},
		{"API shares Worker user at another host", func(i *ScyllaMySQLOrdinaryReturnIntent, _ *ScyllaMySQLActivationBaseline) {
			i.ProspectiveAPI = "prospective_worker@localhost"
		}},
		{"API shares control user at another host", func(i *ScyllaMySQLOrdinaryReturnIntent, _ *ScyllaMySQLActivationBaseline) {
			i.ProspectiveAPI = "operator@localhost"
		}},
		{"Worker shares recovery user at another host", func(i *ScyllaMySQLOrdinaryReturnIntent, b *ScyllaMySQLActivationBaseline) {
			i.Baseline.ProspectiveRuntime = "recovery@localhost"
			b.ProspectiveRuntime = i.Baseline.ProspectiveRuntime
			i.VerifiedBaselineSHA256 = testScyllaReceiptHash(t, *b)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i, b := intent, baseline
			tc.change(&i, &b)
			if got, err := makeScyllaMySQLOrdinaryReturnDecision(i, b); err == nil || got != (ScyllaMySQLOrdinaryReturnDecision{}) {
				t.Fatalf("accepted changed preparation evidence: %+v %v", got, err)
			}
		})
	}
}

func TestScyllaMySQLOrdinaryReturnGrantsStayScoped(t *testing.T) {
	userCols := append([]string{"User", "Account_locked", "Host"}, scyllaOrdinaryGlobalPrivileges...)
	userGrant := "SELECT (" + strings.Join(userCols, ", ") + ")"
	for _, tc := range []struct {
		privileges, object string
		want               bool
	}{
		{userGrant, "`mysql`.`user`", true},
		{strings.TrimSuffix(userGrant, ")") + ", authentication_string)", "`mysql`.`user`", false},
		{"SELECT", "`mysql`.`user`", false},
		{"SELECT (User)", "`mysql`.`global_grants`", true},
		{"SELECT (`User`)", "`mysql`.`global_grants`", true},
		{"SELECT (```User```)", "`mysql`.`global_grants`", false},
		{"SELECT (User)", "`mysql`.```global_grants```", false},
		{"SELECT (User, Priv)", "`mysql`.`global_grants`", false},
		{"SELECT (From_user, To_user)", "`mysql`.`role_edges`", true},
		{"SELECT (User), INSERT", "`mysql`.`global_grants`", false},
		{"SELECT (User)", "`mysql`.`password_history`", false},
	} {
		if got := scyllaOrdinaryReturnMetadataGrant(tc.privileges, tc.object); got != tc.want {
			t.Errorf("metadata grant %q on %q = %v, want %v", tc.privileges, tc.object, got, tc.want)
		}
	}
	for _, table := range []string{scyllaMySQLOrdinaryReturnTable, scyllaMySQLActivationBaselineTable, recoveryGrantTable, scyllaMySQLReturnJournal, "projects"} {
		target := "`candidate`." + quoteMySQLReverseName(table)
		if got := scyllaMySQLActivationInsertGrant("INSERT", target, "candidate", scyllaMySQLOrdinaryReturnTable); got != (table == scyllaMySQLOrdinaryReturnTable) {
			t.Errorf("decision operator INSERT on %q = %v", table, got)
		}
		if scyllaMySQLActivationInsertGrant("INSERT, UPDATE", target, "candidate", scyllaMySQLOrdinaryReturnTable) {
			t.Errorf("decision operator can update %q", table)
		}
	}
}
