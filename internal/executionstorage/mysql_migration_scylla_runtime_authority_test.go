// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"slices"
	"testing"
)

func TestScyllaMySQLRuntimeAuthorityBindsGrantAndTLSIdentity(t *testing.T) {
	ordinary, baseline := testScyllaMySQLOrdinaryReturnBaseline(t)
	decision, err := makeScyllaMySQLOrdinaryReturnDecision(ordinary, baseline)
	if err != nil {
		t.Fatal(err)
	}
	catalog := firstWriteTestCatalog()
	i := ScyllaMySQLFirstWriteGrantIntent{
		Ordinary: ordinary, VerifiedDecisionSHA256: testScyllaReceiptHash(t, decision), CatalogTables: catalog,
	}
	manifest, err := NewScyllaMySQLFirstWriteGrantManifest(ordinary, catalog)
	if err != nil {
		t.Fatal(err)
	}
	release, err := makeScyllaMySQLFirstWriteGrantRelease(scyllaFirstWriteOperation{intent: i, manifest: manifest}, decision)
	if err != nil {
		t.Fatal(err)
	}
	authorityIntent := ScyllaMySQLRuntimeAuthorityIntent{
		Grants: i, VerifiedGrantSHA256: testScyllaReceiptHash(t, release),
		TLSIdentitySHA256: scyllaMySQLRuntimeTLSIdentity("127.0.0.1", []byte("fixture candidate CA")),
	}
	authority, err := makeScyllaMySQLRuntimeAuthority(authorityIntent, release, decision)
	if err != nil || !authority.RuntimeWriterAuthorized || release.RuntimeWriterAuthorized ||
		authority.Binding != baseline.Binding || authority.VerifiedGrantSHA256 != authorityIntent.VerifiedGrantSHA256 ||
		authority.TLSIdentitySHA256 != authorityIntent.TLSIdentitySHA256 {
		t.Fatalf("unexpected runtime authority: %+v %v", authority, err)
	}
	if role := scyllaMySQLAuthorityRoleGrants(manifest.API); len(role.Tables) != len(manifest.API.Tables)+3 ||
		!slices.Equal(role.Tables[len(role.Tables)-2].Privileges, []string{"INSERT", "SELECT"}) {
		t.Fatal("API lacks the exact runtime journal profile")
	}
	if role := scyllaMySQLAuthorityRoleGrants(manifest.Worker); len(role.Tables) != len(manifest.Worker.Tables)+3 ||
		!slices.Equal(role.Tables[len(role.Tables)-2].Privileges, []string{"SELECT"}) {
		t.Fatal("Worker has incorrect first-dispatch journal authority")
	}
	badGrant := release
	badGrant.RuntimeWriterAuthorized = true
	if _, err := makeScyllaMySQLRuntimeAuthority(authorityIntent, badGrant, decision); err == nil {
		t.Fatal("accepted a modified SQL 064 grant")
	}
	changed := authorityIntent
	changed.TLSIdentitySHA256 = scyllaMySQLRuntimeTLSIdentity("other.example", []byte("fixture candidate CA"))
	other, err := makeScyllaMySQLRuntimeAuthority(changed, release, decision)
	if err != nil || testScyllaReceiptHash(t, other) == testScyllaReceiptHash(t, authority) {
		t.Fatal("different TLS endpoint did not produce a different runtime authority")
	}
}

func TestScyllaMySQLRuntimeAuthorityDispatchPhase(t *testing.T) {
	for _, tc := range []struct {
		phase                      string
		firstDispatch, startup, ok bool
	}{
		{ScyllaMySQLRuntimeFirstWrite, false, true, true},
		{ScyllaMySQLRuntimeFirstWrite, true, true, false},
		{ScyllaMySQLRuntimeFirstWrite, true, false, true},
		{ScyllaMySQLRuntimeResume, false, true, false},
		{ScyllaMySQLRuntimeResume, true, true, true},
		{ScyllaMySQLRuntimeResume, false, false, false},
		{"", true, false, false},
	} {
		if got := scyllaMySQLRuntimePhaseAllows(tc.phase, tc.firstDispatch, tc.startup); got != tc.ok {
			t.Errorf("phase %+v returned %v", tc, got)
		}
	}
}

func TestScyllaMySQLRuntimePostWriteCatalogUsesOrdinaryClockPrecision(t *testing.T) {
	for _, column := range []struct {
		table, name string
		accepted    bool
	}{
		{"run_asset_pins", "created_at", true},
		{"engine_instances", "heartbeat_at", true},
		{"engine_instances", "lease_until", true},
		{"runs", "created_at", false},
		{"run_artifacts", "created_at", false},
	} {
		if got := compatibleMySQLReverseRelationColumn(column.table, column.name, "d", "datetime", "datetime(3)", "", 3); got != column.accepted {
			t.Errorf("%s.%s: DATETIME(3) accepted=%t, want %t", column.table, column.name, got, column.accepted)
		}
	}
}
