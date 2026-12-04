// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"slices"
	"testing"
)

func TestEnrollmentApprovalMigrationRetainsDirectInvitation(t *testing.T) {
	ctx := t.Context()
	store, err := Open(t.TempDir()+"/legacy-enrollment.sqlite", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 36
	before, err := store.applyMigrations(ctx, scripts[:previousVersion])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "INSERT INTO projects(id) VALUES('legacy')"); err != nil {
		t.Fatal(err)
	}
	code := randomID("enroll_")
	if _, err := store.db.ExecContext(ctx, "INSERT INTO enrollments(code_hash,project,scope,expires) VALUES(?,'legacy','read',?)",
		hash(code), store.now().Add(enrollmentLifetime).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 37 || !slices.Equal(before.History, after.History[:previousVersion]) {
		t.Fatalf("the upgrade must preserve the previous ledger, got version %d: %v", after.Version, err)
	}
	issued, err := store.Enroll(ctx, EnrollInput{Code: code, Name: "Existing invite"})
	if err != nil || issued.Project != "legacy" || issued.Scope != "read" || issued.Token == "" {
		t.Fatalf("the pre-upgrade code must still redeem in direct mode: %v", err)
	}
}
