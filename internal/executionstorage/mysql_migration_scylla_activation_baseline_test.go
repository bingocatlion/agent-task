// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import "testing"

func TestScyllaMySQLActivationBaselineInsertGrant(t *testing.T) {
	const database = "candidate"
	baseline := quoteMySQLReverseName(database) + "." + quoteMySQLReverseName(scyllaMySQLActivationBaselineTable)
	for _, tc := range []struct {
		privileges, target string
		allowed            bool
	}{
		{"INSERT", baseline, true},
		{"SELECT, INSERT", baseline, true},
		{"INSERT, UPDATE", baseline, false},
		{"INSERT, DELETE", baseline, false},
		{"INSERT", "`other`." + quoteMySQLReverseName(scyllaMySQLActivationBaselineTable), false},
		{"INSERT", "`candidate`.*", false},
		{"INSERT", "`candidate`.`projects`", false},
		{"INSERT", "`candidate`." + quoteMySQLReverseName(recoveryGrantTable), false},
		{"INSERT", "`candidate`." + quoteMySQLReverseName(recoveryReceiptTable), false},
		{"INSERT", "`candidate`." + quoteMySQLReverseName(scyllaMySQLReturnJournal), false},
	} {
		if got := scyllaMySQLActivationInsertGrant(tc.privileges, tc.target, database, scyllaMySQLActivationBaselineTable); got != tc.allowed {
			t.Errorf("baseline grant %q on %q = %t, want %t", tc.privileges, tc.target, got, tc.allowed)
		}
	}
}
