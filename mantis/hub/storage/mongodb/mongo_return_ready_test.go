// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import "testing"

func TestRequireMongoReturnCoverage_RejectsDeferredRows_WhenCatalogIsStaged(t *testing.T) {
	// given
	gate := mongoReturnGate{Catalog: &mongoReturnDataReceipt{Deferred: map[string]int64{"unmapped": 1}}}

	// when
	err := requireMongoReturnCoverage(gate)

	// then
	assertClaimFault(t, err, "CUTOVER_INCOMPLETE")
}
