// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestMongoReturnBootstrap_RejectsChangedPhysicalID_WhenActivationWasRestored(t *testing.T) {
	// given
	gate := mongoReturnGate{
		Reservation: &storage.MongoReturnReservation{Tenant: "fixture", TargetID: "original"},
	}

	// when
	err := authorizeMongoReturnBootstrap(gate.Reservation, &storage.MongoReturnActivation{Reservation: *gate.Reservation}, "fixture", "restored")

	// then
	assertClaimFault(t, err, "STORAGE_FROZEN")
}
