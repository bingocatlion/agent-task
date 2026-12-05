// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoReturnSealRequest_RejectsOriginalMongoID_WhenReadinessPointsAtFormerWriter(t *testing.T) {
	// given
	original := strings.Repeat("a", 32)
	expected := storage.CutoverReturn{Tenant: "fixture", TargetID: "postgres-fixture", CutoverID: "return-fixture", Epoch: 4}
	request := storage.MongoReturnReady{Format: storage.MongoReturnReadyFormat, SchemaVersion: 29,
		Reservation: storage.MongoReturnReservation{Phase: "reserved", TargetID: original, Tenant: expected.Tenant,
			PostgresTargetID: expected.TargetID, ReturnID: expected.CutoverID, ReturnEpoch: expected.Epoch,
			SourceSHA256: strings.Repeat("b", 64), ReservedAt: time.Unix(1, 0)}, TargetSHA256: strings.Repeat("c", 64)}
	source := storage.MongoReturnSource{PostgresReturn: expected, SourceSHA256: request.Reservation.SourceSHA256,
		MongoSeal: storage.MongoCutoverSeal{MongoCutoverTarget: storage.MongoCutoverTarget{Source: storage.MongoCutoverSource{SourceID: original}}}}

	// when
	err := matchMongoReturnSealReady(request, source, original, request.TargetSHA256)

	// then
	var got *storage.TaskClaimError
	if !errors.As(err, &got) || got.Code != "TARGET_MISMATCH" {
		t.Fatalf("got %v, want TARGET_MISMATCH", err)
	}
}
