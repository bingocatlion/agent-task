// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresMongoReturnSealReconcilesOnlyCommittedReceipt(t *testing.T) {
	ctx := t.Context()
	writer, peer := openPostgresCutoverReceiptFixtureAt(t, os.Getenv("MANTIS_POSTGRES_MONGO_RETURN_RECEIPTS_TEST_DSN"), "mantis_test_mongo_return_receipts")
	const tenant, owner = "mongo-return-team", "postgres-mongo-return-fixture-owner"
	at := time.Date(2025, 11, 3, 10, 0, 0, 0, time.UTC)
	image := storage.RuntimeArchive{
		Tenant: tenant, Root: strings.Repeat("a", 64), Revision: 1, StorageEpoch: 2,
		CatalogVersion: 30, ArchiveSHA256: strings.Repeat("b", 64), CommittedAt: at,
		Projects: []storage.RuntimeArchiveProject{{Project: storage.RuntimeProject{ID: "source-project", UnblockOn: "done"}}},
		Authority: storage.RuntimeArchiveAuthority{
			Agents: []storage.RuntimeArchiveAgent{{ID: "owner", Name: "Owner", Owner: true}},
			Credentials: []storage.RuntimeArchiveCredential{
				{ID: "owner", AgentID: "owner", Digest: credentialDigest(owner), Channel: storage.CredentialChannelBoth},
			},
		},
	}
	original := storage.MongoCutoverSource{SourceID: strings.Repeat("c", 32), TenantSHA256: strings.Repeat("d", 64), CatalogVersion: image.CatalogVersion, Epoch: 2}
	const forward, reverse = "mongo-forward", "mongo-return"
	staged, err := writer.StageMongoCutover(ctx, forward, image.ArchiveSHA256, original, image)
	if err != nil {
		t.Fatal(err)
	}
	proof := storage.MongoCutoverSeal{
		MongoCutoverTarget: storage.MongoCutoverTarget{Tenant: tenant, TargetID: staged.TargetID, Operation: forward, ManifestSHA256: image.ArchiveSHA256, Source: original},
		SealedEpoch:        3, SealedAt: at.Add(time.Minute),
	}
	if _, err := writer.ActivateMongoCutover(ctx, proof, owner, image); err != nil {
		t.Fatal(err)
	}
	frozen, err := writer.ChangeMongoReturnCutover(ctx, tenant, staged.TargetID, reverse, proof.SealedEpoch, true, owner)
	if err != nil || frozen.Phase != "return-frozen" || frozen.PostgresReturn == nil {
		t.Fatalf("could not freeze the original source: %v", err)
	}
	coordinates := *frozen.PostgresReturn
	source, err := writer.InspectMongoReturnSource(ctx, coordinates, owner, "")
	if err != nil || source.SourceSHA256 == "" {
		t.Fatalf("could not fingerprint the frozen source: %v", err)
	}
	targetID, targetDigest := strings.Repeat("e", 32), strings.Repeat("f", 64)
	verified := 0
	verify := func(_ context.Context, live storage.MongoReturnSource) (storage.MongoReturnReady, error) {
		verified++
		if !reflect.DeepEqual(live, source) {
			t.Fatal("destination verification received different frozen source coordinates")
		}
		return storage.MongoReturnReady{Format: storage.MongoReturnReadyFormat, SchemaVersion: image.CatalogVersion, TargetSHA256: targetDigest,
			Reservation: storage.MongoReturnReservation{Phase: "reserved", TargetID: targetID, ReservedAt: at,
				PostgresTargetID: coordinates.TargetID, Tenant: tenant, ReturnID: reverse, ReturnEpoch: coordinates.Epoch, SourceSHA256: source.SourceSHA256}}, nil
	}
	assertFenced := func() {
		t.Helper()
		_, err := peer.pool.Exec(ctx, "INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,'too-late','done')", tenant)
		var blocked *pgconn.PgError
		if !errors.As(err, &blocked) || blocked.Code != "55000" {
			t.Fatalf("the source database did not reject the write with its cutover fence: %v", err)
		}
	}
	unconfirmed, err := writer.sealMongoReturnOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, coordinates, owner, source.SourceSHA256, targetID, targetDigest, verify)
	assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
	if unconfirmed.ReturnSeal != nil {
		t.Fatal("an uncommitted command returned a seal")
	}
	stillFrozen, err := peer.CutoverTarget(ctx)
	if err != nil || !reflect.DeepEqual(stillFrozen, frozen) {
		t.Fatalf("rollback changed the source or returned a seal: %v", err)
	}
	assertFenced()

	var committed storage.CutoverStage
	lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
		var err error
		committed, err = peer.CutoverTarget(ctx)
		if err != nil || committed.Phase != "return-sealed" || committed.ReturnSeal == nil {
			t.Fatalf("peer could not see the committed source seal: %v", err)
		}
		assertFenced()
	}}
	recovered, err := writer.sealMongoReturnOn(ctx, lost, coordinates, owner, source.SourceSHA256, targetID, targetDigest, verify)
	if err != nil || !reflect.DeepEqual(recovered, committed) {
		t.Errorf("lost reply did not reconcile the committed source seal: %v", err)
	}
	replayed, err := peer.SealMongoReturn(ctx, coordinates, owner, source.SourceSHA256, targetID, targetDigest, verify)
	if err != nil || !reflect.DeepEqual(replayed, committed) || verified != 2 {
		t.Fatalf("recovery or replay invoked destination verification again: calls=%d, err=%v", verified, err)
	}
	seal, err := peer.ReadMongoReturnSeal(ctx, coordinates, owner)
	if err != nil || seal != *committed.ReturnSeal || seal.TargetID != "mongodb-"+targetID {
		t.Fatalf("the original owner read a different seal: %v", err)
	}
	_, err = peer.SealMongoReturn(ctx, coordinates, owner, source.SourceSHA256, strings.Repeat("a", 32), targetDigest, verify)
	assertPostgresReviewFault(t, err, "SOURCE_SEALED")
	_, err = peer.SealMongoReturn(ctx, coordinates, "different-valid-owner-token", source.SourceSHA256, targetID, targetDigest, verify)
	assertPostgresReviewFault(t, err, "FORBIDDEN")
	if _, err := peer.ChangeMongoReturnCutover(ctx, tenant, staged.TargetID, reverse, coordinates.Epoch, false, owner); err == nil {
		t.Fatal("the committed seal did not prevent source cancellation")
	}
}
