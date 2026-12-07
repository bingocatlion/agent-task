// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const sqliteCutoverFixtureTenant = "cutover-team"
const sqliteCutoverFixtureOwner = "postgres-sqlite-cutover-fixture-owner"

func TestPostgresSQLiteCutoverReconcilesAuthority(t *testing.T) {
	writer, peer := openPostgresCutoverReceiptFixture(t)
	key, source, coordinate, proof := preparePostgresCutoverReceiptFixture(t, writer, peer)
	ctx := t.Context()

	t.Run("unconfirmed activation keeps the target fenced", func(t *testing.T) {
		ctx := t.Context()
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		out, err := writer.activateCutoverOn(ctx, lost, key.Tenant, proof.TargetID, sqliteCutoverFixtureOwner, coordinate, proof)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.Activation != nil {
			t.Fatal("uncommitted activation returned write authority")
		}
		current, err := peer.CutoverTarget(ctx)
		if err != nil || current.Phase != "staged" || current.Activation != nil {
			t.Fatalf("failed activation released the staged fence: %+v, %v", current, err)
		}
		_, err = peer.pool.Exec(ctx, "INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,'before-activation','done')", key.Tenant)
		var problem *pgconn.PgError
		if !errors.As(err, &problem) || problem.Code != "55000" {
			t.Fatalf("the staged target did not reject a physical write: %v", err)
		}
	})

	t.Run("activation reconciles committed authority and preserves subsequent writes", func(t *testing.T) {
		ctx := t.Context()
		activated := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.CutoverStage, error) {
			return s.activateCutoverOn(ctx, pool, key.Tenant, proof.TargetID, sqliteCutoverFixtureOwner, coordinate, proof)
		}, func(prior storage.CutoverStage) {
			if prior.Activation == nil || prior.Phase != "active" {
				t.Fatalf("peer did not confirm the committed activation: %+v", prior)
			}
			if _, err := peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "after-activation"}, sqliteCutoverFixtureOwner, "done"); err != nil {
				t.Fatal(err)
			}
		})
		if activated.Activation == nil || activated.Activation.TargetID != proof.TargetID ||
			!activated.Activation.SourceSealedAt.Equal(proof.SealedAt) || activated.Phase != "active" {
			t.Fatalf("activation receipt did not identify the sealed SQLite handoff: %+v", activated)
		}
	})
	state, err := source.Cutover(ctx)
	if err != nil || state.Seal == nil || *state.Seal != proof {
		t.Fatalf("original SQLite seal changed: %+v, %v", state, err)
	}

	returnEpoch := verifyPostgresCutoverResumption(t, writer, peer, key, proof.TargetID, coordinate.Epoch)
	verifyFrozenPlan, returnKeys := preparePostgresFrozenPlanReplay(t, writer, peer, key, sqliteCutoverFixtureOwner)
	verifyFrozenKnowledge := preparePostgresFrozenKnowledgeReplay(t, writer, peer, key, sqliteCutoverFixtureOwner)

	t.Run("return seal reconciles the committed destination and allows one writer", func(t *testing.T) {
		ctx := t.Context()
		const operation = "postgres-to-sqlite"
		var frozen storage.CutoverStage
		if !t.Run("freeze reconciles the committed epoch and physical fence", func(t *testing.T) {
			ctx := t.Context()
			frozen = recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.CutoverStage, error) {
				return s.changeReturnCutoverOn(ctx, pool, key.Tenant, proof.TargetID, operation, returnEpoch, true, false, "")
			}, func(prior storage.CutoverStage) {
				if prior.Phase != "return-frozen" || prior.PostgresReturn == nil || prior.PostgresReturn.Epoch != returnEpoch+1 {
					t.Fatalf("peer could not confirm the original frozen epoch: %+v", prior)
				}
				_, err := peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "frozen-before-readback"}, sqliteCutoverFixtureOwner, "done")
				assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
			})
		}) {
			t.FailNow()
		}
		t.Run("frozen source replays only committed OpenSpec work", verifyFrozenPlan)
		t.Run("frozen knowledge receipts ignore the project writer lock", verifyFrozenKnowledge)
		dir := t.TempDir()
		destination := openCutoverSQLiteDatabase(t, filepath.Join(dir, "return.sqlite"))
		target := sqlite.NewSchema(destination, nil)
		graphs := filepath.Join(dir, "graphs")
		// The storage test supplies the serialization callback normally provided by Hub.
		encodePublication := func(publication storage.RuntimePlanPublication) (string, error) {
			body, err := json.Marshal(struct {
				ImportID    string                 `json:"import_id"`
				PlanVersion int64                  `json:"plan_version"`
				Tasks       []storage.RuntimeTask  `json:"tasks"`
				Documents   []storage.DocumentMeta `json:"documents"`
			}{publication.ImportID, publication.PlanVersion, publication.Tasks, publication.Documents})
			return string(body), err
		}
		err := writer.ReadReturnImage(ctx, key.Tenant, proof.TargetID, operation, frozen.PostgresReturn.Epoch, func(image storage.ReturnImage) error {
			_, err := target.StageReturn(ctx, image, returnKeys, graphs, encodePublication, nil)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := destination.ExecContext(ctx, "INSERT INTO projects(id) VALUES('too-early')"); !sqlite.IsCutoverWriteBlocked(err) {
			t.Fatalf("SQLite destination accepted writes before PostgreSQL sealed: %v", err)
		}
		projections := 0
		reproject := func(image storage.ReturnImage) (string, error) {
			projections++
			auditDir := t.TempDir()
			audit := sqlite.NewSchema(openCutoverSQLiteDatabase(t, filepath.Join(auditDir, "audit.sqlite")), nil)
			stage, err := audit.StageReturn(ctx, image, returnKeys, filepath.Join(auditDir, "graphs"), encodePublication, nil)
			return stage.SourceSHA256, err
		}
		t.Run("unconfirmed return seal keeps both stores fenced", func(t *testing.T) {
			err := target.PrepareReturnSeal(ctx, sqliteCutoverFixtureOwner, returnKeys, graphs, func(stage storage.ReturnStage, witness string) error {
				lost := runnerCommitLoss{transactionStarter: writer.pool}
				out, err := writer.sealReturnOn(ctx, lost, stage, witness, reproject)
				assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
				if out.ReturnSeal != nil {
					t.Fatal("uncommitted seal authorized the SQLite destination")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			current, err := peer.CutoverTarget(ctx)
			if err != nil || current.Phase != "return-frozen" || current.ReturnSeal != nil {
				t.Fatalf("unconfirmed seal changed the source authority: %+v, %v", current, err)
			}
			if _, err := destination.ExecContext(ctx, "INSERT INTO projects(id) VALUES('unconfirmed-return')"); !sqlite.IsCutoverWriteBlocked(err) {
				t.Fatalf("unconfirmed seal made SQLite writable: %v", err)
			}
			_, err = peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "source-still-frozen"}, sqliteCutoverFixtureOwner, "done")
			assertPostgresReviewFault(t, err, "STORAGE_FROZEN")
		})
		err = target.PrepareReturnSeal(ctx, sqliteCutoverFixtureOwner, returnKeys, graphs, func(stage storage.ReturnStage, witness string) error {
			original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.CutoverStage, error) {
				return s.sealReturnOn(ctx, pool, stage, witness, reproject)
			}, func(storage.CutoverStage) {})
			if original.ReturnSeal == nil || !original.ReturnSeal.Matches(stage, witness) || original.Phase != "return-sealed" || projections != 2 {
				t.Fatalf("return recovery did not confirm the prepared SQLite destination: %+v", original)
			}
			_, err := peer.SealReturn(ctx, stage, strings.Repeat("0", 64), reproject)
			if err == nil {
				t.Fatal("a different witness was accepted for the already sealed epoch")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.ChangeReturnCutover(ctx, key.Tenant, proof.TargetID, operation, frozen.PostgresReturn.Epoch, false); err == nil {
			t.Fatal("committed PostgreSQL seal allowed the source to resume writing")
		}
		if _, err := target.ActivateReturn(ctx, sqliteCutoverFixtureOwner, returnKeys, graphs, func(expected storage.CutoverReturn) (storage.ReturnSeal, error) {
			return peer.ReadReturnSeal(ctx, expected)
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := destination.ExecContext(ctx, "INSERT INTO projects(id) VALUES('after-return')"); err != nil {
			t.Fatalf("sealed SQLite destination could not accept writes: %v", err)
		}
		if _, err := peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "two-writers"}, sqliteCutoverFixtureOwner, "done"); err == nil {
			t.Fatal("PostgreSQL accepted a write after SQLite activated")
		}
	})
}

func verifyPostgresCutoverResumption(t *testing.T, writer, peer *Schema, key storage.ProjectKey, targetID string, epoch int64) int64 {
	t.Helper()
	const operation = "return-cancelled"
	if !t.Run("unconfirmed freeze preserves current write authority", func(t *testing.T) {
		ctx := t.Context()
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		out, err := writer.changeReturnCutoverOn(ctx, lost, key.Tenant, targetID, operation, epoch, true, false, "")
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.PostgresReturn != nil {
			t.Fatal("uncommitted freeze returned a transition receipt")
		}
		current, err := peer.CutoverTarget(ctx)
		if err != nil || current.Phase != "active" || current.PostgresReturn != nil {
			t.Fatalf("unconfirmed freeze changed the original authority: %+v, %v", current, err)
		}
		if _, err := peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "unconfirmed-freeze"}, sqliteCutoverFixtureOwner, "done"); err != nil {
			t.Fatal(err)
		}
	}) {
		t.FailNow()
	}
	if !t.Run("abort reconciles the committed resumption", func(t *testing.T) {
		ctx := t.Context()
		frozen, err := writer.ChangeReturnCutover(ctx, key.Tenant, targetID, operation, epoch, true)
		if err != nil || frozen.PostgresReturn == nil {
			t.Fatalf("freeze for abort: %+v, %v", frozen, err)
		}
		resumed := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.CutoverStage, error) {
			return s.changeReturnCutoverOn(ctx, pool, key.Tenant, targetID, operation, frozen.PostgresReturn.Epoch, false, false, "")
		}, func(prior storage.CutoverStage) {
			if prior.Phase != "active" || prior.PostgresReturn == nil || prior.PostgresReturn.Phase != "aborted" {
				t.Fatalf("peer did not confirm restored PostgreSQL authority: %+v", prior)
			}
			if _, err := peer.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "after-abort"}, sqliteCutoverFixtureOwner, "done"); err != nil {
				t.Fatal(err)
			}
		})
		if resumed.PostgresReturn == nil || resumed.PostgresReturn.Epoch != epoch+2 {
			t.Fatalf("cancel advanced an unexpected epoch: %+v", resumed)
		}
	}) {
		t.FailNow()
	}
	epoch += 2
	if !t.Run("superseded freeze does not replay write authority", func(t *testing.T) {
		ctx := t.Context()
		const superseded = "return-superseded"
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			if _, err := peer.ChangeReturnCutover(ctx, key.Tenant, targetID, superseded, epoch+1, false); err != nil {
				t.Fatal(err)
			}
		}}
		out, err := writer.changeReturnCutoverOn(ctx, lost, key.Tenant, targetID, superseded, epoch, true, false, "")
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.PostgresReturn != nil {
			t.Fatal("a superseded freeze returned a receipt for the old epoch")
		}
		if _, err := peer.ChangeReturnCutover(ctx, key.Tenant, targetID, superseded, epoch, true); err == nil {
			t.Fatal("replaying the old freeze moved the current fence")
		}
		current, err := peer.CutoverTarget(ctx)
		if err != nil || current.Phase != "active" || current.PostgresReturn == nil ||
			current.PostgresReturn.Phase != "aborted" || current.PostgresReturn.Epoch != epoch+2 {
			t.Fatalf("old freeze changed newer authority: %+v, %v", current, err)
		}
	}) {
		t.FailNow()
	}
	return epoch + 2
}

func openCutoverSQLiteDatabase(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := sqlite.NewSchema(db, nil).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

func openPostgresCutoverReceiptFixture(t *testing.T) (*Schema, *Schema) {
	t.Helper()
	return openPostgresCutoverReceiptFixtureAt(t, os.Getenv("MANTIS_POSTGRES_CUTOVER_RECEIPTS_TEST_DSN"), "mantis_test_cutover_receipts")
}

func openPostgresCutoverReceiptFixtureAt(t *testing.T, dsn, expectedDatabase string) (*Schema, *Schema) {
	t.Helper()
	ctx := t.Context()
	if dsn == "" {
		t.Fatal("the cutover receipt test requires an isolated PostgreSQL TLS fixture")
	}
	connect := func(id string) *Schema {
		t.Helper()
		s, err := Open(ctx, dsn, Options{InstanceID: id})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	writer, peer := connect("cutover-receipt-a"), connect("cutover-receipt-b")
	var database string
	var empty, tls bool
	err := writer.pool.QueryRow(ctx, `SELECT current_database(), to_regnamespace('mantis') IS NULL,
		(SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid=pg_backend_pid())`).Scan(&database, &empty, &tls)
	if err != nil || database != expectedDatabase || !empty || !tls {
		t.Fatalf("cutover receipt test needs a fresh dedicated PostgreSQL TLS fixture: %v", err)
	}
	if _, err := writer.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return writer, peer
}

func preparePostgresCutoverReceiptFixture(t *testing.T, writer, peer *Schema) (storage.ProjectKey, sqlite.Schema, storage.SnapshotCutover, storage.CutoverSeal) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	db := openCutoverSQLiteDatabase(t, filepath.Join(dir, "source.sqlite"))
	source := sqlite.NewSchema(db, nil)
	key := storage.ProjectKey{Tenant: sqliteCutoverFixtureTenant, Project: "source-project"}
	if _, err := db.ExecContext(ctx, "INSERT INTO projects(id) VALUES(?)", key.Project); err != nil {
		t.Fatal(err)
	}
	frozen, err := source.ChangeCutover(ctx, "freeze", "sqlite-to-postgres", 1)
	if err != nil {
		t.Fatal(err)
	}
	coordinate := storage.SnapshotCutover{CutoverID: frozen.CutoverID, Epoch: frozen.Epoch}
	backup := filepath.Join(dir, "snapshot.sqlite")
	if err := sqlite.Export(ctx, db, backup); err != nil {
		t.Fatal(err)
	}
	bytes, err := os.ReadFile(backup)
	if err != nil {
		t.Fatal(err)
	}
	image, err := sqlite.InspectImage(ctx, backup)
	if err != nil {
		t.Fatal(err)
	}
	defer image.Close()
	projection, err := sqlite.ProjectCutoverImage(ctx, image, key.Tenant, "", filepath.Join(dir, "graphs"))
	if err != nil {
		t.Fatal(err)
	}
	digest := credentialDigest(string(bytes))
	t.Run("unconfirmed initial staging leaves the target empty", func(t *testing.T) {
		ctx := t.Context()
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		out, err := writer.stageCutoverOn(ctx, lost, key.Tenant, digest, coordinate, projection)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.TargetID != "" {
			t.Fatal("an uncommitted stage returned a target ID")
		}
		current, err := peer.CutoverTarget(ctx)
		if err != nil || current.Phase != "unstaged" {
			t.Fatalf("unconfirmed staging modified the target: %+v, %v", current, err)
		}
	})
	var target storage.CutoverStage
	if !t.Run("staging recovers the committed target and copy counts", func(t *testing.T) {
		ctx := t.Context()
		target = recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.CutoverStage, error) {
			return s.stageCutoverOn(ctx, pool, key.Tenant, digest, coordinate, projection)
		}, func(storage.CutoverStage) {})
		if target.Phase != "staged" || target.TargetID == "" || target.SourceSHA256 != digest || target.Copied["projects"] != 1 {
			t.Fatalf("did not recover the exact staged SQLite image: %+v", target)
		}
	}) {
		t.FailNow()
	}
	t.Run("unconfirmed augmentation cannot reuse a previous copy summary", func(t *testing.T) {
		ctx := t.Context()
		update := projection
		update.Deferred = map[string]int64{"later-check": 1}
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		out, err := writer.stageCutoverOn(ctx, lost, key.Tenant, digest, coordinate, update)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if out.TargetID != "" {
			t.Fatal("an existing stage confirmed a different uncommitted copy summary")
		}
		current, err := peer.CutoverTarget(ctx)
		if err != nil || current.Phase != "staged" || current.TargetID != target.TargetID ||
			current.Copied["projects"] != 1 || len(current.Deferred) != 0 {
			t.Fatalf("uncommitted augmentation changed the prior stage: %+v, %v", current, err)
		}
	})
	sealed, err := source.SealCutover(ctx, coordinate, target)
	if err != nil || sealed.Seal == nil {
		t.Fatalf("the original SQLite snapshot did not seal: %+v, %v", sealed, err)
	}
	return key, source, coordinate, *sealed.Seal
}
