//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
	"mantis.local/mantis/hub/storage/sqlite"
)

func verifySQLiteReturnStageCommit(t *testing.T, source *pg.Schema, frozen storage.CutoverReturn, keys string) {
	t.Helper()
	for _, tc := range []struct {
		name                string
		committed, canceled bool
	}{
		{name: "committed stage", committed: true},
		{name: "uncommitted stage"},
		{name: "canceled stage", committed: true, canceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			destination, dsn := sqliteSourceCutoverFixture(t)
			graphs := filepath.Join(t.TempDir(), "graphs")
			var receipt storage.ReturnStage
			var stageErr error
			if err := source.ReadReturnImage(ctx, frozen.Tenant, frozen.TargetID, frozen.CutoverID, frozen.Epoch, func(image storage.ReturnImage) error {
				request, cancel := context.WithCancel(ctx)
				defer cancel()
				fault := sql.OpenDB(&commitFaultConnector{dsn: dsn, commitData: tc.committed, cancel: func() {
					if tc.canceled {
						cancel()
					}
				}})
				t.Cleanup(func() { _ = fault.Close() })
				receipt, stageErr = importPostgresReturn(request, sqlite.NewSchema(fault, nil), image, keys, graphs)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			current, err := sqlite.NewSchema(destination, nil).Cutover(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if tc.committed {
				if current.Phase != "return-staged" || current.ReturnStage == nil || current.ReturnStage.PostgresReturn != frozen ||
					current.ReturnStage.Copied["projects"] == 0 || current.ReturnStage.TargetSHA256 == "" {
					t.Fatalf("the original image was not staged: %+v", current)
				}
				assertSQLiteSourceCutoverFence(t, destination, current.Phase)
				if !tc.canceled {
					if stageErr != nil || !reflect.DeepEqual(&receipt, current.ReturnStage) {
						t.Fatalf("could not recover the committed SQLite stage: %v", stageErr)
					}
					return
				}
			} else if current.Phase != "writable" || current.ReturnStage != nil || current.Epoch != 1 {
				t.Fatalf("the rolled-back stage changed destination authority: %+v", current)
			}
			if PublicFault(stageErr).Code != "COMMIT_UNKNOWN" || !reflect.DeepEqual(receipt, storage.ReturnStage{}) {
				t.Fatalf("the stage exposed an unconfirmed destination receipt: %v", stageErr)
			}
		})
	}
}

func verifySQLiteReturnPublicationDurability(t *testing.T, source *pg.Schema, frozen storage.CutoverReturn, keys string) {
	t.Helper()
	ctx := t.Context()
	root := t.TempDir()
	out := filepath.Join(root, "published")
	first := filepath.Join(root, "first-attempt")
	original, err := StagePostgresReturn(ctx, source, frozen.Tenant, frozen.TargetID, frozen.CutoverID, frozen.Epoch, first, keys)
	if err != nil {
		t.Fatal(err)
	}
	failParent := func(path string) error {
		if path == root {
			return io.ErrUnexpectedEOF
		}
		return syncReturnDirectory(path)
	}

	receipt, err := publishReturnSQLiteStage(ctx, out, first, keys, original, failParent)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || !errors.Is(err, io.ErrUnexpectedEOF) || !reflect.DeepEqual(receipt, storage.ReturnStage{}) {
		t.Errorf("rename followed by parent sync failure must return COMMIT_UNKNOWN without a receipt: %v", err)
	}
	published, err := inspectReturnSQLiteStage(ctx, filepath.Join(out, snapshotDatabase), keys)
	if err != nil || !reflect.DeepEqual(published, original) {
		t.Fatalf("the original staged database and graph files were not published: %v", err)
	}

	retry := filepath.Join(root, "retry")
	candidate, err := StagePostgresReturn(ctx, source, frozen.Tenant, frozen.TargetID, frozen.CutoverID, frozen.Epoch, retry, keys)
	if err != nil {
		t.Fatal(err)
	}
	if candidate.TargetID == original.TargetID || candidate.SourceSHA256 != original.SourceSHA256 {
		t.Fatal("the retry did not prepare a distinct target for the same source image")
	}
	receipt, err = publishReturnSQLiteStage(ctx, out, retry, keys, candidate, failParent)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || !errors.Is(err, io.ErrUnexpectedEOF) || !reflect.DeepEqual(receipt, storage.ReturnStage{}) {
		t.Errorf("retry without a durable parent must leave the original result unknown: %v", err)
	}
	receipt, err = publishReturnSQLiteStage(ctx, out, retry, keys, candidate, syncReturnDirectory)
	if err != nil || !reflect.DeepEqual(receipt, original) {
		t.Fatalf("durable retry did not replay the original publication: %v", err)
	}
}

func verifySQLiteReturnActivationCommit(t *testing.T, source *pg.Schema, stage storage.ReturnStage, path, owner, keys string) {
	t.Helper()
	peer, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	for _, tc := range []struct {
		name      string
		committed bool
	}{
		{name: "uncommitted activation"},
		{name: "committed activation", committed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fault := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), commitData: tc.committed, cancel: func() {}})
			t.Cleanup(func() { _ = fault.Close() })
			receipt, err := sqlite.NewSchema(fault, nil).ActivateReturn(ctx, owner, keys, path+".graphs", func(coords storage.CutoverReturn) (storage.ReturnSeal, error) {
				return source.ReadReturnSeal(ctx, coords)
			})
			current, observeErr := sqlite.NewSchema(peer, nil).Cutover(ctx)
			if observeErr != nil {
				t.Fatal(observeErr)
			}
			key := storage.ProjectKey{Tenant: stage.PostgresReturn.Tenant, Project: "sealed-source-write"}
			if _, err := source.CreateRuntimeProject(ctx, key, owner, "done"); PublicFault(err).Code != "STORAGE_FROZEN" {
				t.Fatalf("the PostgreSQL source lost its write fence: %v", err)
			}
			if !tc.committed {
				if current.Phase != "return-staged" || current.Epoch != stage.PostgresReturn.Epoch ||
					!reflect.DeepEqual(current.ReturnStage, &stage) || current.ReturnActivation != nil {
					t.Fatalf("the rolled-back activation changed destination authority: %+v", current)
				}
				assertSQLiteSourceCutoverFence(t, peer, current.Phase)
				if PublicFault(err).Code != "COMMIT_UNKNOWN" || !reflect.DeepEqual(receipt, storage.ReturnActivation{}) {
					t.Fatalf("the activation exposed an unconfirmed destination receipt: %v", err)
				}
				return
			}
			if current.Phase != "writable" || current.Epoch != stage.PostgresReturn.Epoch+1 || current.ReturnActivation == nil ||
				current.ReturnStage != nil || !reflect.DeepEqual(current.ReturnActivation.Stage, stage) {
				t.Fatalf("the committed activation did not transfer write authority: %+v", current)
			}
			assertSQLiteSourceCutoverFence(t, peer, current.Phase)
			if err != nil || !reflect.DeepEqual(&receipt, current.ReturnActivation) {
				t.Fatalf("could not recover the committed SQLite activation: %v", err)
			}
			replayed, err := ActivatePostgresReturn(ctx, source, stage.PostgresReturn, path, owner, keys)
			if err != nil || !reflect.DeepEqual(replayed, receipt) {
				t.Fatalf("explicit replay did not preserve the original activation: %v", err)
			}
		})
	}
}

func verifySQLiteReturnSealLocalLock(t *testing.T, source *pg.Schema, stage storage.ReturnStage, path, owner, keys string) {
	t.Helper()
	ctx := t.Context()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	fault := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: func() {}})
	t.Cleanup(func() { _ = fault.Close() })
	dsn.RawQuery = "_pragma=busy_timeout(0)&_txlock=immediate"
	peer, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	var sealed storage.CutoverStage
	sealErr := sqlite.NewSchema(fault, nil).PrepareReturnSeal(ctx, owner, keys, path+".graphs", func(checkedStage storage.ReturnStage, witness string) error {
		competing, err := peer.BeginTx(ctx, nil)
		if err == nil || !strings.Contains(err.Error(), "database is locked") {
			if competing != nil {
				_ = competing.Rollback()
			}
			t.Fatalf("the seal callback did not hold the SQLite writer lock: %v", err)
		}
		sealed, err = source.SealReturn(ctx, checkedStage, witness, func(image storage.ReturnImage) (string, error) {
			return auditLiveReturnProjection(ctx, image, keys)
		})
		return err
	})
	proof, err := source.ReadReturnSeal(ctx, stage.PostgresReturn)
	if err != nil || sealed.ReturnSeal == nil || *sealed.ReturnSeal != proof {
		t.Fatalf("PostgreSQL did not persist the seal returned by the callback: %v", err)
	}
	writer, err := peer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("the SQLite writer lock was not released after sealing: %v", err)
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	state, err := sqlite.NewSchema(peer, nil).Cutover(ctx)
	if err != nil || state.Phase != "return-staged" || !reflect.DeepEqual(state.ReturnStage, &stage) || state.ReturnActivation != nil {
		t.Fatalf("sealing changed the local stage: %+v (%v)", state, err)
	}
	assertSQLiteSourceCutoverFence(t, peer, state.Phase)
	if sealErr != nil {
		t.Fatalf("the local lock transaction obscured a committed PostgreSQL seal: %v", sealErr)
	}
	replayed, err := SealPostgresReturn(ctx, source, stage.PostgresReturn, path, owner, keys)
	if err != nil || replayed.ReturnSeal == nil || *replayed.ReturnSeal != proof {
		t.Fatalf("replaying the public seal command did not return the original receipt: %v", err)
	}
}
