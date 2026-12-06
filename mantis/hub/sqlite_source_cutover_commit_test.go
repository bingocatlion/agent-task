// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func TestSQLiteSourceCutoverChange_RecoversOnlyTheCurrentAuthority(t *testing.T) {
	for _, tc := range []struct {
		name, action, nextAction string
		committed, canceled      bool
		phase                    string
		epoch                    int64
		unknown                  bool
	}{
		{name: "confirmed freeze", action: "freeze", committed: true, phase: "frozen", epoch: 2},
		{name: "confirmed abort", action: "abort", committed: true, phase: "writable", epoch: 3},
		{name: "unconfirmed freeze", action: "freeze", phase: "writable", epoch: 1, unknown: true},
		{name: "unconfirmed abort", action: "abort", phase: "frozen", epoch: 2, unknown: true},
		{name: "canceled freeze", action: "freeze", committed: true, canceled: true, phase: "frozen", epoch: 2, unknown: true},
		{name: "superseded freeze", action: "freeze", committed: true, nextAction: "abort", phase: "writable", epoch: 3, unknown: true},
		{name: "superseded abort", action: "abort", committed: true, nextAction: "freeze", phase: "frozen", epoch: 4, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			peerDB, dsn := sqliteSourceCutoverFixture(t)
			peer := sqlite.NewSchema(peerDB, nil)
			const operation = "transfer-fixture"
			epoch := int64(1)
			if tc.action == "abort" {
				frozen, err := peer.ChangeCutover(ctx, "freeze", operation, epoch)
				if err != nil {
					t.Fatal(err)
				}
				epoch = frozen.Epoch
			}
			requestCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			fault := &commitFaultConnector{dsn: dsn, commitData: tc.committed, cancel: func() {
				if tc.canceled {
					cancel()
				}
				if tc.nextAction != "" {
					if _, err := peer.ChangeCutover(ctx, tc.nextAction, operation, epoch+1); err != nil {
						t.Fatal(err)
					}
				}
			}}
			faultDB := sql.OpenDB(fault)
			t.Cleanup(func() { _ = faultDB.Close() })

			result, err := sqlite.NewSchema(faultDB, nil).ChangeCutover(requestCtx, tc.action, operation, epoch)
			current, observeErr := peer.Cutover(ctx)
			if observeErr != nil || current.Phase != tc.phase || current.Epoch != tc.epoch {
				t.Fatalf("peer authority after fault = %s epoch %d, want %s epoch %d: %v",
					current.Phase, current.Epoch, tc.phase, tc.epoch, observeErr)
			}
			assertSQLiteSourceCutoverFence(t, peerDB, current.Phase)
			if tc.unknown {
				assertSQLiteCutoverCommitUnknown(t, err, result)
				return
			}
			if err != nil || !reflect.DeepEqual(result, current) {
				t.Fatalf("could not recover committed %s at epoch %d: %v", tc.action, current.Epoch, err)
			}
			replayed, err := peer.ChangeCutover(ctx, tc.action, operation, epoch)
			if err != nil || !reflect.DeepEqual(replayed, current) {
				t.Fatalf("explicit replay advanced the confirmed authority: %v", err)
			}
		})
	}
}

func TestSQLiteSourceSeal_RecoversOnlyTheRequestedTarget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		competing bool
		canceled  bool
	}{
		{name: "committed seal", committed: true},
		{name: "uncommitted seal"},
		{name: "different target commits", competing: true},
		{name: "canceled seal", committed: true, canceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			peerDB, dsn := sqliteSourceCutoverFixture(t)
			peer := sqlite.NewSchema(peerDB, nil)
			frozen, err := peer.ChangeCutover(ctx, "freeze", "seal-fixture", 1)
			if err != nil {
				t.Fatal(err)
			}
			source := storage.SnapshotCutover{CutoverID: frozen.CutoverID, Epoch: frozen.Epoch}
			path := filepath.Join(t.TempDir(), "frozen.sqlite")
			if err := sqlite.Export(ctx, peerDB, path); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			target := storage.CutoverStage{Phase: "staged", Source: &source, Tenant: "fixture",
				TargetID: "10000000-1000-1000-1000-100000000001", SourceSHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
			otherTarget := target
			otherTarget.TargetID = "10000000-1000-1000-1000-100000000002"
			requestCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn, commitData: tc.committed, cancel: func() {
				if tc.canceled {
					cancel()
				}
				if tc.competing {
					if _, err := peer.SealCutover(ctx, source, otherTarget); err != nil {
						t.Fatal(err)
					}
				}
			}})
			t.Cleanup(func() { _ = faultDB.Close() })

			result, err := sqlite.NewSchema(faultDB, nil).SealCutover(requestCtx, source, target)
			current, observeErr := peer.Cutover(ctx)
			if observeErr != nil || current.Epoch != source.Epoch {
				t.Fatalf("unexpected source state after seal fault: %+v, %v", current, observeErr)
			}
			assertSQLiteSourceCutoverFence(t, peerDB, current.Phase)
			switch {
			case tc.committed:
				proof, proofErr := peer.ReadCutoverProof(ctx, source)
				if proofErr != nil || proof.TargetID != target.TargetID || proof.SourceSHA256 != target.SourceSHA256 {
					t.Fatalf("committed seal proof = %+v, %v", proof, proofErr)
				}
				if tc.canceled {
					assertSQLiteCutoverCommitUnknown(t, err, result)
				} else if err != nil || !reflect.DeepEqual(result, current) {
					t.Fatalf("could not recover the committed source seal: %v", err)
				}
				replayed, err := peer.SealCutover(ctx, source, target)
				if err != nil || !reflect.DeepEqual(replayed, current) {
					t.Fatalf("explicit replay changed the seal: %v", err)
				}
			case tc.competing:
				if current.Seal == nil || current.Seal.TargetID != otherTarget.TargetID {
					t.Fatalf("the competing seal is missing: %+v", current)
				}
				assertSQLiteCutoverCommitUnknown(t, err, result)
			default:
				if current.Phase != "frozen" || current.Seal != nil {
					t.Fatalf("the rolled-back seal changed source authority: %+v", current)
				}
				assertSQLiteCutoverCommitUnknown(t, err, result)
			}
		})
	}
}

func sqliteSourceCutoverFixture(t *testing.T) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.sqlite")
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := sqlite.NewSchema(db, nil).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	return db, dsn.String()
}

func assertSQLiteSourceCutoverFence(t *testing.T, db *sql.DB, phase string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "INSERT INTO projects(id) VALUES('peer-write')")
	if phase == "writable" && err != nil {
		t.Fatalf("the writable source rejected a peer write: %v", err)
	}
	if phase != "writable" && !sqlite.IsCutoverWriteBlocked(err) {
		t.Fatalf("the %s source did not enforce its peer write fence: %v", phase, err)
	}
}

func assertSQLiteCutoverCommitUnknown(t *testing.T, err error, result sqlite.CutoverState) {
	t.Helper()
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || !reflect.DeepEqual(result, sqlite.CutoverState{}) {
		t.Fatalf("expected COMMIT_UNKNOWN without an authority receipt, got %+v (%v)", result, err)
	}
}
