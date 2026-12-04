// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaSourceSealBindsOneTargetAcrossLostReply(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	view, freeze, target := sourceCutoverFixture(t, a)

	// when
	db.loseReply = true
	seal, err := a.SealTenantCutover(ctx, freeze, target)

	// then
	if err != nil || seal.Target != target || seal.Operation != freeze.ID ||
		seal.FreezeGeneration != freeze.Generation || seal.SealGeneration <= freeze.Generation || seal.SealedAt.IsZero() {
		t.Fatalf("source seal was not recovered after a lost reply: %+v %v", seal, err)
	}
	status, err := b.CurrentTenantCutoverSeal(ctx, target.Tenant)
	if err != nil || status == nil || *status != seal {
		t.Fatalf("restarted source did not recover its seal: %+v %v", status, err)
	}
	replayed, err := b.SealTenantCutover(ctx, freeze, target)
	if err != nil || replayed != seal {
		t.Fatalf("exact replay changed the seal: %+v %v", replayed, err)
	}
	other := target
	other.TargetID = "other-target"
	if _, err := b.SealTenantCutover(ctx, freeze, other); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("the sealed source accepted a second target: %v", err)
	}
	if err := b.EndTenantWriteFreezeByID(ctx, freeze.Tenant, freeze.ID, freeze.Generation); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("an old freeze token reopened the source: %v", err)
	}
	if _, err := b.BeginTenantWriteFreeze(ctx, freeze.Tenant, freeze.ID); !errors.Is(err, ErrTenantSourceSealed) {
		t.Fatalf("backup created a mutable freeze over a seal: %v", err)
	}
	if err := b.ReleaseTenantPin(ctx, freeze); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("ordinary pin release accepted the old freeze: %v", err)
	}
	fence, err := b.CurrentTenantWriteFreeze(ctx, freeze.Tenant)
	if err != nil || fence == nil || fence.Kind != tenantPinCutoverSeal || fence.Root != target.Root {
		t.Fatalf("sealed fence was not reported: %+v %v", fence, err)
	}
	if err := b.ReleaseTenantPin(ctx, *fence); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("ordinary pin release accepted the source seal: %v", err)
	}
	if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("changed")}}); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("source write crossed the seal: %v", err)
	}
	if _, err := b.BeginTenantCollection(ctx, freeze.Tenant, "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWriteFrozen) {
		t.Fatalf("collection crossed the seal: %v", err)
	}
	read, err := b.OpenSnapshot(ctx, freeze.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := read.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	assertNode(t, read, "task", "ready", true)

	neighbor, err := b.Read(ctx, "neighbor")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := neighbor.Apply(ctx, []Mutation{{Key: "task", Value: []byte("unaffected")}}); err != nil {
		t.Fatalf("source seal affected another tenant: %v", err)
	}
}

// sourceCutoverFixture publishes a head and exports it while its write freeze is active.
func sourceCutoverFixture(t *testing.T, store *TenantStore) (Snapshot, TenantPin, storage.ScyllaCutoverTarget) {
	t.Helper()
	ctx := t.Context()
	view, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	view, err = view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("ready")}})
	if err != nil {
		t.Fatal(err)
	}
	freeze, err := store.BeginTenantWriteFreeze(ctx, "team", "migration")
	if err != nil {
		t.Fatal(err)
	}
	archive, err := store.ExportFrozenTenantArchive(ctx, freeze)
	if err != nil {
		t.Fatal(err)
	}
	target := storage.ScyllaCutoverTarget{Tenant: archive.Tenant, TargetID: "target", Root: archive.Root,
		ArchiveSHA256: archive.ManifestSHA256, Revision: archive.Revision,
		StorageEpoch: archive.StorageEpoch, CatalogVersion: archive.CatalogVersion}
	return view, freeze, target
}

// TestScyllaSourceSealRejectsUnmatchedArchiveAndKeepsFreeze verifies preflight and error rollback.
func TestScyllaSourceSealRejectsUnmatchedArchiveAndKeepsFreeze(t *testing.T) {
	ctx := t.Context()
	db := &recoveryReadFaultBackend{protectionTestBackend: newProtectionTestBackend()}
	store := &TenantStore{db: db}
	view, freeze, target := sourceCutoverFixture(t, store)

	for _, item := range []struct {
		name   string
		change func(*storage.ScyllaCutoverTarget)
	}{
		{"different root", func(in *storage.ScyllaCutoverTarget) { in.Root = contentRef([]byte("other")) }},
		{"different revision", func(in *storage.ScyllaCutoverTarget) { in.Revision++ }},
		{"different epoch", func(in *storage.ScyllaCutoverTarget) { in.StorageEpoch++ }},
		{"foreign tenant", func(in *storage.ScyllaCutoverTarget) { in.Tenant = "neighbor" }},
		{"different archive digest", func(in *storage.ScyllaCutoverTarget) { in.ArchiveSHA256 = contentRef([]byte("wrong")) }},
		{"invalid format", func(in *storage.ScyllaCutoverTarget) { in.CatalogVersion = 0 }},
	} {
		t.Run(item.name, func(t *testing.T) {
			bad := target
			item.change(&bad)
			result, err := store.SealTenantCutover(t.Context(), freeze, bad)
			if !errors.Is(err, ErrCutoverArchiveMismatch) || result.Target.TargetID != "" {
				t.Fatalf("a mismatched target escaped preflight: %+v %v", result, err)
			}
		})
	}

	invalid := freeze
	invalid.Generation = 0
	if _, err := store.SealTenantCutover(ctx, invalid, target); !errors.Is(err, ErrTenantWriteFreezeLost) {
		t.Fatalf("an invalid freeze authorized sealing: %v", err)
	}
	headUnavailable := errors.New("fixture serial head unavailable")
	db.fault = headUnavailable
	if _, err := store.SealTenantCutover(ctx, freeze, target); !errors.Is(err, headUnavailable) {
		t.Fatalf("source sealed without a readable head: %v", err)
	}
	db.fault = nil
	db.leaseNow = view.head.committedAt.Add(-2 * leaseClockSkew)
	_, err := store.SealTenantCutover(ctx, freeze, target)
	assertRuntimeFault(t, err, "CLOCK_UNSAFE")
	db.leaseNow = time.Time{}
	db.failCAS = true
	result, err := store.SealTenantCutover(ctx, freeze, target)
	if !errors.Is(err, ErrCommitUnknown) || result.Target.TargetID != "" {
		t.Fatalf("an uncommitted seal produced a receipt: %+v %v", result, err)
	}
	if seal, err := store.CurrentTenantCutoverSeal(ctx, target.Tenant); err != nil || seal != nil {
		t.Fatalf("rejected requests changed source authority: %+v %v", seal, err)
	}
	if _, err := store.SealTenantCutover(ctx, freeze, target); err != nil {
		t.Fatalf("original freeze could not be retried: %v", err)
	}
}

// cutoverSealRaceBackend changes source authority immediately before the seal CAS.
type cutoverSealRaceBackend struct {
	*protectionTestBackend
	beforeSeal func()
}

// compareProtection injects a competing operation at the source seal publication point.
func (db *cutoverSealRaceBackend) compareProtection(ctx context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	if after.SourceSeal != nil && db.beforeSeal != nil {
		callback := db.beforeSeal
		db.beforeSeal = nil
		callback()
	}
	return db.protectionTestBackend.compareProtection(ctx, tenant, before, after)
}

// TestScyllaSourceSealFencesThawAndTargetRaces checks a competing operation wins at most once.
func TestScyllaSourceSealFencesThawAndTargetRaces(t *testing.T) {
	t.Run("thaw followed by a new write", func(t *testing.T) {
		ctx := t.Context()
		db := &cutoverSealRaceBackend{protectionTestBackend: newProtectionTestBackend()}
		a, b := &TenantStore{db: db}, &TenantStore{db: db}
		view, freeze, target := sourceCutoverFixture(t, a)
		var next TenantPin
		db.beforeSeal = func() {
			if err := b.EndTenantWriteFreeze(ctx, freeze); err != nil {
				t.Fatal(err)
			}
			if _, err := view.Apply(ctx, []Mutation{{Key: "task", Value: []byte("new revision")}}); err != nil {
				t.Fatal(err)
			}
			var err error
			next, err = b.BeginTenantWriteFreeze(ctx, freeze.Tenant, freeze.ID)
			if err != nil {
				t.Fatal(err)
			}
		}

		if _, err := a.SealTenantCutover(ctx, freeze, target); !errors.Is(err, ErrTenantWriteFreezeLost) {
			t.Fatalf("seal escaped an invalidated freeze: %v", err)
		}
		if _, err := a.SealTenantCutover(ctx, next, target); !errors.Is(err, ErrCutoverArchiveMismatch) {
			t.Fatalf("replacement freeze accepted the prior archive: %v", err)
		}
		if err := b.EndTenantWriteFreeze(ctx, next); err != nil {
			t.Fatalf("failed seals disabled the replacement freeze: %v", err)
		}
	})

	t.Run("second destination", func(t *testing.T) {
		ctx := t.Context()
		db := &cutoverSealRaceBackend{protectionTestBackend: newProtectionTestBackend()}
		a, b := &TenantStore{db: db}, &TenantStore{db: db}
		_, freeze, target := sourceCutoverFixture(t, a)
		winner := target
		winner.TargetID = "second-target"
		db.beforeSeal = func() {
			if _, err := b.SealTenantCutover(ctx, freeze, winner); err != nil {
				t.Fatal(err)
			}
		}

		if _, err := a.SealTenantCutover(ctx, freeze, target); !errors.Is(err, ErrTenantSourceSealed) {
			t.Fatalf("more than one destination acquired write authority: %v", err)
		}
		stored, err := a.CurrentTenantCutoverSeal(ctx, freeze.Tenant)
		if err != nil || stored == nil || stored.Target != winner {
			t.Fatalf("winning authority changed: %+v %v", stored, err)
		}
	})
}

// TestScyllaSourceSealRejectsCorruptProtection prevents accidental thaw of damaged seal metadata.
func TestScyllaSourceSealRejectsCorruptProtection(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	store := &TenantStore{db: db}
	_, freeze, target := sourceCutoverFixture(t, store)
	if _, err := store.SealTenantCutover(ctx, freeze, target); err != nil {
		t.Fatal(err)
	}
	original := db.states[target.Tenant]
	for _, item := range []struct {
		name   string
		change func(*tenantProtectionState)
	}{
		{"orphan seal", func(s *tenantProtectionState) { delete(s.Pins, freeze.ID) }},
		{"missing seal", func(s *tenantProtectionState) { s.SourceSeal = nil }},
		{"foreign source", func(s *tenantProtectionState) { s.SourceSeal.Target.Tenant = "neighbor" }},
		{"wrong pin generation", func(s *tenantProtectionState) { s.SourceSeal.SealGeneration-- }},
		{"wrong pin root", func(s *tenantProtectionState) { s.SourceSeal.Target.Root = contentRef([]byte("other")) }},
	} {
		t.Run(item.name, func(t *testing.T) {
			var state tenantProtectionState
			if err := json.Unmarshal(original, &state); err != nil {
				t.Fatal(err)
			}
			item.change(&state)
			encoded, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			db.states[target.Tenant] = encoded
			if _, err := store.CurrentTenantCutoverSeal(t.Context(), target.Tenant); !errors.Is(err, ErrNodeIntegrity) {
				t.Fatalf("corrupt seal was reported as valid: %v", err)
			}
			if err := store.EndTenantWriteFreeze(t.Context(), freeze); !errors.Is(err, ErrNodeIntegrity) {
				t.Fatalf("thaw did not fail closed: %v", err)
			}
		})
	}
}
