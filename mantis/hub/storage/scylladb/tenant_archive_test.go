// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestTenantArchiveRestoresPinnedVersionAndReconcilesLostCAS(t *testing.T) {
	// given
	ctx := t.Context()
	source := &TenantStore{db: newMemoryTenantBackend()}
	base, err := source.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}, {Key: "receipt", Value: []byte("accepted")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pinned.Apply(ctx, []Mutation{{Key: "task", Value: []byte("done")}}); err != nil {
		t.Fatal(err)
	}

	// when
	archive, err := pinned.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "team.archive.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	archive = TenantArchive{}
	if err := json.Unmarshal(loaded, &archive); err != nil {
		t.Fatal(err)
	}
	target := newMemoryTenantBackend()
	destination := &TenantStore{db: target}
	target.failBeforeCAS = true
	_, err = destination.RestoreTenantArchive(ctx, archive)
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("unconfirmed publication: %v", err)
	}
	view, err := destination.Read(ctx, "team")
	if err != nil || view.head != (tenantHead{}) {
		t.Fatalf("unconfirmed restore exposed its staged graph: %+v %v", view.head, err)
	}
	target.loseCASReply = true
	got, err := destination.RestoreTenantArchive(ctx, archive)

	// then
	if err != nil {
		t.Fatal(err)
	}
	revision, epoch := got.Version()
	if revision != archive.Revision+1 || epoch != archive.StorageEpoch+1 || got.head.root != archive.Root {
		t.Fatalf("unexpected restored head: %+v", got.head)
	}
	peer := &TenantStore{db: target}
	resumed, err := peer.RestoreTenantArchive(ctx, archive)
	if err != nil || resumed.head != got.head {
		t.Fatalf("archive replay: %+v %v", resumed.head, err)
	}
	assertNode(t, resumed, "task", "review", true)
	assertNode(t, resumed, "receipt", "accepted", true)
	if _, err := resumed.Apply(ctx, []Mutation{{Key: "task", Value: []byte("new write")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := destination.RestoreTenantArchive(ctx, archive); !errors.Is(err, ErrTenantAlreadyInitialized) {
		t.Fatalf("archive overwrote a writable tenant: %v", err)
	}
	assertNode(t, pinned, "task", "review", true)
}

func TestTenantArchiveRejectsIncompleteOrMisroutedGraphBeforeStaging(t *testing.T) {
	// given
	ctx := t.Context()
	store := &TenantStore{db: newMemoryTenantBackend()}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	published, err := base.Apply(ctx, []Mutation{{Key: "first", Value: []byte("A")}, {Key: "second", Value: []byte("B")}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := published.ExportTenantArchive(ctx)
	if err != nil || len(archive.Nodes) != 3 {
		t.Fatalf("export source graph: %+v %v", archive, err)
	}
	for _, scenario := range []string{"missing left leaf", "missing right leaf", "wrong branch", "duplicate node", "changed tenant identity", "unreferenced node"} {
		t.Run(scenario, func(t *testing.T) {
			broken := archive
			broken.Nodes = append([]TenantArchiveNode(nil), archive.Nodes...)
			switch scenario {
			case "missing left leaf":
				broken.Nodes = broken.Nodes[1:]
			case "missing right leaf":
				broken.Nodes = append(broken.Nodes[:1], broken.Nodes[2:]...)
			case "wrong branch":
				var root treeNode
				if err := json.Unmarshal(broken.Nodes[2].Body, &root); err != nil {
					t.Fatal(err)
				}
				root.Branch.Children[0], root.Branch.Children[1] = root.Branch.Children[1], root.Branch.Children[0]
				body, err := json.Marshal(root)
				if err != nil {
					t.Fatal(err)
				}
				broken.Root = contentRef(body)
				broken.Nodes[2] = TenantArchiveNode{Ref: broken.Root, Body: body}
				broken.ManifestSHA256, err = broken.manifestDigest()
				if err != nil {
					t.Fatal(err)
				}
			case "duplicate node":
				broken.Nodes = append(broken.Nodes, archive.Nodes[0])
			case "changed tenant identity":
				broken.Tenant = "other-team"
			case "unreferenced node":
				body, err := json.Marshal(treeNode{Key: "unrelated", Value: []byte("payload")})
				if err != nil {
					t.Fatal(err)
				}
				broken.Nodes = append(broken.Nodes, TenantArchiveNode{Ref: contentRef(body), Body: body})
			}

			// when
			db := newMemoryTenantBackend()
			_, err := (&TenantStore{db: db}).RestoreTenantArchive(t.Context(), broken)

			// then
			if !errors.Is(err, ErrNodeIntegrity) || len(db.heads) != 0 || len(db.nodes) != 0 {
				t.Fatalf("invalid archive staged nodes or changed head: heads=%d nodes=%d err=%v", len(db.heads), len(db.nodes), err)
			}
		})
	}
}

func TestTenantArchiveRestoresPublishedEmptyRoot(t *testing.T) {
	// given
	ctx := t.Context()
	source := &TenantStore{db: newMemoryTenantBackend()}
	blank, err := source.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	initial, err := blank.Apply(ctx, []Mutation{{Key: "last", Value: []byte("previous")}})
	if err != nil {
		t.Fatal(err)
	}
	empty, err := initial.Apply(ctx, []Mutation{{Key: "last", Delete: true}})
	if err != nil {
		t.Fatal(err)
	}

	// when
	archive, err := empty.ExportTenantArchive(ctx)
	if err != nil || archive.Root != "" || len(archive.Nodes) != 0 {
		t.Fatalf("published empty graph: %+v %v", archive, err)
	}
	recovered, err := (&TenantStore{db: newMemoryTenantBackend()}).RestoreTenantArchive(ctx, archive)

	// then
	if err != nil || recovered.head.revision != empty.head.revision+1 || recovered.head.epoch != empty.head.epoch+1 {
		t.Fatalf("empty published head did not restore: %+v %v", recovered.head, err)
	}
	assertNode(t, recovered, "last", "", false)
}

func TestTenantArchiveLosesToConcurrentInitialization(t *testing.T) {
	// given
	ctx := t.Context()
	source := newMemoryTenantBackend()
	base, err := (&TenantStore{db: source}).Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	published, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := published.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db := newMemoryTenantBackend()
	destination := &TenantStore{db: db}

	t.Run("clock is behind archived fence", func(t *testing.T) {
		// when
		db.leaseNow = archive.CommittedAt.Add(-2 * leaseClockSkew)
		_, err := destination.RestoreTenantArchive(t.Context(), archive)

		// then
		assertRuntimeFault(t, err, "CLOCK_UNSAFE")
		if len(db.nodes) != 0 || len(db.heads) != 0 {
			t.Fatal("unsafe restore left state in the target")
		}
	})
	t.Run("another initializer publishes first", func(t *testing.T) {
		// given
		db.leaseNow = archive.CommittedAt.Add(leaseClockSkew)
		db.beforeCAS = func() {
			db.beforeCAS = nil
			peer := &TenantStore{db: db}
			blank, err := peer.Read(t.Context(), "team")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := blank.Apply(t.Context(), []Mutation{{Key: "task", Value: []byte("already restored")}}); err != nil {
				t.Fatal(err)
			}
		}

		// when
		_, err := destination.RestoreTenantArchive(t.Context(), archive)

		// then
		if !errors.Is(err, ErrHeadChanged) {
			t.Fatalf("restore did not detect the winning initializer: %v", err)
		}
		current, err := destination.Read(t.Context(), "team")
		if err != nil {
			t.Fatal(err)
		}
		assertNode(t, current, "task", "already restored", true)
	})
}

func TestTenantArchiveDetectsUnreadableNodesDuringExportAndRestore(t *testing.T) {
	// given
	ctx := t.Context()
	source := newMemoryTenantBackend()
	base, err := (&TenantStore{db: source}).Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := pinned.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	source.hideNodes = true
	failed, err := pinned.ExportTenantArchive(ctx)

	// then
	if !errors.Is(err, ErrNodeIntegrity) || len(failed.Nodes) != 0 {
		t.Fatalf("export accepted incomplete readback: %+v %v", failed, err)
	}
	target := newMemoryTenantBackend()
	target.hideNodes = true
	_, err = (&TenantStore{db: target}).RestoreTenantArchive(ctx, archive)
	if !errors.Is(err, ErrNodeIntegrity) || len(target.heads) != 0 {
		t.Fatalf("restore published despite unreadable stored nodes: heads=%d err=%v", len(target.heads), err)
	}
}
