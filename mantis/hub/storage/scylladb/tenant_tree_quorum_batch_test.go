// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

type quorumBatchFixture struct {
	nativeMutationProtectionFixture
	loseInsert atomic.Bool
	badRead    bool
	reads      int
}

func (db *quorumBatchFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if db.loseInsert.CompareAndSwap(true, false) {
		return errors.New("unconfirmed immutable object insert")
	}
	return db.protectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func (db *quorumBatchFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.reads++
	rows := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil || len(body) == 0 {
			return nil, errors.Join(ErrNodeIntegrity, err)
		}
		rows[ref] = body
	}
	if db.badRead && len(refs) > 0 {
		rows[refs[0]] = []byte("different immutable object contents")
	}
	return rows, nil
}

func TestScyllaQuorumBatchVerifiesRecoveredObjectsBeforePublishing(t *testing.T) {
	db := &quorumBatchFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: newProtectionTestBackend(), group: t.Name(),
	}}
	store := &TenantStore{db: db}
	ctx := t.Context()
	root, err := store.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	db.loseInsert.Store(true)
	published, err := root.Apply(ctx, []Mutation{{Key: "first", Value: []byte("known")}, {Key: "second", Value: []byte("recovered")}})
	if err != nil || published.head.revision != 1 || db.reads != 2 {
		t.Fatalf("missing object did not require a renewed quorum check: revision=%d reads=%d error=%v", published.head.revision, db.reads, err)
	}
	for key, expected := range map[string]string{"first": "known", "second": "recovered"} {
		body, found, err := published.Get(ctx, key)
		if err != nil || !found || string(body) != expected {
			t.Fatalf("published batch lost %s: %q %t %v", key, body, found, err)
		}
	}
	db.badRead = true
	if _, err := published.Apply(ctx, []Mutation{{Key: "unverified", Value: []byte("must not publish")}}); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("unexpected conflicting quorum readback result: %v", err)
	}
	current, err := store.Read(ctx, "tenant")
	if err != nil || current.head != published.head {
		t.Fatalf("unverified object advanced the tenant root: %+v %v", current.head, err)
	}
}
