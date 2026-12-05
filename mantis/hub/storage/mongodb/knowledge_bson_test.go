// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoKnowledgeBSONPreservesOriginalTimestamp(t *testing.T) {
	at := time.Date(2026, 12, 5, 0, 0, 0, 123456000, time.UTC)
	var document documentRevision
	roundTripTimelineBSON(t, documentRevision{Meta: storage.DocumentMeta{Created: at}}, &document)
	assertKnowledgeTime(t, "document", document.Meta.Created, at)

	var memory memoryRevision
	roundTripTimelineBSON(t, memoryRevision{Created: at}, &memory)
	assertKnowledgeTime(t, "memory", memory.Created, at)

	resolved := at.Add(time.Second)
	var conflict memoryFileConflict
	roundTripTimelineBSON(t, memoryFileConflict{Candidate: memoryFileCandidate{CreatedAt: at}, ResolvedAt: &resolved}, &conflict)
	assertKnowledgeTime(t, "conflict creation", conflict.Candidate.CreatedAt, at)
	if conflict.ResolvedAt == nil {
		t.Fatal("conflict lost its resolution time")
	}
	assertKnowledgeTime(t, "conflict resolution", *conflict.ResolvedAt, resolved)

	var pin archivedMemoryFilePin
	roundTripTimelineBSON(t, archivedMemoryFilePin{PinnedAt: at}, &pin)
	assertKnowledgeTime(t, "file pin", pin.PinnedAt, at)
}

func assertKnowledgeTime(t *testing.T, object string, got, want time.Time) {
	t.Helper()
	if !got.Equal(want) {
		t.Errorf("%s time changed: got %s, want %s", object, got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
	}
}

func TestMongoKnowledgeBindingRejectsSubmillisecondDrift(t *testing.T) {
	at := time.Date(2026, 12, 5, 0, 0, 0, 123456000, time.UTC)
	scope := storage.DocumentScope{Project: "demo", Change: "change-a"}
	bind := map[string]func(time.Time) ([]byte, error){
		"document": func(created time.Time) ([]byte, error) {
			return documentContentBinding(storage.DocumentMeta{
				DocumentRef: storage.DocumentRef{DocumentScope: scope, Name: "proposal", Version: 1}, Created: created,
			})
		},
		"memory": func(created time.Time) ([]byte, error) {
			return memoryContentBinding(memoryRevisionID{Memory: memoryID{Scope: "project", Key: "rule"}, Version: 1}, "worker", created)
		},
		"candidate": func(created time.Time) ([]byte, error) {
			return memoryFileCandidateBinding("fixture", memoryFileCandidate{CreatedAt: created})
		},
	}
	for name, binding := range bind {
		t.Run(name, func(t *testing.T) {
			original, err := binding(at)
			if err != nil {
				t.Fatal(err)
			}
			drift, err := binding(at.Add(time.Microsecond))
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(original, drift) {
				t.Fatal("different timestamps share the same authenticated binding")
			}
		})
	}
}

func TestMongoKnowledgeReceiptsUseStoredPrecision(t *testing.T) {
	at := time.Date(2026, 12, 5, 0, 0, 0, 123456000, time.UTC)
	legacy := at.Truncate(time.Millisecond)
	drift := at.Add(time.Microsecond)
	if !sameDocumentReceiptMetadata(storage.DocumentMeta{Created: at}, storage.DocumentMeta{Created: legacy}) {
		t.Fatal("existing millisecond document no longer accepts its original precise receipt")
	}
	if sameDocumentReceiptMetadata(storage.DocumentMeta{Created: drift}, storage.DocumentMeta{Created: at}) {
		t.Fatal("precise document accepted a receipt with a different timestamp")
	}
	stamp := mongoReturnMemoryStamp{Version: 1, Author: "worker", Created: at}
	stamps := map[mongoReturnMemoryStamp]bool{stamp: true}
	if !hasMemoryReceiptTime(stamps, stamp) {
		t.Fatal("precise memory rejected its original receipt")
	}
	stamp.Created = drift
	if hasMemoryReceiptTime(stamps, stamp) {
		t.Fatal("precise memory accepted a receipt with a different timestamp")
	}
}
