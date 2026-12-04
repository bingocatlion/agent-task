// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoMemoryFileReviewRestoresOnlyTheInspectedTombstone(t *testing.T) {
	// given
	p := keyForProject(claimProject)
	ref := storage.MemoryFileRef{Project: p.Project, Machine: "desk", LogicalPath: ".cursor/rules/team.mdc"}
	const body, owner = "Replacement from offline workspace", "fixture-owner"
	ring := graphFixtureKeyring(t)
	tag, err := ring.VerificationTag(ring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	head := memoryHead{ID: memoryKey(p, ref.Address()), Version: 1, Retired: 1, Author: "owner", Updated: claimTime}
	digest := bytesDigest([]byte(body))
	id := storage.FileMemoryConflictID(ref, 0, 1, digest)
	candidate := memoryFileCandidate{Machine: ref.Machine, Path: ref.LogicalPath, Observed: 1, Digest: digest, CreatedBy: "owner", CreatedAt: claimTime}
	binding, err := memoryFileCandidateBinding(id, candidate)
	if err != nil {
		t.Fatal(err)
	}
	candidate.Incoming, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	conflict := memoryFileConflict{ID: memoryFileConflictID{Project: p, Reference: id}, Candidate: candidate}
	in := storage.RuntimeMemoryFileResolution{ConflictID: id, ExpectedVersion: 1, ExpectedDeleted: true, Resolution: "incoming",
		RequestID: "restore-1", Fingerprint: strings.Repeat("c", 64)}
	ok := mongoWriteAccepted()
	beforeWrite := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(planContentKeyCollection),
		reflectMongoValue(bson.M{"tag": tag}), findTasksReply(memoryFileConflictCollection, conflict),
		findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), findTasksReply(memoryHeadCollection, head))
	replies := append(slices.Clone(beforeWrite), ok, ok, ok, ok, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys = ring

	// when
	out, err := store.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, in)

	// then
	if err != nil || out.State != "resolved" || out.Head != storage.FileMemoryHead(2, 1, body) ||
		out.ConflictID != id || len(*seen) != 18 || (*seen)[17].CommandName != "commitTransaction" {
		t.Fatalf("reviewed restoration was not committed: %+v (%v)", out, err)
	}
	updatedHead := mongoUpdateFields(t, (*seen)[10].Command).Lookup("$set").Document()
	review := mongoUpdateFields(t, (*seen)[13].Command).Lookup("$set").Document()
	if updatedHead.Lookup("retired").AsInt64() != 1 || review.Lookup("resolved_version").AsInt64() != 2 ||
		review.Lookup("resolution").StringValue() != in.Resolution || (*seen)[13].Command.Lookup("txnNumber").AsInt64() != (*seen)[16].Command.Lookup("txnNumber").AsInt64() ||
		bytes.Contains((*seen)[9].Command, []byte(body)) || bytes.Contains((*seen)[16].Command, []byte(body)) {
		t.Fatal("review failed to preserve the tombstone or protect its body and receipt")
	}
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*seen)[16].Command)
	replay, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection, receipt), ok)...)
	again, err := replay.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, in)
	if err != nil || again != out || len(*commands) != 5 || (*commands)[4].CommandName != "commitTransaction" {
		t.Fatalf("resolution receipt was not reconciled: %+v (%v)", again, err)
	}

	t.Run("head deletion marker must match the reviewed state", func(t *testing.T) {
		stale := in
		stale.ExpectedDeleted = false
		peer, seen := mockTaskStore(t, append(slices.Clone(beforeWrite), ok)...)
		peer.contentKeys = ring
		_, err := peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, stale)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 10 || (*seen)[9].CommandName != "abortTransaction" {
			t.Fatal("stale review reached a file mutation")
		}
	})

	t.Run("head cannot predate the candidate observation", func(t *testing.T) {
		future := conflict
		future.Candidate.Observed = 2
		future.ID.Reference = storage.FileMemoryConflictID(ref, 0, 2, candidate.Digest)
		binding, err := memoryFileCandidateBinding(future.ID.Reference, future.Candidate)
		if err != nil {
			t.Fatal(err)
		}
		future.Candidate.Incoming, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		replies := slices.Clone(beforeWrite)
		replies[6] = findTasksReply(memoryFileConflictCollection, future)
		peer, commands := mockTaskStore(t, append(replies, ok)...)
		peer.contentKeys = ring
		old := in
		old.ConflictID = future.ID.Reference
		_, err = peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, old)
		assertClaimFault(t, err, "CONFLICT")
		if len(*commands) != 10 || (*commands)[9].CommandName != "abortTransaction" {
			t.Fatal("an older head was used to approve a newer candidate")
		}
	})

	t.Run("keeping current preserves the deletion and creates no new body", func(t *testing.T) {
		keep := in
		keep.Resolution = "current"
		peer, seen := mockTaskStore(t, append(slices.Clone(beforeWrite), ok, ok, ok, ok, ok)...)
		peer.contentKeys = ring
		got, err := peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, keep)
		if err != nil || got.State != "resolved" || got.Head != storage.FileMemoryHead(1, 1, "") ||
			len(*seen) != 14 || (*seen)[9].Command.Lookup("update").StringValue() != memoryFileConflictCollection {
			t.Fatalf("keep-current decision wrote a new file: %+v (%v)", got, err)
		}
	})

	t.Run("merge commits the supplied result", func(t *testing.T) {
		merge := in
		merge.Resolution, merge.Body = "merged", "Owner merged from both edits"
		peer, _ := mockTaskStore(t, replies...)
		peer.contentKeys = ring
		got, err := peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, merge)
		if err != nil || got.Head != storage.FileMemoryHead(2, 1, merge.Body) {
			t.Fatalf("merge did not commit the Owner's complete text: %v", err)
		}
	})

	t.Run("decision race aborts the new file and its events", func(t *testing.T) {
		already := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 0}}
		peer, seen := mockTaskStore(t, append(slices.Clone(replies[:13]), already, ok)...)
		peer.contentKeys = ring
		result, err := peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, in)
		assertClaimFault(t, err, "CONFLICT")
		if result.State != "" || len(*seen) != 15 || (*seen)[14].CommandName != "abortTransaction" {
			t.Fatal("failed resolution returned a partially committed file")
		}
	})

	ownerReads := append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: p}))
	t.Run("details include the candidate and hide retired history", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, conflict),
			findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), findTasksReply(memoryHeadCollection, head), ok)...)
		peer.contentKeys = ring
		got, err := peer.ReadRuntimeMemoryFileConflict(t.Context(), claimProject, owner, id)
		if err != nil || got.Incoming != body || got.Head != storage.FileMemoryHead(1, 1, "") ||
			got.Base != nil || got.Observed != nil || got.Current != nil || len(*seen) != 7 {
			t.Fatalf("detail exposed retired content or lost the candidate: %v", err)
		}
	})

	t.Run("resolved history can compare available revisions after pruning the base", func(t *testing.T) {
		history := conflict
		history.Candidate.Base, history.Candidate.Observed, history.Candidate.Resolution = 1, 2, "current"
		history.ID.Reference = storage.FileMemoryConflictID(ref, 1, 2, candidate.Digest)
		history.ResolvedVersion, history.ResolvedBy = 3, "owner"
		at := claimTime
		history.ResolvedAt = &at
		binding, err := memoryFileCandidateBinding(history.ID.Reference, history.Candidate)
		if err != nil {
			t.Fatal(err)
		}
		history.Candidate.Incoming, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		visible := head
		visible.Version, visible.Retired = 3, 0
		sealRevision := func(version int, contents string) memoryRevision {
			t.Helper()
			row := memoryRevision{ID: memoryRevisionID{Memory: head.ID, Version: version},
				Author: head.Author, Created: claimTime, Size: len(contents)}
			binding, err := memoryContentBinding(row.ID, row.Author, row.Created)
			if err != nil {
				t.Fatal(err)
			}
			row.Content, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte(contents))
			if err != nil {
				t.Fatal(err)
			}
			return row
		}
		latest := sealRevision(3, "Newest remote text")
		observed := sealRevision(2, "Observed remote text")
		keyCheck := findTasksReply(planContentKeyCollection, bson.M{"tag": tag})
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, history),
			keyCheck, findTasksReply(memoryHeadCollection, visible), findTasksReply(memoryRevisionCollection, latest), keyCheck,
			findTasksReply(memoryRevisionCollection), findTasksReply(memoryRevisionCollection, observed), keyCheck, ok)...)
		peer.contentKeys = ring
		view, err := peer.ReadRuntimeMemoryFileConflict(t.Context(), claimProject, owner, history.ID.Reference)
		if err != nil || view.Base != nil || view.Observed == nil || view.Observed.Version != 2 || view.Current == nil ||
			view.Current.Version != 3 || view.ResolvedVersion != 3 || view.ResolvedAt == nil || len(*seen) != 12 {
			t.Fatalf("approved conflict lost valid comparison information: %v", err)
		}
		different := in
		different.ConflictID = history.ID.Reference
		peer, seen = mockTaskStore(t, append(slices.Clone(beforeWrite[:6]), findTasksReply(memoryFileConflictCollection, history), ok)...)
		peer.contentKeys = ring
		_, err = peer.ResolveRuntimeMemoryFileConflict(t.Context(), claimProject, owner, different)
		assertClaimFault(t, err, "CONFLICT")
		if len(*seen) != 8 || (*seen)[7].CommandName != "abortTransaction" {
			t.Fatal("a second decision reached the resolved candidate body")
		}
	})

	t.Run("protected candidate mismatch and invalid scope abort before reading history", func(t *testing.T) {
		malformed := conflict
		malformed.Candidate.Incoming = []byte("invalid envelope")
		wrongBody := conflict
		wrongBody.Candidate.Incoming, err = ring.Seal(planContentNamespace(p), p.Project, binding, []byte("unexpected body"))
		if err != nil {
			t.Fatal(err)
		}
		foreign := conflict
		foreign.ID.Project.Project = "other-project"
		for _, tt := range []struct {
			name  string
			row   memoryFileConflict
			key   bool
			check bool
		}{
			{"malformed envelope", malformed, true, false},
			{"candidate digest mismatch", wrongBody, true, true},
			{"foreign project", foreign, true, false},
			{"no keyring", conflict, false, false},
		} {
			t.Run(tt.name, func(t *testing.T) {
				replies := append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, tt.row))
				if tt.check {
					replies = append(replies, findTasksReply(planContentKeyCollection, bson.M{"tag": tag}))
				}
				peer, seen := mockTaskStore(t, append(replies, ok)...)
				if tt.key {
					peer.contentKeys = ring
				}
				got, err := peer.ReadRuntimeMemoryFileConflict(t.Context(), claimProject, owner, id)
				if err == nil || got.Incoming != "" || len(*seen) != len(replies)+1 || (*seen)[len(replies)].CommandName != "abortTransaction" {
					t.Fatal("invalid candidate reached conflict history or escaped the authorized project")
				}
			})
		}
	})

	t.Run("inbox only returns pending metadata", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, conflict), ok)...)
		out, err := peer.ListRuntimeMemoryFileConflicts(t.Context(), claimProject, owner, ref.Machine, "")
		if err != nil || len(out.Items) != 1 || out.Items[0].ID != id || out.Items[0].Incoming != "" || len(*seen) != 5 {
			t.Fatalf("inbox failed to return safe metadata: %v", err)
		}
		query := (*seen)[3].Command
		if query.Lookup("projection", "incoming").AsInt64() != 0 || query.Lookup("filter", "resolution").StringValue() != "" ||
			query.Lookup("limit").AsInt64() != 101 {
			t.Fatal("inbox did not bound the query or exclude candidate bodies")
		}
	})

	t.Run("wrong machine and Agent cannot use the inbox", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, conflict), ok)...)
		out, err := peer.ListRuntimeMemoryFileConflicts(t.Context(), claimProject, owner, "different-desk", "")
		if err == nil || len(out.Items) != 0 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("machine filter allowed a candidate from another workspace")
		}
		workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}))
		peer, seen = mockTaskStore(t, append(workerRead, ok)...)
		_, err = peer.ListRuntimeMemoryFileConflicts(t.Context(), claimProject, "fixture-worker", "", "")
		assertClaimFault(t, err, "FORBIDDEN")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("Agent queried the Owner-only conflict inbox")
		}
	})

	t.Run("inbox resumes after the last returned conflict", func(t *testing.T) {
		rows := make([]memoryFileConflict, memoryFileConflictPageSize+1)
		for i := range rows {
			row := conflict
			row.Candidate.Path = fmt.Sprintf("memory/note-%03d.md", i)
			row.ID.Reference = storage.FileMemoryConflictID(row.ref(), 0, 1, row.Candidate.Digest)
			rows[i] = row
		}
		slices.SortFunc(rows, func(a, b memoryFileConflict) int { return strings.Compare(a.ID.Reference, b.ID.Reference) })
		entries := make([]any, len(rows))
		for i, row := range rows {
			entries[i] = row
		}
		peer, _ := mockTaskStore(t, append(slices.Clone(ownerReads), findTasksReply(memoryFileConflictCollection, entries...), ok)...)
		out, err := peer.ListRuntimeMemoryFileConflicts(t.Context(), claimProject, owner, "", "")
		if err != nil || len(out.Items) != memoryFileConflictPageSize || out.NextAfterID != rows[memoryFileConflictPageSize-1].ID.Reference {
			t.Fatalf("paged inbox lost its accepted boundary: %v", err)
		}
	})
}
