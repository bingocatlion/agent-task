// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoTaskMemoryCommitsVersionAndFencesReplay(t *testing.T) {
	// given
	lease, task := leaseFixture()
	p := task.ID.Scope
	ref := storage.MemoryRef{Project: p.Project, Scope: "task", TaskID: lease.TaskID, Key: "tests/handoff"}
	in := storage.RuntimeMemoryWrite{MemoryRef: ref, Body: "Protected task memory", ClaimToken: lease.ClaimToken, RequestID: "memory-write-1"}
	keyring := graphFixtureKeyring(t)
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(p)+"\x00"+p.Project)
	if err != nil {
		t.Fatal(err)
	}
	ok := mongoWriteAccepted()
	authority := append(claimFenceReplies(), findTasksReply(taskCollection, task))
	replies := append(authority[:len(authority):len(authority)], findTasksReply(receiptCollection), findTasksReply(memoryHeadCollection),
		findTasksReply(planContentKeyCollection), reflectMongoValue(bson.M{"tag": tag}),
		ok, ok, ok, ok, ok, ok, ok, ok)
	store, commands := mockTaskStore(t, replies...)
	store.contentKeys = keyring

	// when
	out, err := store.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)

	// then
	if err != nil || out.Version != 1 || out.Body != in.Body || out.Author != task.Value.Holder || !out.Created.Equal(claimTime) ||
		len(*commands) != 18 || (*commands)[17].CommandName != "commitTransaction" {
		t.Fatalf("memory revision was not committed: version %d, error %v", out.Version, err)
	}
	for i, collection := range []string{memoryRevisionCollection, memoryHeadCollection, agentCollection, taskCollection,
		projectCollection, eventCollection, receiptCollection} {
		cmd := (*commands)[10+i]
		if cmd.Command.Lookup(cmd.CommandName).StringValue() != collection ||
			cmd.Command.Lookup("txnNumber").AsInt64() != (*commands)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("write to %s escaped the memory transaction", collection)
		}
	}
	search := mongoUpdateFields(t, (*commands)[11].Command).Lookup("$set", "search").Document()
	if search.Lookup("version").AsInt64() != int64(out.Version) || search.Lookup("key_id").StringValue() != keyring.ActiveID() ||
		!search.Lookup("complete").Boolean() || bytes.Contains(search, []byte(in.Body)) {
		t.Fatal("protected projection did not advance atomically with the memory head")
	}
	saved := handoffReceiptFromInsert[memoryRevision](t, (*commands)[10].Command)
	receipt := handoffReceiptFromInsert[taskResultReceipt](t, (*commands)[16].Command)
	if bytes.Contains((*commands)[10].Command, []byte(in.Body)) || bytes.Contains(receipt.Body, []byte(in.Body)) ||
		bytes.Contains(receipt.Body, []byte(in.ClaimToken)) {
		t.Fatal("memory write or receipt exposed protected content")
	}
	headID := bson.M{"tenant": p.Tenant, "project": p.Project, "scope": ref.Scope, "task": ref.TaskID, "owner": "", "key": ref.Key}
	head := bson.M{"_id": headID, "version": 1, "retired": 0, "author": out.Author, "updated_at": claimTime}
	withReceipt := append(authority[:len(authority):len(authority)], findTasksReply(receiptCollection, receipt))

	t.Run("same key returns the stored revision without renewal", func(t *testing.T) {
		replay, seen := mockTaskStore(t, append(withReceipt[:len(withReceipt):len(withReceipt)], findTasksReply(memoryHeadCollection, head),
			findTasksReply(memoryRevisionCollection, saved), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
		replay.contentKeys = keyring
		again, err := replay.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		if err != nil || again != out || len(*seen) != 11 || (*seen)[10].CommandName != "commitTransaction" {
			t.Fatalf("original memory revision did not replay: %v", err)
		}
	})

	t.Run("retired body cannot be recovered from a write receipt", func(t *testing.T) {
		retired := bson.M{"_id": headID, "version": 1, "retired": 1, "author": out.Author, "updated_at": claimTime}
		replay, seen := mockTaskStore(t, append(withReceipt[:len(withReceipt):len(withReceipt)], findTasksReply(memoryHeadCollection, retired), ok)...)
		replay.contentKeys = keyring
		again, err := replay.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		assertClaimFault(t, err, "NOT_FOUND")
		if again.Body != "" || len(*seen) != 9 || (*seen)[8].CommandName != "abortTransaction" {
			t.Fatal("deleted revision reached the ciphertext collection")
		}
	})

	t.Run("lost lease blocks receipt lookup", func(t *testing.T) {
		stale := in
		stale.ClaimToken = "wrong-claim"
		replay, seen := mockTaskStore(t, append(authority[:len(authority):len(authority)], ok)...)
		_, err := replay.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, stale)
		assertClaimFault(t, err, "LEASE_LOST")
		if len(*seen) != 7 || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("stale lease reached receipt lookup")
		}
	})

	retired := memoryHead{ID: memoryKey(p, ref), Version: 1, Retired: 1, Author: out.Author, Updated: claimTime}
	beforeHead := append(slices.Clone(authority), findTasksReply(receiptCollection), findTasksReply(memoryHeadCollection, retired))
	t.Run("retired memory requires the exact current version to be recreated", func(t *testing.T) {
		stale := 0
		for _, expected := range []*int{nil, &stale} {
			recreate := in
			recreate.ExpectedVersion = expected
			peer, seen := mockTaskStore(t, append(slices.Clone(beforeHead), ok)...)
			_, err := peer.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, recreate)
			assertClaimFault(t, err, "CONFLICT")
			if len(*seen) != 9 || (*seen)[8].CommandName != "abortTransaction" {
				t.Fatal("unconditional or stale recreation reached a database write")
			}
		}
		recreate := in
		recreate.ExpectedVersion = &retired.Version
		recreated, seen := mockTaskStore(t, append(slices.Clone(beforeHead), replies[8:]...)...)
		recreated.contentKeys = keyring
		again, err := recreated.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, recreate)
		if err != nil || again.Version != 2 || again.Body != in.Body || len(*seen) != 18 {
			t.Fatalf("explicit recreation did not issue a new revision: %v", err)
		}
		fields := mongoUpdateFields(t, (*seen)[11].Command).Lookup("$set").Document()
		if fields.Lookup("retired").AsInt64() != 1 || fields.Lookup("version").AsInt64() != 2 {
			t.Fatal("recreation uncovered a deleted version")
		}
	})

	t.Run("identical fresh write keeps the version", func(t *testing.T) {
		duplicate := in
		duplicate.RequestID = "same-body-new-request"
		peer, seen := mockTaskStore(t, append(slices.Clone(authority), findTasksReply(receiptCollection),
			findTasksReply(memoryHeadCollection, head), replies[8], replies[9], findTasksReply(memoryRevisionCollection, saved),
			findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok, ok, ok, ok)...)
		peer.contentKeys = keyring
		again, err := peer.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, duplicate)
		if err != nil || again != out || len(*seen) != 16 || (*seen)[14].Command.Lookup("insert").StringValue() != receiptCollection {
			t.Fatalf("identical content did not reuse the existing revision: %v", err)
		}
	})

	t.Run("receipt failure aborts the revision and lease renewal", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		peer, seen := mockTaskStore(t, append(slices.Clone(replies[:16]), failure, ok)...)
		peer.contentKeys = keyring
		again, err := peer.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		if err == nil || again.Version != 0 || len(*seen) != 18 || (*seen)[17].CommandName != "abortTransaction" {
			t.Fatalf("receipt failure returned an uncommitted revision: v%d (%v)", again.Version, err)
		}
	})

	t.Run("database errors cannot surface an uncommitted write", func(t *testing.T) {
		failure := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, step := range []struct {
			name string
			at   int
		}{
			{"credential", 0}, {"head", 7}, {"content key", 8}, {"revision", 10}, {"new head", 11}, {"renewal", 12},
		} {
			t.Run(step.name, func(t *testing.T) {
				peer, seen := mockTaskStore(t, append(slices.Clone(replies[:step.at]), failure, ok)...)
				peer.contentKeys = keyring
				result, err := peer.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
				if err == nil || result.Version != 0 || (*seen)[len(*seen)-1].CommandName == "commitTransaction" {
					t.Fatalf("failure returned a memory revision: v%d (%v)", result.Version, err)
				}
			})
		}
	})

	t.Run("unknown commit returns a recovery code without leaking the body", func(t *testing.T) {
		unknown := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 50},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}
		rejected := append(slices.Clone(replies[:17]), unknown, ok)
		readback := append(workerReceiptAuthorityReplies(), findTasksReply(taskCollection, task), findTasksReply(receiptCollection), ok)
		peer, seen := mockTaskStore(t, append(rejected, readback...)...)
		peer.contentKeys = keyring
		result, err := peer.PutRuntimeMemory(t.Context(), claimProject, lease.Credential, in)
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		want := []string{"abortTransaction", "find", "find", "find", "find", "find", "find", "find", "abortTransaction"}
		var commands []string
		for _, command := range (*seen)[18:] {
			commands = append(commands, command.CommandName)
		}
		if !slices.Equal(commands, want) {
			t.Fatalf("memory receipt readback issued unexpected commands: %v", commands)
		}
		if result.Version != 0 || result.Body != "" {
			t.Fatal("unknown commit returned an unconfirmed revision")
		}
	})

	t.Run("latest read returns the encrypted revision via its head", func(t *testing.T) {
		workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}))
		peer, seen := mockTaskStore(t, append(workerRead, findTasksReply(memoryHeadCollection, head),
			findTasksReply(memoryRevisionCollection, saved), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
		peer.contentKeys = keyring
		again, err := peer.ReadRuntimeMemory(t.Context(), claimProject, lease.Credential, ref)
		if err != nil || again != out || len(*seen) != 8 || (*seen)[7].CommandName != "commitTransaction" {
			t.Fatalf("latest visible memory did not round-trip: %v", err)
		}
	})

	t.Run("private and file scope enforce ownership before fetching a head", func(t *testing.T) {
		for _, denied := range []storage.MemoryRef{
			{Project: ref.Project, Scope: "agent", Owner: "second-agent", Key: ref.Key},
			{Project: ref.Project, Scope: "file", Key: ref.Key},
		} {
			workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}))
			peer, seen := mockTaskStore(t, append(workerRead, ok)...)
			_, err := peer.ReadRuntimeMemory(t.Context(), claimProject, lease.Credential, denied)
			assertClaimFault(t, err, "FORBIDDEN")
			if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
				t.Fatal("unauthorized visibility scope reached the memory collection")
			}
		}
	})

	t.Run("corrupt or missing revision cannot return a body", func(t *testing.T) {
		foreign := saved
		foreign.ID.Memory.Project.Project = "other-project"
		badSize := saved
		badSize.Size++
		invalidSize := saved
		invalidSize.Size = -1
		badAuthor := saved
		badAuthor.Author = "other-author"
		badEnvelope := saved
		badEnvelope.Content = []byte("malformed ciphertext")
		tampered := saved
		tampered.Created = tampered.Created.Add(time.Second)
		errorReply := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: 2}}
		for _, tt := range []struct {
			name     string
			row      bson.D
			keyCheck bool
		}{
			{"missing", findTasksReply(memoryRevisionCollection), false},
			{"failed read", errorReply, false},
			{"foreign project", findTasksReply(memoryRevisionCollection, foreign), false},
			{"head author mismatch", findTasksReply(memoryRevisionCollection, badAuthor), false},
			{"invalid ciphertext", findTasksReply(memoryRevisionCollection, badEnvelope), false},
			{"invalid stored size", findTasksReply(memoryRevisionCollection, invalidSize), false},
			{"mismatched size", findTasksReply(memoryRevisionCollection, badSize), true},
			{"tampered timestamp", findTasksReply(memoryRevisionCollection, tampered), true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}),
					findTasksReply(memoryHeadCollection, head), tt.row)
				if tt.keyCheck {
					workerRead = append(workerRead, findTasksReply(planContentKeyCollection, bson.M{"tag": tag}))
				}
				peer, seen := mockTaskStore(t, append(workerRead, ok)...)
				peer.contentKeys = keyring
				result, err := peer.ReadRuntimeMemory(t.Context(), claimProject, lease.Credential, ref)
				if err == nil || result.Body != "" || (*seen)[len(*seen)-1].CommandName != "abortTransaction" {
					t.Fatal("unreadable revision reached the caller")
				}
			})
		}
	})

	t.Run("matching ciphertext still requires a registered project key", func(t *testing.T) {
		workerRead := append(claimFenceReplies()[:3:3], findTasksReply(projectCollection, projectState{ID: p}))
		peer, _ := mockTaskStore(t, append(workerRead, findTasksReply(memoryHeadCollection, head),
			findTasksReply(memoryRevisionCollection, saved), findTasksReply(planContentKeyCollection), ok)...)
		peer.contentKeys = keyring
		result, err := peer.ReadRuntimeMemory(t.Context(), claimProject, lease.Credential, ref)
		if err == nil || result.Body != "" {
			t.Fatal("an unregistered key was used to open a revision")
		}
	})

	t.Run("Owner cannot create memory for a missing task", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(taskCollection), ok)...)
		_, err := peer.PutRuntimeMemory(t.Context(), claimProject, "fixture-owner", in)
		assertClaimFault(t, err, "NOT_FOUND")
		if len(*seen) != 5 || (*seen)[4].CommandName != "abortTransaction" {
			t.Fatal("missing task reached memory writes")
		}
	})
}

func TestMongoMemoryRejectsInvalidInputBeforeAccessingDatabase(t *testing.T) {
	store := &Store{}
	ref := storage.MemoryRef{Project: claimProject.Project, Scope: "project", Key: "research"}
	for _, in := range []storage.RuntimeMemoryWrite{
		{MemoryRef: ref},
		{MemoryRef: ref, Body: strings.Repeat("x", maxRuntimeMemoryBytes+1)},
		{MemoryRef: ref, Body: "body", RequestID: "!invalid"},
		{MemoryRef: storage.MemoryRef{Project: claimProject.Project, Scope: "task", Key: "no-task"}, Body: "body"},
		{MemoryRef: storage.MemoryRef{Project: claimProject.Project, Scope: "other", Key: "invalid-scope"}, Body: "body"},
	} {
		_, err := store.PutRuntimeMemory(t.Context(), claimProject, "fixture-owner", in)
		assertClaimFault(t, err, "VALIDATION")
	}
	ref.Version = -1
	_, err := store.ReadRuntimeMemory(t.Context(), claimProject, "fixture-owner", ref)
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.ListRuntimeMemoryHistory(t.Context(), claimProject, "fixture-owner", ref, "")
	assertClaimFault(t, err, "VALIDATION")
	_, err = store.DeleteRuntimeMemory(t.Context(), claimProject, "fixture-owner", storage.RuntimeMemoryDelete{MemoryRef: ref})
	assertClaimFault(t, err, "VALIDATION")
}
