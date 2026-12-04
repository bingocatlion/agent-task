// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoTaskDocumentWriteFencesAndSealsRevision(t *testing.T) {
	// given
	lease, task := leaseFixture()
	task.Value.Change = "feature"
	keyring := graphFixtureKeyring(t)
	project := keyForProject(claimProject)
	tag, err := keyring.VerificationTag(keyring.ActiveID(), planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeDocumentDraft{
		DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.Project, TaskID: lease.TaskID}, Name: "guide"},
		MediaType:   "text/markdown",
		Content:     []byte("A protected handover note"),
		ClaimToken:  lease.ClaimToken,
		RequestID:   "write-guide",
	}
	ok := mongoWriteAccepted()
	replies := append(claimFenceReplies(), findTasksReply(taskCollection, task), findTasksReply(receiptCollection),
		findTasksReply(planContentKeyCollection), reflectMongoValue(map[string]any{"tag": tag}), findTasksReply(planDocumentCollection),
		ok, ok, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)
	store.contentKeys = keyring

	// when
	meta, err := store.PutRuntimeDocument(t.Context(), claimProject, lease.Credential, in)

	// then
	if err != nil || meta.Version != 1 || meta.Change != task.Value.Change || meta.TaskID != lease.TaskID ||
		meta.Author != task.Value.Holder || meta.Size != len(in.Content) || len(*seen) != 17 {
		t.Fatalf("document and lease transaction failed: %+v (%v)", meta, err)
	}
	for i, name := range []string{planDocumentCollection, agentCollection, taskCollection, projectCollection, eventCollection, receiptCollection} {
		cmd := (*seen)[10+i]
		if cmd.Command.Lookup(cmd.CommandName).StringValue() != name ||
			cmd.Command.Lookup("txnNumber").AsInt64() != (*seen)[0].Command.Lookup("txnNumber").AsInt64() {
			t.Fatalf("write to %s escaped the document transaction", name)
		}
	}
	if (*seen)[16].CommandName != "commitTransaction" || bytes.Contains((*seen)[10].Command, in.Content) ||
		bytes.Contains((*seen)[15].Command, in.Content) || bytes.Contains((*seen)[15].Command, []byte(lease.ClaimToken)) {
		t.Fatal("document or receipt contains protected data")
	}

	t.Run("scoped document reads decrypt the requested revision", func(t *testing.T) {
		saved := handoffReceiptFromInsert[documentRevision](t, (*seen)[10].Command)
		projectReply := findTasksReply(projectCollection, projectState{ID: project})
		peer, commands := mockTaskStore(t, append(ownerReviewFence()[:2:2], projectReply, findTasksReply(taskCollection, task),
			findTasksReply(planDocumentCollection, saved), findTasksReply(planContentKeyCollection, bson.M{"tag": tag}), ok)...)
		peer.contentKeys = keyring
		doc, err := peer.ReadRuntimePlanDocument(t.Context(), claimProject, "fixture-owner", meta.DocumentRef)
		if err != nil || doc.DocumentMeta != meta || !bytes.Equal(doc.Content, in.Content) || len(*commands) != 7 {
			t.Fatalf("document revision did not round-trip: %+v (%v)", doc.DocumentMeta, err)
		}
		query := (*commands)[4].Command.Lookup("filter", "_id").Document()
		if query.Lookup("tenant").StringValue() != project.Tenant || query.Lookup("project").StringValue() != project.Project ||
			query.Lookup("task").StringValue() != lease.TaskID || query.Lookup("version").AsInt64() != 1 {
			t.Fatal("document lookup did not use the exact requested coordinates")
		}
	})

	t.Run("list groups latest metadata without fetching content", func(t *testing.T) {
		row := documentRevision{ID: documentKey(project, meta.DocumentRef), Meta: meta}
		peer, commands := mockTaskStore(t, append(ownerReviewFence()[:2:2], findTasksReply(projectCollection, projectState{ID: project}),
			findTasksReply(taskCollection, task), findTasksReply(planDocumentCollection, row), ok)...)
		docs, err := peer.ListRuntimePlanDocuments(t.Context(), claimProject, "fixture-owner", in.DocumentScope)
		if err != nil || len(docs) != 1 || docs[0] != meta || len(*commands) != 6 {
			t.Fatalf("document metadata did not round-trip: %+v (%v)", docs, err)
		}
		stages, err := (*commands)[4].Command.Lookup("pipeline").Array().Values()
		if err != nil || len(stages) != 6 ||
			stages[0].Document().Lookup("$match", "_id.change").StringValue() != task.Value.Change ||
			stages[1].Document().Lookup("$sort", "_id.version").AsInt64() != -1 ||
			stages[2].Document().Lookup("$project", "meta").AsInt64() != 1 ||
			stages[3].Document().Lookup("$group", "_id").StringValue() != "$_id.name" {
			t.Fatal("list did not use the document scope and latest metadata projection")
		}
	})

	t.Run("losing the claim fences receipt replay", func(t *testing.T) {
		peer, seen := mockTaskStore(t, append(claimFenceReplies(), findTasksReply(taskCollection, task), ok)...)
		stale := in
		stale.ClaimToken = "stale-claim"
		_, err := peer.PutRuntimeDocument(t.Context(), claimProject, lease.Credential, stale)
		assertClaimFault(t, err, "LEASE_LOST")
		if len(*seen) != 7 || (*seen)[6].CommandName != "abortTransaction" {
			t.Fatal("stale claim reached receipt lookup")
		}
	})
}
