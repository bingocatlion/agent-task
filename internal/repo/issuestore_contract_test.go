// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
)

func TestSQLiteIssueStoreContract(t *testing.T) {
	testIssueStoreContract(t, openSQLiteContractFixture(t))
}

func TestPostgresIssueStoreContract(t *testing.T) {
	testIssueStoreContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_ISSUESTORE_DSN"))
}

func TestMySQLIssueStoreContract(t *testing.T) {
	testIssueStoreContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_ISSUESTORE_DSN"))
}

func testIssueStoreContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	second, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	var writes issuestore.Store = first.IssuesRepo
	var peer issuestore.Store = second.IssuesRepo
	if len(writes.Issues()) != 0 {
		t.Fatal("expected a fresh execution issue fixture")
	}

	t.Run("conversation draft deletion protects changed scope and delivery", func(t *testing.T) {
		const projectID, conversationID = "draft-delete-project", "draft-delete-conversation"
		for _, test := range []struct {
			id, project, conversation, status string
			dispatched                        bool
			want                              error
		}{
			{id: "moved", project: "new-project", conversation: conversationID, want: issuestore.ErrIssueScopeChanged},
			{id: "relinked", project: projectID, conversation: "new-conversation", want: issuestore.ErrIssueScopeChanged},
			{id: "delivered", project: projectID, conversation: conversationID, status: "in_review", want: issuestore.ErrIssueSucceeded},
			{id: "dispatched", project: projectID, conversation: conversationID, dispatched: true, want: issuestore.ErrIssueForceRequired},
			{id: "original-draft", project: projectID, conversation: conversationID},
		} {
			t.Run(test.id, func(t *testing.T) {
				id := "conversation-draft-delete-" + test.id
				if err := writes.PutIssue(domain.Issue{ID: id, Title: test.id, ProjectID: test.project,
					ConversationSessionID: test.conversation, Status: test.status}); err != nil {
					t.Fatal(err)
				}
				if test.dispatched {
					if err := first.PutTask(domain.Task{ID: id + "-task", IssueID: id, Status: "failed"}); err != nil {
						t.Fatal(err)
					}
				}
				if err := second.IssuesRepo.DeleteConversationDraft(id, projectID, conversationID); !errors.Is(err, test.want) {
					t.Fatalf("delete error = %v, want %v", err, test.want)
				}
				if _, found := peer.Issue(id); found != (test.want != nil) {
					t.Fatalf("issue present = %t after result %v", found, test.want)
				}
			})
		}
	})

	t.Run("latest task for exact Run identity", func(t *testing.T) {
		for i, run := range []string{"run-a", "run-a", "run-A", ""} {
			task := domain.Task{ID: fmt.Sprintf("link-%d", i), IssueID: fmt.Sprintf("issue-%d", i), RunID: run}
			if err := first.PutTask(task); err != nil {
				t.Fatal(err)
			}
		}
		var links issuestore.RunTaskReader = second.IssuesRepo
		for run, index := range map[string]int{"run-a": 1, "run-A": 2} {
			taskID, issueID, found := links.IssueTaskForRun(run)
			if !found || taskID != fmt.Sprintf("link-%d", index) || issueID != fmt.Sprintf("issue-%d", index) {
				t.Fatalf("unexpected link for %q: %q / %q, found=%t", run, taskID, issueID, found)
			}
		}
		for _, run := range []string{"", "RUN-A", "run-a "} {
			if _, _, found := links.IssueTaskForRun(run); found {
				t.Fatalf("accepted a different or empty Run ID %q", run)
			}
		}
	})

	t.Run("image order and rollback", func(t *testing.T) {
		issue := domain.Issue{ID: "issue-store-images", Title: "Images"}
		before := issuestore.Image{ID: "before", Name: "草稿 +100%.png", MediaType: "image/png", Data: []byte{0, 1, 2}}
		after := issuestore.Image{ID: "after", Name: "result.png", MediaType: "image/png", Data: []byte{3, 4}}
		if err := writes.CreateIssueWithImages(issue, []issuestore.Image{before, before}); err == nil {
			t.Fatal("duplicate image allowed")
		}
		if _, found := peer.Issue(issue.ID); found {
			t.Fatal("issue committed despite the duplicate image")
		}
		if _, err := peer.IssueImage(issue.ID, before.ID); !errors.Is(err, issuestore.ErrImageNotFound) {
			t.Fatalf("rolled-back image: %v", err)
		}
		if err := writes.CreateIssueWithImages(issue, []issuestore.Image{before, after}); err != nil {
			t.Fatal(err)
		}
		list, err := peer.IssueImages(issue.ID)
		if err != nil || len(list) != 2 || list[0].ID != before.ID || list[0].Name != before.Name ||
			list[1].ID != after.ID || len(list[0].Data) != 0 || list[0].MediaType != "" {
			t.Fatalf("unexpected image metadata or order: %+v, %v", list, err)
		}
		saved, err := peer.IssueImage(issue.ID, before.ID)
		if err != nil || saved.MediaType != before.MediaType || !bytes.Equal(saved.Data, before.Data) {
			t.Fatalf("incorrect image content: %+v, %v", saved, err)
		}
		if _, err := peer.IssueImage("different-issue", before.ID); !errors.Is(err, issuestore.ErrImageNotFound) {
			t.Fatalf("image read escaped issue scope: %v", err)
		}
	})

	t.Run("dispatch reservation and deletion policy", func(t *testing.T) {
		const id = "issue-store-reservation"
		if err := writes.PutIssue(domain.Issue{ID: id, Title: "Dispatch test"}); err != nil {
			t.Fatal(err)
		}
		task := domain.Task{ID: id + "-task", IssueID: id, Status: "queued"}
		if _, created, err := writes.ReserveIssueDispatch(task); err != nil || !created {
			t.Fatalf("could not reserve dispatch: %t %v", created, err)
		}
		if original, created, err := peer.ReserveIssueDispatch(task); err != nil || created || original.ID != task.ID {
			t.Fatalf("reservation did not replay: %+v %t %v", original, created, err)
		}
		if err := peer.DeleteIssueAfterRunCleanup(id, issuestore.DeleteForce); !errors.Is(err, issuestore.ErrIssueBusy) {
			t.Fatalf("force deletion bypassed active task: %v", err)
		}
		if _, err := peer.CloseIssue(id); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
			t.Fatalf("close bypassed active task: %v", err)
		}
		task.Status = "completed"
		if err := first.PutTask(task); err != nil {
			t.Fatal(err)
		}
		if err := peer.DeleteIssueAfterRunCleanup(id, issuestore.DeleteNormal); !errors.Is(err, issuestore.ErrIssueForceRequired) {
			t.Fatalf("normal deletion bypassed execution history: %v", err)
		}
		if err := peer.DeleteIssueAfterRunCleanup(id, issuestore.DeleteForce); err != nil {
			t.Fatal(err)
		}
		if _, _, err := writes.ReserveIssueDispatch(task); !errors.Is(err, issuestore.ErrIssueNotFound) {
			t.Fatalf("dispatch for deleted issue: %v", err)
		}
		if _, found := first.Task(task.ID); found {
			t.Fatal("issue deletion retained a task")
		}
	})

	t.Run("comment and delete across independent connections", func(t *testing.T) {
		for round := range 12 {
			id := fmt.Sprintf("issue-store-comment-%02d", round)
			comment := domain.IssueComment{ID: id + "-comment", IssueID: id, Body: "review"}
			if err := writes.PutIssue(domain.Issue{ID: id, Title: "Comment race"}); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			saved := make(chan error, 1)
			deleted := make(chan error, 1)
			go func() {
				<-start
				saved <- writes.PutComment(comment)
			}()
			go func() {
				<-start
				deleted <- peer.DeleteIssueAfterRunCleanup(id, issuestore.DeleteNormal)
			}()
			close(start)
			commentErr, deleteErr := <-saved, <-deleted
			if deleteErr != nil || (commentErr != nil && !errors.Is(commentErr, issuestore.ErrIssueNotFound)) {
				t.Fatalf("round %d comment/delete: %v / %v", round, commentErr, deleteErr)
			}
			if err := writes.PutComment(comment); !errors.Is(err, issuestore.ErrIssueNotFound) {
				t.Fatalf("round %d post-delete comment accepted: %v", round, err)
			}
			if comments := peer.Comments(id); len(comments) != 0 {
				t.Fatalf("round %d retained orphan comments: %+v", round, comments)
			}
		}
	})
}
