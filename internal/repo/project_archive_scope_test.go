// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
)

func TestSQLArchivePreventsWorkFromEnteringThroughLegacyScopeChanges(t *testing.T) {
	open := openSQLiteContractFixture(t)
	primary := requireArchiveSQLStore(t, open)
	peer := requireArchiveSQLStore(t, open)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID, otherID = "archived-scope", "live-scope"
	must(primary.PutProject(domain.Project{ID: projectID, Name: "Archived project", OwnerID: 8}))
	must(primary.PutProject(domain.Project{ID: otherID, Name: "Live project", OwnerID: 8}))
	historical := domain.Issue{ID: "archived-issue", Title: "Historical issue", ProjectID: projectID}
	incoming := domain.Issue{ID: "incoming-issue", Title: "Live issue", ProjectID: otherID}
	must(primary.PutIssue(historical))
	must(primary.PutIssue(incoming))
	task := domain.Task{ID: "incoming-first-run", IssueID: incoming.ID, Status: "queued"}
	_, created, err := primary.ReserveIssueDispatchForProject(task, otherID)
	must(err)
	if !created {
		t.Fatal("missing live first-run reservation")
	}
	moved := incoming
	moved.ProjectID = projectID
	moveErr := peer.PutIssue(moved)
	if conflict, ok := apperr.As(moveErr); !ok || conflict.Kind != apperr.Conflict {
		t.Fatalf("an Issue moved away from an unresolved first-run reservation: %v", moveErr)
	}
	// Changing fields without changing the scope leaves existing Issue
	// operations and historical maintenance available.
	incoming.Title = "Updated live issue"
	must(peer.PutIssue(incoming))
	must(primary.ReleaseTaskReservation(task.ID))
	archive := archiveCommandFor(t, primary)
	receipt, err := archive.ArchiveProject(t.Context(), projectstore.ArchiveRequest{ProjectID: projectID, ActorID: 8, At: time.Now()})
	must(err)
	if receipt.Project.ArchivedAt == nil {
		t.Fatalf("unexpected blockers on the target project: %+v", receipt.Work)
	}
	historical.Title = "Edited historical issue"
	must(peer.PutIssue(historical))
	if err := peer.PutIssue(moved); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("moving an Issue into the archive returned %v", err)
	}
	if err := peer.CreateIssueWithImages(domain.Issue{ID: "new-archive-issue", ProjectID: projectID, Title: "New issue"}, nil); !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("creating an Issue in the archive returned %v", err)
	}
	if issue, found := primary.Issue(incoming.ID); !found || issue.ProjectID != otherID || issue.Title != incoming.Title {
		t.Fatalf("a rejected move rewrote the Issue: %+v", issue)
	}

	run := domain.Run{ID: "legacy-scope-workspace", Status: "waiting", Kind: domain.RunKindWorkspace}
	must(primary.PutRun(run))
	if linked, err := peer.LinkConversationRunIssue(run.ID, historical.ID); linked || !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("a live legacy Run entered the archive: linked=%t, %v", linked, err)
	}
	if linked, err := peer.LinkConversationRunIssue(run.ID, incoming.ID); !linked || err != nil {
		t.Fatalf("linking a live Issue failed: linked=%t, %v", linked, err)
	}
	header, err := primary.RunHeader(run.ID)
	must(err)
	if header.ExecutionContext.IssueID != incoming.ID {
		t.Fatal("the rejected archived link replaced the active legacy Run's Issue")
	}
}
