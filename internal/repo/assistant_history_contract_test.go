// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
)

func TestAssistantHistoryStoreSQLContract(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		testAssistantHistoryStore(t, openSQLiteContractFixture(t))
	})
	t.Run("MySQL", func(t *testing.T) {
		testAssistantHistoryStore(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_ASSISTANT_HISTORY_DSN"))
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		testAssistantHistoryStore(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_ASSISTANT_HISTORY_DSN"))
	})
}

func testAssistantHistoryStore(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var primary, alternate assistantstore.History = first.AssistantRepo, peer.AssistantRepo
	const owner, participant = int64(751), int64(752)
	const privateID, projectChatID = "history-contract-private", "history-contract-project-chat"
	const projectID, runID = "history-contract-project", "history-contract-loop"
	if _, found := alternate.AssistantSessionMetadata(privateID); found {
		t.Fatal("expected a fresh SQL conversation fixture")
	}
	// Create the input through the historical row shape. Current writes fill in
	// execution, participants and source before persisting a payload.
	legacyTime := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	legacy := assistantSessionRow{ID: privateID, UserID: owner, Title: "Legacy title", Model: "legacy-model",
		Created: &legacyTime, Updated: &legacyTime, Payload: []byte(`{"messages":[{"role":"user","content":"first legacy turn"},{"role":"assistant","content":"last legacy reply"}]}`)}
	if err := first.DB.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	if _, found := alternate.AssistantSession(participant, privateID); found {
		t.Fatal("a different owner's history contained the private conversation")
	}
	tail, count, found := alternate.AssistantSessionRecent(owner, privateID, 1)
	if !found || tail.UserID != owner || count != 2 || len(tail.Messages) != 1 || tail.Messages[0].Content != "last legacy reply" ||
		tail.Title != legacy.Title || tail.Model != legacy.Model || tail.Mode() != domain.AssistantModePlatform || tail.Execution().Pool != domain.ExecutionModeCloud {
		t.Fatalf("legacy history did not retain its metadata, defaults and indexed tail: %+v count=%d", tail, count)
	}
	if got := alternate.ListAssistantSessions(owner); len(got) != 1 || got[0].ID != privateID || len(got[0].Messages) != 0 {
		t.Fatalf("owner list did not project a transcript-free summary: %+v", got)
	}
	if got := alternate.AssistantSessionMessageCounts([]string{privateID}); got[privateID] != 2 {
		t.Fatalf("history summary lost the legacy transcript count: %+v", got)
	}

	if err := primary.PutAssistantSession(owner, domain.AssistantSession{ID: projectChatID, ProjectID: projectID, Title: "Project discussion",
		Messages: []domain.AssistantMessage{{Role: "user", Content: "project turn", AuthorID: owner, AuthorName: "Author"}}}); err != nil {
		t.Fatal(err)
	}
	meta, found := alternate.ProjectAssistantSession(projectChatID)
	if !found || meta.UserID != owner || meta.ProjectID != projectID || len(meta.Messages) != 0 {
		t.Fatalf("cross-user ownership metadata was wrong: %+v", meta)
	}
	if linked, err := alternate.LinkAssistantSessionIssue(owner, projectChatID, "former-project", "stale-issue"); linked || !errors.Is(err, assistantstore.ErrSessionProjectChanged) {
		t.Fatalf("link accepted the previous project: %t, %v", linked, err)
	}
	if linked, err := primary.LinkAssistantSessionIssue(owner, projectChatID, projectID, "original-issue"); err != nil || !linked {
		t.Fatalf("issue link was not stored: %t, %v", linked, err)
	}
	if linked, err := alternate.LinkAssistantSessionIssue(owner, projectChatID, projectID, "later-issue"); err != nil || linked {
		t.Fatalf("another dispatch replaced the original link: %t, %v", linked, err)
	}
	if got, ok := alternate.AssistantSession(owner, projectChatID); !ok || got.IssueID != "original-issue" || !got.UpdatedAt.Equal(meta.UpdatedAt) {
		t.Fatalf("issue linking changed the transcript version or lost the original issue: %+v", got)
	}
	if _, found := alternate.ProjectAssistantSession(privateID); found {
		t.Fatal("private history returned project-sharing metadata")
	}
	// Legacy run discussions carry authors into the first one-per-Run transcript.
	if err := primary.PutAssistantSession(participant, domain.AssistantSession{ID: "history-contract-legacy-run", RunID: runID, ProjectID: projectID,
		Messages: []domain.AssistantMessage{{Role: "user", Content: "legacy run discussion"}}}); err != nil {
		t.Fatal(err)
	}
	shared, err := primary.EnsureRunAssistantSession(runID, projectID, "Shared LOOP", owner)
	if err != nil || shared.ID != assistantstore.RunAssistantSessionID(runID) || !shared.Shared || len(shared.Messages) != 1 ||
		shared.Messages[0].Content != "legacy run discussion" || shared.Messages[0].AuthorID != participant {
		t.Fatalf("shared root did not recover the legacy discussion and author: %+v (%v)", shared, err)
	}
	sameRoot, err := alternate.EnsureRunAssistantSession(runID, projectID, "Duplicate LOOP", participant)
	if err != nil || sameRoot.ID != shared.ID || sameRoot.UserID != owner || sameRoot.Title != shared.Title {
		t.Fatalf("a second owner changed the stable shared root: %+v (%v)", sameRoot, err)
	}
	sharedRows, projectRows := alternate.ListCrossUserAssistantSessions(participant)
	if len(sharedRows) != 1 || sharedRows[0].ID != shared.ID || len(sharedRows[0].Messages) != 0 ||
		len(projectRows) != 1 || projectRows[0].ID != projectChatID || len(projectRows[0].Messages) != 0 {
		t.Fatalf("cross-user summaries confused personal, project and run history: shared=%+v project=%+v", sharedRows, projectRows)
	}

	withReceipt := shared
	withReceipt.Messages = append(slices.Clone(shared.Messages), domain.AssistantMessage{Role: "user", Content: "已通过 MCP 执行 fixture", AuthorID: owner})
	if err := primary.PutSharedAssistantReceipt(owner, withReceipt, shared); err != nil {
		t.Fatal(err)
	}
	if err := alternate.PutSharedAssistantReceipt(owner, shared, shared); err == nil {
		t.Fatal("stale shared receipt replaced the current transcript")
	}
	liveRoot, found := alternate.SharedAssistantSession(shared.ID)
	if !found || len(liveRoot.Messages) != 2 || liveRoot.Messages[1].Content != withReceipt.Messages[1].Content {
		t.Fatalf("original shared receipt was lost: %+v", liveRoot)
	}
	branch := domain.AssistantSession{ID: "sop-branch-history-contract", UserID: participant, ProjectID: projectID, RunID: runID,
		Shared: true, ParentSessionID: shared.ID, RootSessionID: shared.ID, Messages: slices.Clone(liveRoot.Messages)}
	if err := alternate.CreateAssistantSessionBranch(shared, branch); err == nil {
		t.Fatal("an old source snapshot was accepted for branching")
	}
	if err := alternate.CreateAssistantSessionBranch(liveRoot, branch); err != nil {
		t.Fatal(err)
	}
	before, found := primary.SharedAssistantSession(branch.ID)
	if !found || before.UserID != participant || before.ParentSessionID != shared.ID || before.RootSessionID != shared.ID || before.Execution() != liveRoot.Execution() {
		t.Fatalf("branch did not preserve lineage, ownership and execution binding: %+v", before)
	}
	edit := domain.AssistantMessage{Role: "user", Content: "edited branch turn", AuthorID: participant}
	if err := primary.ReplaceAssistantTurn(before, 0, edit); err != nil {
		t.Fatal(err)
	}
	if err := alternate.ReplaceAssistantTurn(before, 0, domain.AssistantMessage{Role: "user", Content: "stale edit"}); err == nil {
		t.Fatal("a stale branch edit was accepted")
	}
	after, found := alternate.SharedAssistantSession(branch.ID)
	if !found || after.HistoryRevision != before.HistoryRevision+1 || len(after.Messages) != 1 || after.Messages[0].Content != edit.Content {
		t.Fatalf("branch edit lost its transcript or revision: %+v", after)
	}
	if root, found := primary.SharedAssistantSession(shared.ID); !found || root.HistoryRevision != liveRoot.HistoryRevision || len(root.Messages) != 2 {
		t.Fatalf("editing a branch changed its source root: %+v", root)
	}
	if err := alternate.SetAssistantSessionTitle(owner, shared.ID, projectID, "Retitled LOOP"); !errors.Is(err, assistantstore.ErrSessionTitleLocked) {
		t.Fatalf("shared run title lost its history contract: %v", err)
	}
	if err := alternate.SetAssistantSessionTitle(owner, privateID, "different-project", "Retitle"); !errors.Is(err, assistantstore.ErrSessionProjectChanged) {
		t.Fatalf("retitle did not fence a changed project: %v", err)
	}
	if err := alternate.SetAssistantSessionTitle(owner, privateID, "", "Renamed legacy chat"); err != nil {
		t.Fatal(err)
	}
	if err := primary.SetAssistantSessionArchived(owner, privateID, true); err != nil {
		t.Fatal(err)
	}
	if got, found := alternate.AssistantSession(owner, privateID); !found || !got.TitleEdited || !got.Archived || got.Title != "Renamed legacy chat" || len(got.Messages) != 2 {
		t.Fatalf("renaming and archiving changed legacy history: %+v", got)
	}
	if err := alternate.DeleteAssistantSession(participant, privateID); err == nil {
		t.Fatal("the other owner deleted a private conversation")
	}
	if err := alternate.DeleteAssistantSession(owner, privateID); err != nil {
		t.Fatal(err)
	}
	if _, found := primary.AssistantSessionMetadata(privateID); found {
		t.Fatal("deleted history remained visible to the other adapter")
	}
}
