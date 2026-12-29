// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/spacestore"
)

func TestSQLiteSpaceRegistrationContract(t *testing.T) {
	testSpaceRegistrationContract(t, openSQLiteContractFixture(t))
}

func TestMySQLSpaceRegistrationContract(t *testing.T) {
	testSpaceRegistrationContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_MYSQL_DSN"))
}

func TestPostgresSpaceRegistrationContract(t *testing.T) {
	testSpaceRegistrationContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_REGISTRATION_POSTGRES_DSN"))
}

func testSpaceRegistrationContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	ctx := t.Context()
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
	var primary, observer spacestore.Store = first.SpacesRepo, peer.SpacesRepo

	const projectID = "space-registration-project"
	const owner, initialMember, invitedMember = int64(8501), int64(8502), int64(8503)
	for _, user := range []domain.User{
		{ID: owner, LoginName: "registration-owner"}, {ID: initialMember, LoginName: "registration-member"}, {ID: invitedMember, LoginName: "registration-invitee"},
	} {
		if err := first.PutUser(user); err != nil {
			t.Fatal(err)
		}
	}
	project := domain.Project{ID: projectID, Key: "SCR", Name: "Registration contract", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: initialMember, Role: "member"}, {UserID: invitedMember, Role: "viewer"}}}
	if err := first.PutProject(project); err != nil {
		t.Fatal(err)
	}
	const issueID, otherIssueID = "space-registration-issue", "space-registration-other-issue"
	for _, id := range []string{issueID, otherIssueID} {
		if err := first.PutIssue(domain.Issue{ID: id, ProjectID: projectID, Title: id, Status: "todo",
			Priority: "medium", Kind: "issue", Source: "local"}); err != nil {
			t.Fatal(err)
		}
	}
	legacy := domain.ChatRoom{ID: "registration-legacy-room", ProjectID: projectID, Name: "Legacy room", CreatedBy: owner}
	if err := first.PutRoom(legacy); err != nil {
		t.Fatal(err)
	}
	legacy, ok := peer.Room(legacy.ID)
	if !ok {
		t.Fatal("legacy room was not persisted")
	}
	legacySpace, err := observer.SpaceForRoom(ctx, legacy)
	if err != nil || legacySpace.ID != legacy.ID || legacySpace.ProjectID != projectID || !legacySpace.CreatedAt.Equal(legacy.CreatedAt) {
		t.Fatalf("legacy projection = %+v, %v", legacySpace, err)
	}
	var count int64
	if err := peer.DB.Model(&requirementSpaceRow{}).Where("id = ?", legacy.ID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("legacy read materialized a space row: %d, %v", count, err)
	}
	newName, newSummary, pinned := "Renamed legacy room", "First metadata", true
	renamed, materialized, err := primary.ChangeSpace(ctx, projectID, legacy.ID, spacestore.Change{
		Title: &newName, Summary: &newSummary, Pinned: &pinned,
	})
	if err != nil || renamed.Name != newName || materialized.Summary != newSummary || !materialized.Pinned ||
		!materialized.CreatedAt.Equal(legacy.CreatedAt) || !materialized.UpdatedAt.Equal(renamed.UpdatedAt) {
		t.Fatalf("materialization and rename = %+v, %+v, %v", renamed, materialized, err)
	}
	if _, _, err := observer.ChangeSpace(ctx, "foreign-project", legacy.ID, spacestore.Change{Title: &newSummary}); !errors.Is(err, spacestore.ErrNotFound) {
		t.Fatalf("wrong-project rename error = %v", err)
	}

	reg := spacestore.Registration{Room: domain.ChatRoom{ID: "reg-room-a", ProjectID: projectID, Name: "Registered space", CreatedBy: owner},
		Summary: "Linked", IssueID: issueID, Creator: &domain.SpaceMember{UserID: owner, Name: "Owner", AddedBy: owner},
		Members:   []domain.SpaceMember{{UserID: initialMember, Name: "Member", AddedBy: owner}},
		Milestone: &domain.ChatMessage{ID: "reg-note-a", UserID: owner, Kind: domain.ChatKindMilestone}}
	concurrent := reg
	concurrent.Room.ID = "reg-room-b"
	concurrent.Milestone = &domain.ChatMessage{ID: "reg-note-b", UserID: owner, Kind: domain.ChatKindMilestone}
	type attempt struct {
		result spacestore.RegisteredSpace
		err    error
	}
	start := make(chan struct{})
	finished := make(chan attempt, 2)
	for _, work := range []struct {
		store spacestore.Store
		reg   spacestore.Registration
	}{{primary, reg}, {observer, concurrent}} {
		go func() {
			<-start
			got, err := work.store.RegisterSpace(ctx, work.reg)
			finished <- attempt{got, err}
		}()
	}
	close(start)
	a, b := <-finished, <-finished
	if a.err != nil || b.err != nil || a.result.Room.ID == "" || a.result.Room.ID != b.result.Room.ID ||
		a.result.Created == b.result.Created || a.result.Space.IssueID != issueID || b.result.Space.IssueID != issueID {
		t.Fatalf("concurrent registrations = %+v and %+v", a, b)
	}
	rooms, err := observer.SpaceRooms(ctx, projectID)
	if err != nil || len(rooms) != 2 {
		t.Fatalf("registered and legacy rooms = %+v, %v", rooms, err)
	}
	registered := a.result.Room
	members, err := observer.ListSpaceMembers(ctx, registered.ID)
	if err != nil || len(members) != 2 || members[0].UserID != owner || members[1].UserID != initialMember ||
		members[1].SpaceID != registered.ID || members[1].AddedAt.IsZero() {
		t.Fatalf("atomic room roster = %+v, %v", members, err)
	}
	messages := peer.Messages(registered.ID, 10)
	if len(messages) != 1 || messages[0].Kind != domain.ChatKindMilestone || messages[0].IssueID != issueID || messages[0].IssueNumber <= 0 {
		t.Fatalf("atomic room milestone = %+v", messages)
	}
	withBadRoster := reg
	withBadRoster.Members = []domain.SpaceMember{{UserID: 99991, Name: "Outsider"}}
	if got, err := observer.RegisterSpace(ctx, withBadRoster); err != nil || got.Created || got.Room.ID != registered.ID {
		t.Fatalf("reopen should return current room before applying roster changes: %+v, %v", got, err)
	}

	if _, _, err := primary.ChangeSpace(ctx, projectID, legacy.ID, spacestore.Change{IssueID: issueID}); !errors.Is(err, spacestore.ErrIssueChanged) {
		t.Fatalf("linking the same issue to a second room error = %v", err)
	}

	// Force the last write to fail with an existing timeline key. A successful
	// retry with a fresh key must be able to create all four entities.
	existing := domain.ChatMessage{ID: "registration-occupied-note", RoomID: legacy.ID, Kind: domain.ChatKindText, Body: "Keep"}
	if err := first.PutMessage(existing); err != nil {
		t.Fatal(err)
	}
	conflict := reg
	conflict.Room.ID, conflict.IssueID = "registration-rollback-room", otherIssueID
	conflict.Milestone = &existing
	if _, err := primary.RegisterSpace(ctx, conflict); err == nil {
		t.Fatal("registration with an occupied milestone key succeeded")
	}
	if _, found := peer.Room(conflict.Room.ID); found {
		t.Fatal("failed registration left a room")
	}
	if got, err := observer.ListSpaceMembers(ctx, conflict.Room.ID); err != nil || len(got) != 0 {
		t.Fatalf("failed registration left members: %+v, %v", got, err)
	}
	if err := peer.DB.Model(&requirementSpaceRow{}).Where("id = ?", conflict.Room.ID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("failed registration left requirement state: %d, %v", count, err)
	}
	conflict.Milestone = &domain.ChatMessage{ID: "registration-retry-note", Kind: domain.ChatKindMilestone}
	if result, err := observer.RegisterSpace(ctx, conflict); err != nil || !result.Created || len(result.Members) != 2 {
		t.Fatalf("registration after recovery = %+v, %v", result, err)
	}

	invitee := domain.SpaceMember{SpaceID: registered.ID, UserID: invitedMember, Name: "Invitee", Title: "Viewer", AddedBy: owner}
	if err := primary.SetSpaceMember(ctx, projectID, invitee, &existing); err == nil {
		t.Fatal("invitation with an occupied note key succeeded")
	}
	if got, err := observer.ListSpaceMembers(ctx, registered.ID); err != nil || len(got) != 2 {
		t.Fatalf("failed invitation changed roster: %+v, %v", got, err)
	}
	invite := domain.ChatMessage{ID: "registration-invite", Kind: domain.ChatKindMilestone, Body: "Invited"}
	if err := primary.SetSpaceMember(ctx, projectID, invitee, &invite); err != nil {
		t.Fatal(err)
	}
	invitee.Title = "Updated"
	invite.ID = "registration-duplicate-invite"
	if err := observer.SetSpaceMember(ctx, projectID, invitee, &invite); err != nil {
		t.Fatal(err)
	}
	if got := peer.Messages(registered.ID, 10); len(got) != 2 {
		t.Fatalf("member edit duplicated invitation: %+v", got)
	}
	if err := primary.RemoveSpaceMember(ctx, "foreign-project", registered.ID, invitedMember); !errors.Is(err, spacestore.ErrNotFound) {
		t.Fatalf("wrong project removal error = %v", err)
	}
	if err := primary.RemoveSpaceMember(ctx, projectID, registered.ID, invitedMember); err != nil {
		t.Fatal(err)
	}
	if got, err := observer.ListSpaceMembers(ctx, registered.ID); err != nil || len(got) != 2 {
		t.Fatalf("member annotations after removal: %+v, %v", got, err)
	}

	const attachmentID = "registration-file"
	attachment := domain.ChatMessage{ID: "registration-attachment", RoomID: registered.ID, UserID: owner, Kind: domain.ChatKindText,
		Attachments: []domain.AssistantAttachment{{ID: attachmentID, Name: "spec.md"}}}
	if err := first.PutMessage(attachment); err != nil {
		t.Fatal(err)
	}
	if got, err := observer.SpaceAttachmentMessage(ctx, registered.ID, attachmentID); err != nil || got.ID != attachment.ID || got.UserID != owner {
		t.Fatalf("persisted message attachment = %+v, %v", got, err)
	}
	if _, err := observer.SpaceAttachmentMessage(ctx, legacy.ID, attachmentID); !errors.Is(err, spacestore.ErrNotFound) {
		t.Fatalf("cross-room attachment error = %v", err)
	}

	t.Run("atomic requirement creation", func(t *testing.T) {
		input := spacestore.RequirementCreation{ID: "registration-create-requirement", Title: "From a legacy room",
			Priority: "high", ActorID: owner, ActorName: "Owner", MilestoneID: existing.ID}
		readUnlinked := func() {
			t.Helper()
			stored, err := observer.SpaceForRoom(ctx, renamed)
			if err != nil || stored.IssueID != "" || !stored.UpdatedAt.Equal(materialized.UpdatedAt) {
				t.Fatalf("rejected creation changed space state: %+v, %v", stored, err)
			}
			if _, found := peer.Issue(input.ID); found {
				t.Fatal("rejected creation left an issue")
			}
		}
		viewer := input
		viewer.ActorID = invitedMember
		if _, _, err := primary.CreateSpaceRequirement(ctx, projectID, legacy.ID, viewer); !errors.Is(err, spacestore.ErrWriteAccess) {
			t.Fatalf("viewer write error = %v", err)
		}
		if _, _, err := primary.CreateSpaceRequirement(ctx, projectID, "registration-missing-room", input); !errors.Is(err, spacestore.ErrNotFound) {
			t.Fatalf("missing room error = %v", err)
		}
		if _, _, err := primary.CreateSpaceRequirement(ctx, projectID, legacy.ID, input); err == nil {
			t.Fatal("creation with an occupied milestone key succeeded")
		}
		readUnlinked()

		input.MilestoneID = "registration-first-requirement-note"
		competitor := input
		competitor.ID, competitor.MilestoneID = "registration-competing-requirement", "registration-second-requirement-note"
		type creation struct {
			id  string
			err error
		}
		ready, result := make(chan struct{}), make(chan creation, 2)
		for _, work := range []struct {
			store spacestore.Store
			input spacestore.RequirementCreation
		}{{primary, input}, {observer, competitor}} {
			go func() {
				<-ready
				_, _, err := work.store.CreateSpaceRequirement(ctx, projectID, legacy.ID, work.input)
				result <- creation{id: work.input.ID, err: err}
			}()
		}
		close(ready)
		one, two := <-result, <-result
		if one.err != nil {
			one, two = two, one
		}
		if one.err != nil || !errors.Is(two.err, spacestore.ErrIssueChanged) {
			t.Fatalf("concurrent creation outcomes: %+v and %+v", one, two)
		}
		if _, found := first.Issue(two.id); found {
			t.Fatal("losing creation left an issue")
		}
		createdIssue, found := peer.Issue(one.id)
		linked, err := observer.SpaceForRoom(ctx, renamed)
		if !found || err != nil || linked.IssueID != one.id || createdIssue.Number <= 0 || createdIssue.AssigneeUserID != owner ||
			len(createdIssue.Operations) != 1 || createdIssue.Operations[0].ActorUserID != owner {
			t.Fatalf("issue, audit and link did not commit together: %+v / %+v / %v", createdIssue, linked, err)
		}
		if notes := first.Messages(legacy.ID, 10); len(notes) != 2 || notes[1].IssueID != one.id ||
			notes[1].IssueNumber != createdIssue.Number || notes[1].Kind != domain.ChatKindMilestone {
			t.Fatalf("unexpected requirement milestone: %+v", notes)
		}
		input.ID, input.ExpectedIssueID = "registration-would-replace-current", one.id
		if _, _, err := primary.CreateSpaceRequirement(ctx, projectID, legacy.ID, input); !errors.Is(err, spacestore.ErrIssueChanged) {
			t.Fatalf("existing requirement replacement error = %v", err)
		}
	})
}
