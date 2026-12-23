// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/spaceartifactstore"
)

func TestSQLiteSpaceArtifactContract(t *testing.T) {
	testSpaceArtifactContract(t, openSQLiteContractFixture(t))
}

func TestMySQLSpaceArtifactContract(t *testing.T) {
	testSpaceArtifactContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_ARTIFACT_MYSQL_DSN"))
}

func TestPostgresSpaceArtifactContract(t *testing.T) {
	testSpaceArtifactContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_SPACE_ARTIFACT_POSTGRES_DSN"))
}

func testSpaceArtifactContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	ctx := t.Context()
	writer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var artifacts, observer spaceartifactstore.Store = writer.SpacesRepo, peer.SpacesRepo

	const projectID = "artifact-contract-project"
	const roomID, otherRoomID = "artifact-contract-room", "artifact-contract-other"
	before := time.Date(2026, 1, 15, 14, 0, 0, 0, time.UTC)
	for _, id := range []string{roomID, otherRoomID} {
		room := domain.ChatRoom{ID: id, ProjectID: projectID, Name: id, CreatedAt: before, UpdatedAt: before}
		row := chatRoomRow{ID: id, ProjectID: projectID, Name: room.Name, Payload: mustJSON(room), Created: &before, Updated: &before}
		if err := writer.DB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := observer.ArtifactRoom(ctx, "artifact-contract-missing"); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("missing room error = %v", err)
	}

	item := domain.SpaceArtifact{ID: "artifact-contract-doc", SpaceID: roomID, Kind: "doc", Title: "First", Format: "text", Body: "first body"}
	initialNote := domain.ChatMessage{ID: "artifact-contract-initial-note", UserID: 41, Author: "Publisher",
		Kind: domain.ChatKindArtifact, Body: "Published"}
	first, err := artifacts.WriteSpaceArtifact(ctx, projectID, item, 0, &initialNote)
	if err != nil || first.Version != 1 {
		t.Fatalf("first publication = %+v, %v", first, err)
	}
	current, err := observer.SpaceArtifact(ctx, roomID, item.ID)
	if err != nil || current.Version != 1 || current.Title != item.Title || current.Body != item.Body ||
		!current.CreatedAt.Equal(first.CreatedAt) || !current.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("initial current artifact = %+v, %v", current, err)
	}
	touched, err := observer.ArtifactRoom(ctx, roomID)
	if err != nil || touched.Name != roomID || !touched.CreatedAt.Equal(before) ||
		!touched.UpdatedAt.After(before) || !touched.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("room after first publication = %+v, %v", touched, err)
	}
	var roomRow chatRoomRow
	if err := peer.DB.Where("id = ?", roomID).Take(&roomRow).Error; err != nil || roomRow.Updated == nil ||
		roomRow.Updated.Sub(touched.UpdatedAt).Abs() > time.Millisecond {
		t.Fatalf("indexed room timestamp differs from payload: %+v, %v", roomRow.Updated, err)
	}
	messages := peer.Messages(roomID, 10)
	if len(messages) != 1 || messages[0].ID != initialNote.ID ||
		messages[0].RoomID != roomID || messages[0].Kind != initialNote.Kind ||
		messages[0].UserID != initialNote.UserID || messages[0].Author != initialNote.Author || messages[0].Body != initialNote.Body ||
		messages[0].ArtifactID != item.ID || messages[0].ArtifactVersion != 1 || !messages[0].CreatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("initial announcement = %+v", messages)
	}

	if _, err := observer.SpaceArtifact(ctx, otherRoomID, item.ID); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("cross-room artifact read error = %v", err)
	}
	if _, err := observer.SpaceArtifactRevision(ctx, otherRoomID, item.ID, 1); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("cross-room revision read error = %v", err)
	}
	if revisions, err := observer.SpaceArtifactRevisions(ctx, otherRoomID, item.ID); err != nil || len(revisions) != 0 {
		t.Fatalf("cross-room revision listing = %+v, %v", revisions, err)
	}
	if err := artifacts.DeleteSpaceArtifact(ctx, otherRoomID, item.ID); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("cross-room delete error = %v", err)
	}
	if _, err := artifacts.WriteSpaceArtifact(ctx, "artifact-contract-wrong-project", item, 1, &initialNote); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("cross-project write error = %v", err)
	}
	foreign := item
	foreign.SpaceID = otherRoomID
	if _, err := artifacts.WriteSpaceArtifact(ctx, projectID, foreign, 1, &initialNote); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("cross-room write error = %v", err)
	}

	item.Title, item.Body = "Second", "second body"
	second, err := artifacts.WriteSpaceArtifact(ctx, projectID, item, 1, nil)
	if err != nil || second.Version != 2 || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("second publication = %+v, %v", second, err)
	}
	if _, err := artifacts.WriteSpaceArtifact(ctx, projectID, item, 1, &initialNote); !errors.Is(err, spaceartifactstore.ErrConflict) {
		t.Fatalf("stale version write error = %v", err)
	}
	currentList, err := observer.SpaceArtifacts(ctx, roomID)
	if err != nil || len(currentList) != 1 || currentList[0].Version != 2 || currentList[0].Body != second.Body {
		t.Fatalf("current artifact list = %+v, %v", currentList, err)
	}
	index, err := observer.SpaceArtifactRevisions(ctx, roomID, item.ID)
	if err != nil || len(index) != 2 || index[0].Version != 2 || index[1].Version != 1 || index[0].Body != "" || index[1].Body != "" {
		t.Fatalf("revision summaries = %+v, %v", index, err)
	}
	original, err := observer.SpaceArtifactRevision(ctx, roomID, item.ID, 1)
	if err != nil || original.Version != 1 || original.Title != first.Title || original.Body != first.Body ||
		!original.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("immutable first revision = %+v, %v", original, err)
	}

	// Reserve the next revision key through the current schema. The following
	// publication must roll back its preceding update of the current row.
	reserved := second
	reserved.Version, reserved.Body = 3, "reserved revision"
	collision := spaceArtifactRevisionRow{ArtifactID: item.ID, Version: reserved.Version, SpaceID: roomID,
		Payload: mustJSON(reserved), Created: &before}
	if err := writer.DB.Create(&collision).Error; err != nil {
		t.Fatal(err)
	}
	item.Title, item.Body = "Third", "third body"
	retryNote := domain.ChatMessage{ID: "artifact-contract-retry-note", UserID: 41, Author: "Publisher",
		Kind: domain.ChatKindArtifact, Body: "Updated"}
	if _, err := artifacts.WriteSpaceArtifact(ctx, projectID, item, 2, &retryNote); err == nil {
		t.Fatal("publication with a reserved revision key succeeded")
	}
	current, err = observer.SpaceArtifact(ctx, roomID, item.ID)
	if err != nil || current.Version != 2 || current.Title != second.Title || current.Body != second.Body ||
		!current.UpdatedAt.Equal(second.UpdatedAt) {
		t.Fatalf("current artifact after rollback = %+v, %v", current, err)
	}
	unchanged, err := observer.SpaceArtifactRevision(ctx, roomID, item.ID, reserved.Version)
	if err != nil || unchanged.Body != reserved.Body {
		t.Fatalf("existing revision after collision = %+v, %v", unchanged, err)
	}
	if after, err := observer.ArtifactRoom(ctx, roomID); err != nil || !after.UpdatedAt.Equal(touched.UpdatedAt) {
		t.Fatalf("room after rolled-back and unannounced writes = %+v, %v", after, err)
	}
	if messages := peer.Messages(roomID, 10); len(messages) != 1 || messages[0].ID != initialNote.ID || messages[0].ArtifactVersion != 1 {
		t.Fatalf("announcements after rejected writes = %+v", messages)
	}
	if messages := peer.Messages(otherRoomID, 10); len(messages) != 0 {
		t.Fatalf("cross-room write created announcements: %+v", messages)
	}

	if err := writer.DB.Where("artifact_id = ? AND version = ?", item.ID, reserved.Version).
		Delete(&spaceArtifactRevisionRow{}).Error; err != nil {
		t.Fatal(err)
	}
	third, err := artifacts.WriteSpaceArtifact(ctx, projectID, item, 2, &retryNote)
	if err != nil || third.Version != 3 {
		t.Fatalf("retry after clearing collision = %+v, %v", third, err)
	}
	finalRevision, err := observer.SpaceArtifactRevision(ctx, roomID, item.ID, 3)
	if err != nil || finalRevision.Title != item.Title || finalRevision.Body != item.Body {
		t.Fatalf("committed retry revision = %+v, %v", finalRevision, err)
	}
	message, found := peer.Message(roomID, retryNote.ID)
	if !found || message.ArtifactID != item.ID || message.ArtifactVersion != 3 {
		t.Fatalf("committed retry announcement = %+v, found %t", message, found)
	}

	if err := artifacts.DeleteSpaceArtifact(ctx, roomID, item.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := observer.SpaceArtifact(ctx, roomID, item.ID); !errors.Is(err, spaceartifactstore.ErrNotFound) {
		t.Fatalf("read after delete error = %v", err)
	}
	if revisions, err := observer.SpaceArtifactRevisions(ctx, roomID, item.ID); err != nil || len(revisions) != 0 {
		t.Fatalf("revisions after delete = %+v, %v", revisions, err)
	}
}
