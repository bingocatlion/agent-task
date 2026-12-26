// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoWorkspaceEditorChecksTheCurrentRun(t *testing.T) {
	ctx, store := testRepo(t, nil)
	const userID = 19
	for _, tc := range []struct {
		name, status, kind string
		pause, cancel      bool
		cleaned            bool
		human, bot         bool
	}{
		{name: "running-loop", status: "running", human: true},
		{name: "awaiting-approval", status: "waiting", human: true},
		{name: "paused-loop", status: "waiting", pause: true, human: true, bot: true},
		{name: "completed-loop", status: "succeeded", human: true, bot: true},
		{name: "active-conversation", status: "running", kind: domain.RunKindWorkspace, human: true, bot: true},
		{name: "cancel-requested", status: "waiting", pause: true, cancel: true},
		{name: "cleaned-conversation", status: "running", kind: domain.RunKindWorkspace, cleaned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := fixtureRun("workspace-editors", "editor-"+tc.name)
			run.Kind, run.Status = tc.kind, tc.status
			run.PauseRequested, run.CancelRequested = tc.pause, tc.cancel
			if tc.cleaned {
				run.WorkspaceCleanedAt = time.Now().UTC()
			}
			if err := store.insertRun(ctx, run, ""); err != nil {
				t.Fatal(err)
			}
			if err := store.AcquireWorkspaceEditor(run.ID, userID); (err == nil) != tc.human {
				t.Fatalf("editor admission expected %v: %v", tc.human, err)
			}

			writes := 0
			write := func(current domain.Run) error {
				writes++
				if current.ID != run.ID || current.Kind != run.Kind || current.Status != run.Status ||
					current.Generation != run.Generation || current.PauseRequested != tc.pause || current.CancelRequested != tc.cancel {
					t.Errorf("workspace writer read a different run: %+v", current)
				}
				return nil
			}
			err := store.WithWorkspaceEditor(run.ID, userID, write)
			if (err == nil) != tc.human || (writes > 0) != tc.human || writes > 1 {
				t.Fatalf("human editor expected %v, writes=%d, err=%v", tc.human, writes, err)
			}
			writes = 0
			err = store.WithMainBotWorkspace(run.ID, userID, write)
			if (err == nil) != tc.bot || (writes > 0) != tc.bot || writes > 1 {
				t.Fatalf("Main Bot editor expected %v, writes=%d, err=%v", tc.bot, writes, err)
			}
			loaded, ok := store.RunState(run.ID)
			if !ok || loaded.Revision != run.Revision || loaded.PauseRequested != tc.pause ||
				loaded.CancelRequested != tc.cancel || loaded.Status != tc.status {
				t.Fatalf("editor changed the stored run: %+v", loaded)
			}
		})
	}
}

func TestMongoWorkspaceEditorDoesNotRepeatCallbacksAfterAnAbort(t *testing.T) {
	ctx, store := testRepo(t, nil)
	const userID = 23
	run := fixtureRun("workspace-editors", "editor-retry")
	run.WorkspaceEditorID = userID
	run.WorkspaceEditUntil = time.Now().UTC().Add(time.Minute)
	if err := store.insertRun(ctx, run, ""); err != nil {
		t.Fatal(err)
	}
	original, ok := store.RunState(run.ID)
	if !ok || original.WorkspaceEditorID != userID || original.WorkspaceEditUntil.IsZero() {
		t.Fatal("legacy editor lease was not stored")
	}
	for _, operation := range []struct {
		name string
		call func(func(domain.Run) error) error
	}{
		{name: "write", call: func(write func(domain.Run) error) error {
			return store.WithWorkspaceEditor(run.ID, userID, write)
		}},
		{name: "release", call: func(closeTerminal func(domain.Run) error) error {
			return store.ReleaseWorkspaceEditor(run.ID, userID, closeTerminal)
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			calls := 0
			err := operation.call(func(domain.Run) error {
				calls++
				return mongo.CommandError{Code: 112, Message: "fixture transaction conflict", Labels: []string{"TransientTransactionError"}}
			})
			if !errors.Is(err, runstore.ErrWorkspaceInUse) || calls != 1 {
				t.Fatalf("aborted callback returned %v after %d invocations", err, calls)
			}
			loaded, ok := store.RunState(run.ID)
			if !ok || loaded.WorkspaceEditorID != original.WorkspaceEditorID ||
				!loaded.WorkspaceEditUntil.Equal(original.WorkspaceEditUntil) || loaded.Revision != original.Revision {
				t.Fatalf("aborted operation changed the workspace lease: %+v", loaded)
			}
		})
	}
	if err := store.ReleaseWorkspaceEditor(run.ID, userID); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseWorkspaceEditor(run.ID, userID); err != nil {
		t.Fatal(err)
	}
	released, ok := store.RunState(run.ID)
	if !ok || released.WorkspaceEditorID != 0 || !released.WorkspaceEditUntil.IsZero() ||
		released.Revision != original.Revision+1 {
		t.Fatalf("successful release should clear the legacy lease once: %+v", released)
	}
}
