// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteHandoff_ReplaysTheNextLeaseWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	writer, peer, _, actor, first, following := prepareSQLiteTaskPair(t)
	if _, err := peer.db.ExecContext(ctx, "PRAGMA busy_timeout=0"); err != nil {
		t.Fatal(err)
	}
	input := handoffCommitInput(first)
	committed, err := writer.Handoff(ctx, actor, input)
	if err != nil || committed.Next == nil || committed.Next.ID != following {
		t.Fatalf("initial handoff did not issue the next lease: %v", err)
	}
	pending, err := writer.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pending.Rollback() }()
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replayed, err := peer.Handoff(readCtx, actor, input)
	if err != nil || replayed.Task.ID != first.ID || replayed.Task.Version != committed.Task.Version ||
		replayed.Next == nil || replayed.Next.Token != committed.Next.Token || replayed.Next.LeaseGeneration != committed.Next.LeaseGeneration {
		t.Fatalf("handoff receipt could not recover the original task and lease while the writer holds the lock: %v", err)
	}
	changed := input
	changed.Note = "A different handoff note"
	if replay, err := peer.Handoff(readCtx, actor, changed); replay.Next != nil || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("handoff accepted new input or failed to report the conflict: %v", err)
	}
	if err := pending.Rollback(); err != nil {
		t.Fatal(err)
	}
	countOwnerProvisioningEvents(t, writer, "task_handoff", 1)
	countOwnerProvisioningEvents(t, writer, "task_claimed", 2)
}

func TestSQLiteHandoff_ReconcilesBothCommits_WhenReplyIsLost(t *testing.T) {
	for _, scenario := range []struct {
		name string
		skip int
	}{
		{name: "handoff commit reply"},
		{name: "next claim commit reply", skip: 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := t.Context()
			writer, peer, owner, actor, first, following := prepareSQLiteTaskPair(t)
			input := handoffCommitInput(first)
			lost := withSQLiteCommitFault(t, writer, scenario.skip, true, func() {})
			recovered, err := lost.Handoff(ctx, actor, input)
			if err != nil || recovered.Next == nil || recovered.Next.ID != following ||
				recovered.Next.Token == "" || recovered.Task.ID != first.ID || recovered.Task.Status != "review" {
				t.Fatalf("handoff did not recover the original next lease: %v", err)
			}
			replay, err := peer.Handoff(ctx, actor, input)
			if err != nil || replay.Next == nil || replay.Next.Token != recovered.Next.Token || replay.Next.LeaseGeneration != recovered.Next.LeaseGeneration {
				t.Fatalf("explicit retry changed the committed lease: %v", err)
			}
			countOwnerProvisioningEvents(t, writer, "task_handoff", 1)
			if current, err := peer.GetTask(ctx, owner, actor.Project, following); err != nil || current.Attempt != 1 {
				t.Fatalf("readback acquired the follow-up more than once: %v", err)
			}
		})
	}
}

func TestSQLiteHandoff_ReadbackHonorsLostAndUncommittedNextLease(t *testing.T) {
	t.Run("released before readback", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, _, actor, first, following := prepareSQLiteTaskPair(t)
		input := handoffCommitInput(first)
		lost := withSQLiteCommitFault(t, writer, 1, true, func() {
			replay, err := peer.Handoff(ctx, actor, input)
			if err != nil || replay.Next == nil || replay.Next.ID != following {
				t.Fatalf("recover next lease before release: %v", err)
			}
			if _, err := peer.ReleaseTask(ctx, actor, ReleaseTaskInput{Project: actor.Project, TaskID: following,
				ClaimToken: replay.Next.Token, LeaseGeneration: replay.Next.LeaseGeneration, RequestID: "release-next",
				Reason: "Hand over the follow-up task"}); err != nil {
				t.Fatal(err)
			}
		})
		out, err := lost.Handoff(ctx, actor, input)
		if err != nil || out.Next != nil || !out.NextLeaseLost || out.Task.ID != first.ID {
			t.Fatalf("readback must report the original handoff without the released lease: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "task_handoff", 1)
	})

	t.Run("next claim rolled back", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, owner, actor, first, following := prepareSQLiteTaskPair(t)
		input := handoffCommitInput(first)
		lost := withSQLiteCommitFault(t, writer, 1, false, func() {})
		out, err := lost.Handoff(ctx, actor, input)
		if PublicFault(err).Code != "COMMIT_UNKNOWN" || out.Next != nil {
			t.Fatalf("an uncommitted next claim must stay unknown: %v", err)
		}
		current, err := peer.GetTask(ctx, owner, actor.Project, following)
		if err != nil || current.Status != "todo" || current.Attempt != 0 {
			t.Fatalf("readback unexpectedly claimed a task: %v", err)
		}
		retry, err := peer.Handoff(ctx, actor, input)
		if err != nil || retry.Next == nil || retry.Next.ID != following || retry.Next.Attempt != 1 {
			t.Fatalf("explicit retry did not claim the follow-up once: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "task_handoff", 1)
	})
}

func TestSQLiteRecoveryTicket_ReconcilesIssuanceAndExchange_WhenReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, _, actor, first, _ := prepareSQLiteTaskPair(t)
	prepare := PrepareResumeInput{Project: actor.Project, TaskID: first.ID, LeaseGeneration: first.LeaseGeneration, RequestID: "issue"}
	lost := withSQLiteCommitFault(t, writer, 0, true, func() {})
	issued := checkSQLiteCommandCommit(t, "issue recovery ticket", peer, lost, func(s *Store) (ResumeCredential, error) {
		return s.PrepareResume(ctx, actor, prepare)
	})
	if issued.RecoveryToken == "" {
		t.Fatal("no recoverable ticket was issued")
	}
	lost = withSQLiteCommitFault(t, writer, 0, true, func() {})
	input := ResumeTaskInput{Project: actor.Project, TaskID: first.ID, RecoveryToken: issued.RecoveryToken}
	resumed := checkSQLiteCommandCommit(t, "exchange recovery ticket", peer, lost, func(s *Store) (*Claim, error) {
		return s.ResumeTask(ctx, actor, input)
	})
	if resumed == nil || resumed.Token == first.Token || resumed.Token == "" ||
		resumed.Attempt != first.Attempt || resumed.LeaseGeneration != first.LeaseGeneration+1 {
		t.Fatal("exchange did not advance exactly one lease generation")
	}
	countOwnerProvisioningEvents(t, writer, storage.TaskRecoveryPreparedEvent, 1)
	countOwnerProvisioningEvents(t, writer, "task_resumed", 1)
}

func TestSQLiteRecoveryTicket_ReadbackRejectsReplacement_WhenReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, _, actor, first, _ := prepareSQLiteTaskPair(t)
	prepare := PrepareResumeInput{Project: actor.Project, TaskID: first.ID, LeaseGeneration: first.LeaseGeneration, RequestID: "issue"}
	lost := withSQLiteCommitFault(t, writer, 0, true, func() {
		replacement := prepare
		replacement.RequestID = "replacement"
		if _, err := peer.PrepareResume(ctx, actor, replacement); err != nil {
			t.Fatal(err)
		}
	})
	if old, err := lost.PrepareResume(ctx, actor, prepare); PublicFault(err).Code != "LEASE_LOST" || old.RecoveryToken != "" {
		t.Fatalf("a superseded ticket must stay unavailable: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, storage.TaskRecoveryPreparedEvent, 2)
}

func handoffCommitInput(first *Claim) HandoffInput {
	return HandoffInput{
		LeaseInput: LeaseInput{Project: first.Project, TaskID: first.ID, LeaseGeneration: first.LeaseGeneration, ClaimToken: first.Token},
		ToStatus:   "review", Note: "Ready for review.", ClaimNext: true, RequestID: "handoff",
		Snapshot: &Snapshot{NextStep: "Verify the handoff evidence"},
	}
}

func prepareSQLiteTaskPair(t *testing.T) (*Store, *Store, Actor, Actor, *Claim, string) {
	t.Helper()
	ctx := t.Context()
	writer, peer, _, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Agent", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := writer.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "tasks",
		Tasks: []BatchTaskDraft{{Ref: "first", TaskDraft: TaskDraft{Title: "First task"}}, {Ref: "following", TaskDraft: TaskDraft{Title: "Follow-up task"}}}})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := writer.ClaimTask(ctx, issued.Actor, ClaimTaskInput{Project: project, TaskID: batch.Tasks[0].Task.ID})
	if err != nil || claim == nil {
		t.Fatalf("initial claim: %v", err)
	}
	return writer, peer, owner, issued.Actor, claim, batch.Tasks[1].Task.ID
}

func withSQLiteCommitFault(t *testing.T, writer *Store, skip int, commit bool, after context.CancelFunc) *Store {
	t.Helper()
	var path string
	if err := writer.db.QueryRowContext(t.Context(), "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_pragma=temp_store(MEMORY)&_txlock=immediate"}
	db := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), skipWrites: skip, commitData: commit, cancel: after})
	t.Cleanup(func() { _ = db.Close() })
	broken := *writer
	broken.db = db
	return &broken
}
