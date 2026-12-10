// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlitecodes "modernc.org/sqlite/lib"
)

func TestSQLiteClaimReceipts_ReadCommittedResultsWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "claims.sqlite")
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer, reader := open(), open()
	check(writer.Init(ctx))
	_, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=0")
	check(err)
	const project = "claims"
	owner := Actor{ID: "owner", Owner: true}
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Worker", Scope: "write"})
	check(err)
	actor, err := reader.Authenticate(ctx, issued.Token, "")
	check(err)

	empty := ClaimInput{Project: project, RequestID: "original-empty"}
	if result, err := writer.ClaimNext(ctx, actor, empty); err != nil || result != nil {
		t.Fatalf("initial empty claim returned a lease=%t (%v)", result != nil, err)
	}
	first, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "first-task", TaskDraft: TaskDraft{Title: "Claim by ID"}})
	check(err)
	specific := ClaimTaskInput{Project: project, TaskID: first.ID, RequestID: "original-lease"}
	lease, err := writer.ClaimTask(ctx, actor, specific)
	if err != nil || lease == nil || lease.Token == "" {
		t.Fatalf("initial selected claim did not issue a lease: %v", err)
	}
	waiting, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "waiting-task", TaskDraft: TaskDraft{Title: "Late arrival"}})
	check(err)

	pending, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = pending.Rollback() }()
	readCtx, finish := context.WithTimeout(ctx, time.Second)
	defer finish()
	if result, err := reader.ClaimNext(readCtx, actor, empty); err != nil || result != nil {
		t.Fatalf("empty receipt while writer holds the lock: lease=%t (%v)", result != nil, err)
	}
	if replay, err := reader.ClaimTask(readCtx, actor, specific); err != nil || replay == nil || replay.ID != first.ID ||
		replay.Token != lease.Token || replay.LeaseGeneration != lease.LeaseGeneration {
		t.Fatalf("the issued lease was not recovered while the writer holds the lock: %v", err)
	}
	changed := empty
	changed.Change = "other-change"
	if result, err := reader.ClaimNext(readCtx, actor, changed); result != nil || PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed input could not be rejected under write contention: %v", err)
	}
	fresh := ClaimInput{Project: project, RequestID: "new-claim"}
	result, err := reader.ClaimNext(readCtx, actor, fresh)
	var busy *sqlite.Error
	if result != nil || !errors.As(err, &busy) || busy.Code()&0xff != sqlitecodes.SQLITE_BUSY {
		t.Fatalf("a new request did not require the writer slot: %v", err)
	}
	check(pending.Rollback())

	if result, err := reader.ClaimNext(ctx, actor, fresh); err != nil || result == nil || result.ID != waiting.ID {
		t.Fatalf("new request could not claim the late task after the lock cleared: %v", err)
	}
	if result, err := reader.ClaimNext(ctx, actor, empty); err != nil || result != nil {
		t.Fatalf("original empty receipt changed after the later claim: lease=%t (%v)", result != nil, err)
	}
}
