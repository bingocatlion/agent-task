package hub

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"
)

// This wraps a real SQLite transaction at the driver boundary. A selected write
// commit returns an ambiguous result after either committing or rolling back.
type commitFaultConnector struct {
	dsn         string
	cancel      context.CancelFunc
	commitData  bool
	skipWrites  int
	onReadBegin func()
}

func (c *commitFaultConnector) Driver() driver.Driver { return &sqlite.Driver{} }

func (c *commitFaultConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.Driver().Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &commitFaultConn{Conn: conn, fault: c}, nil
}

type commitFaultConn struct {
	driver.Conn
	fault *commitFaultConnector
}

func (c *commitFaultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	if opts.ReadOnly {
		if hook := c.fault.onReadBegin; hook != nil {
			c.fault.onReadBegin = nil
			hook()
		}
		return tx, nil
	}
	if c.fault.cancel == nil {
		return tx, nil
	}
	if c.fault.skipWrites > 0 {
		c.fault.skipWrites--
		return tx, nil
	}
	injected := commitFaultTx{Tx: tx, cancel: c.fault.cancel, commitData: c.fault.commitData}
	c.fault.cancel = nil
	return injected, nil
}

type commitFaultTx struct {
	driver.Tx
	cancel     context.CancelFunc
	commitData bool
}

func (tx commitFaultTx) Commit() error {
	if tx.commitData {
		if err := tx.Tx.Commit(); err != nil {
			return err
		}
	} else if err := tx.Tx.Rollback(); err != nil {
		return err
	}
	tx.cancel()
	return io.ErrUnexpectedEOF
}

func TestResumeTask_ReusesTicketWhenCommitOutcomeIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
	}{{"committed", true}, {"rolled back", false}} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "hub.sqlite")
			live, err := Open(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = live.Close() })
			if err := live.Init(ctx); err != nil {
				t.Fatal(err)
			}
			const ownerKey = "fixture-recovery-commit-owner-key"
			owner, err := live.Authenticate(ctx, ownerKey, ownerKey)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
				t.Fatal(err)
			}
			if _, err := live.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "fixture-task",
				Tasks: []BatchTaskDraft{{Ref: "work", TaskDraft: TaskDraft{Title: "Recover work"}}}}); err != nil {
				t.Fatal(err)
			}
			agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker", Scope: "write"})
			if err != nil {
				t.Fatal(err)
			}
			worker, err := live.Authenticate(ctx, agent.Token, ownerKey)
			if err != nil {
				t.Fatal(err)
			}
			claim, err := live.ClaimNext(ctx, worker, ClaimInput{Project: "demo", RequestID: "initial-lease"})
			if err != nil || claim == nil {
				t.Fatalf("initial lease: %v", err)
			}
			ticket, err := live.PrepareResume(ctx, worker, PrepareResumeInput{Project: "demo", TaskID: claim.ID,
				LeaseGeneration: claim.LeaseGeneration, RequestID: "fixture-ticket"})
			if err != nil {
				t.Fatal(err)
			}
			in := ResumeTaskInput{Project: "demo", TaskID: claim.ID, RecoveryToken: ticket.RecoveryToken}
			canceled, cancel := context.WithCancel(ctx)
			defer cancel()
			dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
			faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: tc.committed})
			t.Cleanup(func() { _ = faultDB.Close() })
			broken := *live
			broken.db = faultDB

			// when
			uncertain, err := broken.ResumeTask(canceled, worker, in)

			// then
			if fault := PublicFault(err); fault.Code != "COMMIT_UNKNOWN" || uncertain != nil || canceled.Err() == nil {
				t.Fatalf("uncertain recovery returned %s, want COMMIT_UNKNOWN without a claim", fault.Code)
			}
			before, err := live.GetTask(ctx, owner, "demo", claim.ID)
			wantGeneration := claim.LeaseGeneration
			if tc.committed {
				wantGeneration++
			}
			if err != nil || before.LeaseGeneration != wantGeneration {
				t.Fatalf("unexpected lease generation after injected commit: %d, %v", before.LeaseGeneration, err)
			}
			recovered, err := live.ResumeTask(ctx, worker, in)
			if err != nil || recovered == nil || recovered.Token == "" || recovered.Token == claim.Token ||
				recovered.LeaseGeneration != claim.LeaseGeneration+1 || recovered.Attempt != claim.Attempt {
				t.Fatalf("original ticket did not recover the next generation: %v", err)
			}
			replayed, err := live.ResumeTask(ctx, worker, in)
			if err != nil || replayed == nil || replayed.Token != recovered.Token || replayed.LeaseGeneration != recovered.LeaseGeneration {
				t.Fatalf("second recovery did not resolve the same claim: %v", err)
			}
			page, err := live.Events(ctx, owner, "demo", 0)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, item := range page.Items {
				if item.Kind == "task_resumed" {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("expected one recovery event, got %d", count)
			}
		})
	}
}

func TestPutDocument_ReconcilesCanceledResponseWithoutAnotherRevision(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	const plaintext = "Recoverable document revision"
	input := DocumentInput{DocumentRef: DocumentRef{DocumentScope: DocumentScope{Project: "demo"}, Name: "handbook"},
		Content: base64.StdEncoding.EncodeToString([]byte(plaintext)), RequestID: "document-retry"}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	if _, err := broken.PutDocument(canceled, owner, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected a document commit with a lost reply, got %v", err)
	}
	for range 2 {
		out, err := live.PutDocument(ctx, owner, input)
		if err != nil || out.Version != 1 {
			t.Fatalf("document retry did not recover revision one: %v, version %d", err, out.Version)
		}
	}
	page, err := live.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	events := 0
	for _, event := range page.Items {
		if event.Kind == "document_saved" {
			events++
		}
	}
	var revisions, receipts int
	var body string
	if err := live.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM documents),
		(SELECT count(*) FROM command_receipts), (SELECT CAST(body AS TEXT) FROM command_receipts)`).
		Scan(&revisions, &receipts, &body); err != nil || revisions != 1 || events != 1 || receipts != 1 {
		t.Fatalf("expected one revision, event and receipt after replay: %d, %d, %d: %v", revisions, events, receipts, err)
	}
	if strings.Contains(body, plaintext) || strings.Contains(body, input.Content) {
		t.Fatal("the receipt retained document contents")
	}
}

func TestPutMemory_ReconcilesCanceledResponseAndHidesRetiredRevision(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	input := MemoryInput{MemoryQuery: MemoryQuery{Project: "demo", Key: "repair"},
		Body: "Original recovery notes", RequestID: "memory-retry"}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	if _, err := broken.PutMemory(canceled, owner, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected a memory commit with a lost reply, got %v", err)
	}
	out, err := live.PutMemory(ctx, owner, input)
	if err != nil || out.Version != 1 || out.Body != input.Body {
		t.Fatalf("retried memory did not recover revision one: %v, version %d", err, out.Version)
	}
	var revisions, candidates, receipts int
	var body string
	if err := live.db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM memories),
		(SELECT count(*) FROM memory_search_outbox), (SELECT count(*) FROM command_receipts),
		(SELECT CAST(body AS TEXT) FROM command_receipts)`).Scan(&revisions, &candidates, &receipts, &body); err != nil ||
		revisions != 1 || candidates != 1 || receipts != 1 {
		t.Fatalf("expected one memory version, search candidate and receipt: %d, %d, %d: %v", revisions, candidates, receipts, err)
	}
	if strings.Contains(body, input.Body) {
		t.Fatal("the receipt retained memory contents")
	}
	ref := out.ref()
	ref.Version = 0
	if _, err := live.DeleteMemory(ctx, owner, MemoryDeleteInput{MemoryRef: ref, ExpectedVersion: 1, RequestID: "retire-memory"}); err != nil {
		t.Fatal(err)
	}
	if retired, err := live.PutMemory(ctx, owner, input); PublicFault(err).Code != "NOT_FOUND" || retired.Body != "" {
		t.Fatalf("a write receipt returned a retired memory: %v", err)
	}
}

func TestCreateTasks_ReconcilesCanceledRequestWithAnUnknownCommit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
	}{{"committed", true}, {"rolled-back", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "hub.sqlite")
			live, err := Open(path, Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = live.Close() })
			if err := live.Init(ctx); err != nil {
				t.Fatal(err)
			}
			owner := Actor{ID: "owner", Owner: true}
			if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
				t.Fatal(err)
			}
			canceled, cancel := context.WithCancel(ctx)
			defer cancel()
			dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
			faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: tc.committed})
			faultDB.SetMaxOpenConns(1)
			t.Cleanup(func() { _ = faultDB.Close() })
			broken := *live
			broken.db = faultDB

			in := CreateTasksInput{Project: "demo", RequestID: "one-command",
				Tasks: []BatchTaskDraft{{Ref: "item", TaskDraft: TaskDraft{Title: "One task"}}}}
			_, err = broken.CreateTasks(canceled, owner, in)
			if code := PublicFault(err).Code; code != "COMMIT_UNKNOWN" || !errors.Is(canceled.Err(), context.Canceled) {
				t.Fatalf("canceled ambiguous outcome returned %s (%v), want COMMIT_UNKNOWN", code, err)
			}

			before, err := live.ListTasks(ctx, owner, "demo")
			if err != nil || ((len(before) == 1) != tc.committed) || len(before) > 1 {
				t.Fatalf("fault did not leave the expected authoritative state: tasks=%d, %v", len(before), err)
			}
			retried, err := live.CreateTasks(ctx, owner, in)
			if err != nil || len(retried.Tasks) != 1 {
				t.Fatalf("safe replay failed: %v", err)
			}
			if tc.committed && retried.Tasks[0].Task.ID != before[0].ID {
				t.Fatal("retry did not recover the original ID")
			}
			page, err := live.Events(ctx, owner, "demo", 0)
			if err != nil {
				t.Fatal(err)
			}
			created := 0
			for _, item := range page.Items {
				if item.Kind == "task_created" {
					created++
				}
			}
			if created != 1 {
				t.Fatalf("expected one durable task event, got %d", created)
			}
		})
	}
}

func TestSQL20Receipts_AreReplayedAfterMovingToUnifiedStorage(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.applyMigrations(ctx, scripts[:20]); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	oldTask := Task{ID: "t-old", Project: "demo", Status: "done", Version: 7, Source: "manual"}
	revision := 1
	create := CreateTasksInput{Project: "demo", RequestID: "legacy-create",
		Tasks: []BatchTaskDraft{{Ref: "item", TaskDraft: TaskDraft{Title: "Old draft"}}}}
	review := ReviewInput{Project: "demo", TaskID: oldTask.ID, Verdict: "approve", RequestID: "legacy-review", ExpectedRevision: &revision}
	release := ReleaseTaskInput{Project: "demo", TaskID: oldTask.ID, RequestID: "legacy-release",
		LeaseGeneration: 1, ExpectedVersion: 6, Reason: "Already released."}
	for _, old := range []struct {
		table, id       string
		input, response any
	}{
		{"task_create_receipts", create.RequestID, create, CreateTasksResult{Tasks: []CreatedTask{{Ref: "item", Task: oldTask}}}},
		{"review_requests", review.RequestID, review, TaskDetail{Task: oldTask}},
		{"task_release_receipts", release.RequestID, release, TaskDetail{Task: oldTask}},
	} {
		input, err := json.Marshal(old.input)
		if err != nil {
			t.Fatal(err)
		}
		response, err := json.Marshal(old.response)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.ExecContext(ctx, "INSERT INTO "+old.table+"(project,actor,request_id,fingerprint,response) VALUES(?,?,?,?,?)",
			"demo", owner.ID, old.id, hash(string(input)), string(response)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	batch, err := store.CreateTasks(ctx, owner, create)
	if err != nil || len(batch.Tasks) != 1 || batch.Tasks[0].Task.ID != oldTask.ID {
		t.Fatal("legacy create response changed", err)
	}
	restoreReview, err := store.Review(ctx, owner, review)
	if err != nil || restoreReview.ID != oldTask.ID || restoreReview.Version != oldTask.Version {
		t.Fatal("legacy review response changed", err)
	}
	restoreRelease, err := store.ReleaseTask(ctx, owner, release)
	if err != nil || restoreRelease.ID != oldTask.ID || restoreRelease.Version != oldTask.Version {
		t.Fatal("legacy release response changed", err)
	}
	tasks, err := store.ListTasks(ctx, owner, "demo")
	if err != nil || len(tasks) != 0 {
		t.Fatal("replays published new task state", err)
	}
}

func TestHandoff_PersistsOnlyAProtectedCurrentNextLease(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{})
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	t.Cleanup(func() { check(store.Close()) })
	check(store.Init(ctx))
	const key = "test-owner-key-for-handoff-commit-replay"
	owner, err := store.Authenticate(ctx, key, key)
	check(err)
	_, err = store.CreateProject(ctx, owner, Project{ID: "demo"})
	check(err)
	agent, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker"})
	check(err)
	actor, err := store.Authenticate(ctx, agent.Token, key)
	check(err)
	tasks, err := store.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "tasks",
		Tasks: []BatchTaskDraft{{Ref: "first", TaskDraft: TaskDraft{Title: "First"}}, {Ref: "next", TaskDraft: TaskDraft{Title: "Next"}}}})
	check(err)
	original, err := store.ClaimTask(ctx, actor, ClaimTaskInput{Project: "demo", TaskID: tasks.Tasks[0].Task.ID})
	check(err)
	input := HandoffInput{LeaseInput: LeaseInput{Project: "demo", TaskID: original.ID, LeaseGeneration: original.LeaseGeneration, ClaimToken: original.Token},
		RequestID: "handoff-next", ToStatus: "review", Note: "Ready for review.", ClaimNext: true}
	result, err := store.Handoff(ctx, actor, input)
	check(err)
	if result.Next == nil || result.Next.Token == "" {
		t.Fatal("handoff did not acquire a next lease")
	}
	var raw string
	check(store.db.QueryRowContext(ctx, "SELECT response FROM handoff_requests WHERE agent=? AND request_id=?", actor.ID, input.RequestID).Scan(&raw))
	if strings.Contains(raw, result.Next.Token) {
		t.Fatal("handoff next lease token was saved in plaintext")
	}
	// Restore the old database row shape and verify a live legacy result is
	// preserved while its plaintext credential is removed from current data.
	legacy, err := json.Marshal(result)
	check(err)
	_, err = store.db.ExecContext(ctx, "DELETE FROM command_receipts WHERE project=? AND principal=? AND kind='handoff-next' AND request_id=?",
		"demo", actor.ID, input.RequestID)
	check(err)
	_, err = store.db.ExecContext(ctx, "UPDATE handoff_requests SET response=? WHERE agent=? AND request_id=?", string(legacy), actor.ID, input.RequestID)
	check(err)
	replay, err := store.Handoff(ctx, actor, input)
	check(err)
	if replay.Next == nil || replay.Next.Token != result.Next.Token {
		t.Fatal("an active continuation was not recovered")
	}
	check(store.db.QueryRowContext(ctx, "SELECT response FROM handoff_requests WHERE agent=? AND request_id=?", actor.ID, input.RequestID).Scan(&raw))
	if strings.Contains(raw, result.Next.Token) {
		t.Fatal("legacy replay did not replace the plaintext lease")
	}
	_, err = store.ReleaseTask(ctx, actor, ReleaseTaskInput{Project: "demo", TaskID: replay.Next.ID,
		LeaseGeneration: replay.Next.LeaseGeneration, ClaimToken: replay.Next.Token, RequestID: "release", Reason: "Return next task."})
	check(err)
	replay, err = store.Handoff(ctx, actor, input)
	check(err)
	if replay.Next != nil || !replay.NextLeaseLost || replay.Task.ID != original.ID || replay.Task.Status != "review" {
		t.Fatal("replay returned an obsolete lease or lost the original handoff")
	}
}

func TestAddTaskNote_ReconcilesCanceledRequestWithoutAnotherNote(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	out, err := live.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "setup",
		Tasks: []BatchTaskDraft{{Ref: "item", TaskDraft: TaskDraft{Title: "One task"}}}})
	if err != nil {
		t.Fatal(err)
	}
	in := TaskNoteInput{Project: "demo", TaskID: out.Tasks[0].Task.ID, Kind: "decision",
		Body: "Ready for the next step", RequestID: "note-retry"}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	if _, err := broken.AddTaskNote(canceled, owner, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected an unknown commit for a cancelled response, got %v", err)
	}
	first, err := live.AddTaskNote(ctx, owner, in)
	if err != nil || len(first.Notes) != 1 {
		t.Fatalf("expected original note receipt, got %d notes (%v)", len(first.Notes), err)
	}

	changed := in
	changed.Body = "Changed note"
	if _, err := live.AddTaskNote(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed body must conflict: %v", err)
	}
	changed.RequestID = ""
	if _, err := live.AddTaskNote(ctx, owner, changed); err != nil {
		t.Fatal(err)
	}
	replayed, err := live.AddTaskNote(ctx, owner, in)
	if err != nil || len(replayed.Notes) != 1 || replayed.Notes[0] != first.Notes[0] {
		t.Fatalf("original receipt changed after another note: %+v (%v)", replayed.Notes, err)
	}
	page, err := live.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range page.Items {
		if event.Kind == "task_note_added" {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("expected one keyed write and one legacy write, got %d events", count)
	}
}

func TestAddTaskNote_ReplayUsesCurrentAuthorizationWithoutRenewingLease(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC)
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const key = "task-note-lease-test-owner-credential"
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "setup",
		Tasks: []BatchTaskDraft{{Ref: "item", TaskDraft: TaskDraft{Title: "One task"}}}}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := store.Authenticate(ctx, issued.Token, key)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.ClaimNext(ctx, worker, ClaimInput{Project: "demo", RequestID: "claim-note-task"})
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	in := TaskNoteInput{Project: "demo", TaskID: lease.ID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration,
		Kind: "progress", Body: "First progress note", RequestID: "one-note"}
	now = now.Add(time.Minute)
	first, err := store.AddTaskNote(ctx, worker, in)
	if err != nil || first.LeaseUntil == nil || !first.LeaseUntil.Equal(now.Add(DefaultLease)) {
		t.Fatalf("the original note did not renew the lease: %v (%v)", first.LeaseUntil, err)
	}
	now = now.Add(time.Minute)
	if _, err := store.AddTaskNote(ctx, worker, in); err != nil {
		t.Fatal(err)
	}
	current, err := store.GetTask(ctx, owner, "demo", lease.ID)
	if err != nil || current.LeaseUntil == nil || !current.LeaseUntil.Equal(*first.LeaseUntil) || len(current.Notes) != 1 {
		t.Fatalf("replay changed the stored lease or notes: %v, count %d (%v)", current.LeaseUntil, len(current.Notes), err)
	}
	if err := store.RevokeAgent(ctx, owner, worker.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AddTaskNote(ctx, worker, in); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("revoked credential replay: %v", err)
	}
}

func TestSaveSnapshot_ReplaysOriginalCheckpointAfterCommitButLostReply(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	now := time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC)
	store, err := Open(path, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "synthetic-worker-checkpoint-owner-token"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "task",
		Tasks: []BatchTaskDraft{{Ref: "a", TaskDraft: TaskDraft{Title: "Take a checkpoint"}}}}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := store.Authenticate(ctx, issued.Token, token)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.ClaimNext(ctx, worker, ClaimInput{Project: "demo", RequestID: "claim"})
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	in := SnapshotInput{LeaseInput: LeaseInput{Project: "demo", TaskID: lease.ID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		Snapshot: Snapshot{NextStep: "First checkpoint"}, RequestID: "first-checkpoint"}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *store
	broken.db = faultDB
	now = now.Add(time.Minute)
	firstDeadline := now.Add(DefaultLease)
	if _, err := broken.SaveSnapshot(canceled, worker, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected a reconciliable unknown commit, got %v", err)
	}
	now = now.Add(time.Minute)
	next := in
	next.RequestID, next.Snapshot.NextStep = "", "Latest checkpoint"
	if _, err := store.SaveSnapshot(ctx, worker, next); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	replay, err := store.SaveSnapshot(ctx, worker, in)
	if err != nil || replay.Snapshot == nil || replay.Snapshot.NextStep != in.Snapshot.NextStep ||
		replay.LeaseUntil == nil || !replay.LeaseUntil.Equal(firstDeadline) {
		t.Fatalf("expected the original checkpoint and lease deadline, got %+v (%v)", replay.Snapshot, err)
	}
	current, err := store.GetTask(ctx, owner, "demo", lease.ID)
	if err != nil || current.Snapshot == nil || current.Snapshot.NextStep != next.Snapshot.NextStep ||
		current.LeaseUntil == nil || !current.LeaseUntil.Equal(firstDeadline.Add(time.Minute)) {
		t.Fatalf("replay modified the current checkpoint or renewed the lease: %+v (%v)", current.Snapshot, err)
	}
	changed := in
	changed.Snapshot.NextStep = "Changed checkpoint"
	if _, err := store.SaveSnapshot(ctx, worker, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed checkpoint should conflict: %v", err)
	}
	var versions int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM task_snapshot_versions WHERE task_id=?", lease.ID).Scan(&versions); err != nil || versions != 2 {
		t.Fatalf("expected two versions, got %d (%v)", versions, err)
	}
}

func TestHeartbeatWithProgress_ReplaysWithoutRenewingOrRepeatingProgress(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	now := time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC)
	store, err := Open(path, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "synthetic-worker-heartbeat-owner-token"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateTasks(ctx, owner, CreateTasksInput{Project: "demo", RequestID: "task",
		Tasks: []BatchTaskDraft{{Ref: "a", TaskDraft: TaskDraft{Title: "Record progress"}}}}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := store.Authenticate(ctx, issued.Token, token)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.ClaimNext(ctx, worker, ClaimInput{Project: "demo", RequestID: "claim"})
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	in := HeartbeatInput{LeaseInput: LeaseInput{Project: "demo", TaskID: lease.ID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration},
		PresenceInput: PresenceInput{Machine: "fixture-one", Model: "fixture-model"}, Progress: "First progress report", RequestID: "heartbeat-1"}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *store
	broken.db = faultDB
	now = now.Add(time.Minute)
	firstDeadline := now.Add(DefaultLease)
	if _, err := broken.HeartbeatWithProgress(canceled, worker, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected an unknown commit after cancel: %v", err)
	}
	now = now.Add(11 * time.Minute)
	replayed, err := store.HeartbeatWithProgress(ctx, worker, in)
	if err != nil || replayed.LeaseUntil == nil || !replayed.LeaseUntil.Equal(firstDeadline) || len(replayed.Notes) != 1 {
		t.Fatalf("replay failed to recover the original response: %v", err)
	}
	current, err := store.GetTask(ctx, owner, "demo", lease.ID)
	if err != nil || current.LeaseUntil == nil || !current.LeaseUntil.Equal(firstDeadline) || len(current.Notes) != 1 {
		t.Fatalf("replay renewed the live lease or repeated progress: %v", err)
	}
	fresh := in
	fresh.Progress = "Second progress report"
	if _, err := store.HeartbeatWithProgress(ctx, worker, fresh); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("different progress reused the same ID: %v", err)
	}
	fresh.RequestID = "heartbeat-2"
	updated, err := store.HeartbeatWithProgress(ctx, worker, fresh)
	if err != nil || updated.LeaseUntil == nil || !updated.LeaseUntil.Equal(now.Add(DefaultLease)) ||
		len(updated.Notes) != 2 || updated.Notes[1].Body != fresh.Progress {
		t.Fatalf("new heartbeat did not renew or add the new report: %v", err)
	}
}

func TestDecideRegistration_ReplaysApprovalAfterTheAgentHasClaimed(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "synthetic-registration-owner-for-commit-test"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	project := "demo"
	if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	invite, err := store.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: project, Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	proof := strings.Repeat("a", 64)
	registration, err := store.BeginRegistration(ctx, BeginRegistrationInput{
		EnrollInput: EnrollInput{Code: invite.Code, Name: "Fixture applicant"}, Proof: proof,
	})
	if err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *store
	broken.db = faultDB
	in := RegistrationDecision{Decision: "approve", RequestID: "registration-review"}
	if _, err := broken.DecideRegistration(canceled, owner, project, registration.ID, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected an unknown commit after approval: %v", err)
	}
	approved, err := store.DecideRegistration(ctx, owner, project, registration.ID, in)
	if err != nil || approved.State != "approved" || approved.ID != registration.ID {
		t.Fatalf("expected replay of an approval: %v", err)
	}
	issued, err := store.ClaimRegistration(ctx, ClaimRegistrationInput{RegistrationReference: registration, Proof: proof})
	if err != nil || issued.ID != registration.ID {
		t.Fatalf("approved applicant was unable to claim: %v", err)
	}
	replay, err := store.DecideRegistration(ctx, owner, project, registration.ID, in)
	if err != nil || replay.State != approved.State || !replay.Updated.Equal(approved.Updated) {
		t.Fatalf("replay after a successful claim lost the original response: %v", err)
	}
	changed := in
	changed.Decision = "reject"
	if _, err := store.DecideRegistration(ctx, owner, project, registration.ID, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed decision reused an existing request ID: %v", err)
	}
	items, err := store.ListRegistrations(ctx, owner, project)
	if err != nil || len(items) != 1 || items[0].State != "claimed" {
		t.Fatalf("replay rewrote the live registration: %v", err)
	}
	var approvals int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM events WHERE project=? AND kind='registration_approved'", project).Scan(&approvals); err != nil || approvals != 1 {
		t.Fatalf("approval event count %d: %v", approvals, err)
	}
}

func TestBeginRegistration_ReconcilesLostReplyUsingTheOriginalProof(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	now := time.Date(2026, 12, 2, 6, 0, 0, 0, time.UTC)
	store, err := Open(path, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "synthetic-owner-registration-request-test"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	invite, err := store.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: "demo", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	in := BeginRegistrationInput{EnrollInput: EnrollInput{Code: invite.Code, Name: "One candidate"},
		Proof: strings.Repeat("b", 64), RequestID: "new-application"}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *store
	broken.db = faultDB
	if _, err := broken.BeginRegistration(canceled, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || canceled.Err() == nil {
		t.Fatalf("expected unknown commit after consuming the approval invitation: %v", err)
	}
	inbox, err := store.ListRegistrations(ctx, owner, "demo")
	if err != nil || len(inbox) != 1 || inbox[0].State != "pending" {
		t.Fatalf("expected one pending registration: %v", err)
	}
	wrong := in
	wrong.Proof = strings.Repeat("c", 64)
	if _, err := store.BeginRegistration(ctx, wrong); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("wrong proof could access the registration receipt: %v", err)
	}
	wrong = in
	wrong.RequestID = "another-application"
	if _, err := store.BeginRegistration(ctx, wrong); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("another request reused the consumed approval invitation: %v", err)
	}
	wrong = in
	wrong.Name = "Different candidate"
	if _, err := store.BeginRegistration(ctx, wrong); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("different name reused the original key: %v", err)
	}
	now = now.Add(enrollmentLifetime + time.Minute)
	replay, err := store.BeginRegistration(ctx, in)
	if err != nil || replay.ID != inbox[0].ID {
		t.Fatalf("the original request did not recover its reference after expiry: %v", err)
	}
	var events int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM events WHERE project='demo' AND kind='registration_pending'").Scan(&events); err != nil || events != 1 {
		t.Fatalf("expected one pending registration event, got %d (%v)", events, err)
	}
}

func TestClaimRegistration_ReconcilesLostReplyAndRejectsRetiredCredentials(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "synthetic-registration-claim-owner-key"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	invite, err := store.CreateApprovalEnrollment(ctx, owner, AgentInput{Project: "demo", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	proof := strings.Repeat("b", 64)
	ref, err := store.BeginRegistration(ctx, BeginRegistrationInput{
		EnrollInput: EnrollInput{Code: invite.Code, Name: "Claim test Agent"}, Proof: proof,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.DecideRegistration(ctx, owner, "demo", ref.ID, RegistrationDecision{Decision: "approve"}); err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *store
	broken.db = faultDB
	in := ClaimRegistrationInput{RegistrationReference: ref, Proof: proof, RequestID: "claim-retry"}
	if out, err := broken.ClaimRegistration(canceled, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || out.Token != "" {
		t.Fatalf("after a lost receipt, expected COMMIT_UNKNOWN without a credential: %v", err)
	}
	replay, err := store.ClaimRegistration(ctx, in)
	if err != nil || replay.ID != ref.ID || replay.Token == "" {
		t.Fatalf("did not recover the claimed credential: %v", err)
	}
	second, err := store.ClaimRegistration(ctx, in)
	if err != nil || second.Token != replay.Token || !second.Expires.Equal(replay.Expires) {
		t.Fatalf("replay issued a different credential: %v", err)
	}
	var encrypted []byte
	if err := store.db.QueryRowContext(ctx, "SELECT body FROM command_receipts WHERE request_id=?", in.RequestID).Scan(&encrypted); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encrypted), replay.Token) || strings.Contains(string(encrypted), proof) {
		t.Fatal("a registration receipt stored a plaintext credential")
	}
	wrong := in
	wrong.Proof = strings.Repeat("c", 64)
	if out, err := store.ClaimRegistration(ctx, wrong); PublicFault(err).Code != "UNAUTHORIZED" || out.Token != "" {
		t.Fatalf("wrong proof accessed a credential: %v", err)
	}
	wrong = in
	wrong.RequestID = "new-claim-attempt"
	if out, err := store.ClaimRegistration(ctx, wrong); PublicFault(err).Code != "CONFLICT" || out.Token != "" {
		t.Fatalf("a new request ID claimed the same credential: %v", err)
	}
	afterRegistrationExpiry := *store
	nextDay := store.now().Add(25 * time.Hour)
	afterRegistrationExpiry.now = func() time.Time { return nextDay }
	if _, err := afterRegistrationExpiry.Authenticate(ctx, replay.Token, ownerKey); err != nil {
		t.Fatalf("a credential should still authenticate after the registration recovery window: %v", err)
	}
	if out, err := afterRegistrationExpiry.ClaimRegistration(ctx, in); PublicFault(err).Code != "CONFLICT" || out.Token != "" {
		t.Fatalf("registration expiry did not close credential recovery: %v", err)
	}
	if _, err := store.RotateCredentials(ctx, owner, ref.ID, RotateCredentialInput{GraceSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Authenticate(ctx, replay.Token, ownerKey); err != nil {
		t.Fatalf("the predecessor should still authenticate during grace: %v", err)
	}
	if out, err := store.ClaimRegistration(ctx, in); PublicFault(err).Code != "CONFLICT" || out.Token != "" {
		t.Fatalf("recovery disclosed a credential superseded by rotation: %v", err)
	}
	var issued int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM events WHERE project='demo' AND kind='registration_claimed'").Scan(&issued); err != nil || issued != 1 {
		t.Fatalf("expected one claim audit, got %d (%v)", issued, err)
	}
}

func TestRenewCredentials_ReconcilesLostReplyWithoutExtendingAgain(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "hub.sqlite")
	started := time.Date(2026, time.December, 2, 0, 0, 0, 0, time.UTC)
	now := started
	live, err := Open(dbPath, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Renewal Agent", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	const validity = 45 * 24 * time.Hour
	input := RenewCredentialInput{LifetimeSeconds: int64(validity / time.Second), RequestID: "renew-retry"}
	if _, err := broken.RenewCredentials(canceled, owner, agent.ID, input); PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("post-commit disconnect did not return COMMIT_UNKNOWN: %v", err)
	}
	now = started.Add(time.Hour)
	replayed, err := live.RenewCredentials(ctx, owner, agent.ID, input)
	if err != nil || replayed.Generation != 1 || replayed.TokenID == "" || replayed.Token != "" || !replayed.Expires.Equal(started.Add(validity)) {
		t.Fatalf("renewal replay did not recover the original expiry without a token: %v", err)
	}
	changed := input
	changed.LifetimeSeconds++
	if _, err := live.RenewCredentials(ctx, owner, agent.ID, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("renewal accepted a changed duration under the same key: %v", err)
	}
	if _, err := live.RenewCredentials(ctx, agent.Actor, agent.ID, input); PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("renewal replay skipped Owner authorization: %v", err)
	}
	var expiry int64
	var renewals int
	if err := live.db.QueryRowContext(ctx, `SELECT a.expires, (SELECT count(*) FROM events WHERE kind='agent_credential_renewed')
		FROM agents a WHERE a.id=?`, agent.ID).Scan(&expiry, &renewals); err != nil || expiry != replayed.Expires.UnixMilli() || renewals != 1 {
		t.Fatalf("renewal replay changed the persisted expiry or wrote another event: events=%d (%v)", renewals, err)
	}
}

func TestRotateCredentials_RecoversTheActivePrimaryAfterLostReply(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "hub.sqlite")
	live, err := Open(dbPath, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	if err := live.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "synthetic-owner-token-for-rotation-recovery"
	owner, err := live.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := live.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := live.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Rotation Agent", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	faultDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = faultDB.Close() })
	broken := *live
	broken.db = faultDB
	input := RotateCredentialInput{LifetimeSeconds: 3600, GraceSeconds: 300, RequestID: "rotate-retry"}
	if got, err := broken.RotateCredentials(canceled, owner, agent.ID, input); PublicFault(err).Code != "COMMIT_UNKNOWN" || got.Token != "" {
		t.Fatalf("post-commit disconnect did not return COMMIT_UNKNOWN without a token: %v", err)
	}
	first, err := live.RotateCredentials(ctx, owner, agent.ID, input)
	if err != nil || first.Token == "" || first.Token == agent.Token || first.Generation != 2 || first.PreviousExpiresAt == nil {
		t.Fatalf("rotation did not recover the first replacement: %v", err)
	}
	second, err := live.RotateCredentials(ctx, owner, agent.ID, input)
	if err != nil || second.Token != first.Token || second.TokenID != first.TokenID || !second.Expires.Equal(first.Expires) ||
		second.PreviousExpiresAt == nil || !second.PreviousExpiresAt.Equal(*first.PreviousExpiresAt) {
		t.Fatalf("same rotation request did not return its original credential: %v", err)
	}
	changed := input
	changed.GraceSeconds--
	if got, err := live.RotateCredentials(ctx, owner, agent.ID, changed); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("rotation accepted changed parameters under the same key: %v", err)
	}
	var body []byte
	if err := live.db.QueryRowContext(ctx, `SELECT body FROM command_receipts WHERE request_id=?`, input.RequestID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if len(body) == 0 || strings.Contains(string(body), first.Token) || strings.Contains(string(body), ownerToken) {
		t.Fatal("rotation persisted an empty receipt or a plaintext secret")
	}
	const replacementOwnerKey = "synthetic-replacement-owner-token-for-rotation"
	replacementOwner, err := live.Authenticate(ctx, replacementOwnerKey, replacementOwnerKey)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := live.RotateCredentials(ctx, replacementOwner, agent.ID, input); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("a different Owner credential opened the receipt: %v", err)
	}
	expired := *live
	expired.now = func() time.Time { return first.Expires.Add(time.Second) }
	if got, err := expired.RotateCredentials(ctx, owner, agent.ID, input); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("old rotation receipt recovered an expired token: %v", err)
	}
	var rotations int
	if err := live.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE kind='agent_credential_rotated'`).Scan(&rotations); err != nil || rotations != 1 {
		t.Fatalf("expected one rotation event after replay, got %d (%v)", rotations, err)
	}
	next := input
	next.RequestID = "rotate-next"
	if _, err := live.RotateCredentials(ctx, owner, agent.ID, next); err != nil {
		t.Fatal(err)
	}
	if _, err := live.Authenticate(ctx, first.Token, ownerToken); err != nil {
		t.Fatalf("first replacement should still authenticate during grace: %v", err)
	}
	if got, err := live.RotateCredentials(ctx, owner, agent.ID, input); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("old rotation receipt recovered a superseded token: %v", err)
	}
	if err := live.RevokeAgent(ctx, owner, agent.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := live.RotateCredentials(ctx, owner, agent.ID, next); PublicFault(err).Code != "CONFLICT" || got.Token != "" {
		t.Fatalf("old rotation receipt recovered a revoked token: %v", err)
	}
}

func checkSQLiteCommandCommit[T any](t *testing.T, operation string, peer, failed *Store, apply func(*Store) (T, error)) T {
	t.Helper()
	recovered, recoverErr := apply(failed)
	replay, err := apply(peer)
	if err != nil {
		t.Fatalf("%s explicit replay: %v", operation, err)
	}
	if recoverErr != nil || !reflect.DeepEqual(recovered, replay) {
		t.Errorf("%s did not recover the original committed receipt: %v", operation, recoverErr)
	}
	return replay
}
