// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage/sqlite"
)

func TestWritebackOutbox_ApprovalAndConfirmationCommitWithDelivery(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	first, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(first.Init(ctx))
	second, err := Open(path, Options{})
	check(err)
	t.Cleanup(func() { _ = second.Close() })

	const project, change = "demo", "release"
	owner := Actor{ID: "owner", Owner: true}
	_, err = first.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	_, err = first.Import(ctx, owner, ImportInput{Project: project, Change: change, Entries: []ImportEntry{
		{Key: "1.1", Title: "Deliver a checklist result", Fingerprint: strings.Repeat("a", 64)},
	}})
	check(err)
	agent, err := first.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Worker"})
	check(err)
	worker, err := first.Authenticate(ctx, agent.Token, "")
	check(err)
	claimed, err := first.ClaimNext(ctx, worker, ClaimInput{Project: project})
	check(err)
	if claimed == nil {
		t.Fatal("fixture task was not eligible")
	}
	_, err = first.Handoff(ctx, worker, HandoffInput{
		LeaseInput: LeaseInput{Project: project, TaskID: claimed.ID, ClaimToken: claimed.Token},
		ToStatus:   "review", Note: "Ready for a decision.", RequestID: "submit",
	})
	check(err)
	in := ReviewInput{Project: project, TaskID: claimed.ID, Verdict: "approve", ExpectedRevision: &claimed.Attempt, RequestID: "decision"}

	read := func(want string, pendingCount int, eventKind string, eventCount int) []PendingTask {
		t.Helper()
		task, err := second.GetTask(ctx, owner, project, claimed.ID)
		check(err)
		pending, err := second.Pending(ctx, owner, project, change)
		check(err)
		events, err := second.Events(ctx, owner, project, 0)
		check(err)
		var count int
		for _, event := range events.Items {
			if event.Kind == eventKind && event.TaskID == claimed.ID {
				count++
			}
		}
		if task.Status != want || len(pending) != pendingCount || count != eventCount {
			t.Fatalf("observed status=%q, pending=%d, %s events=%d", task.Status, len(pending), eventKind, count)
		}
		return pending
	}

	_, err = first.db.ExecContext(ctx, `CREATE TEMP TRIGGER fail_enqueue BEFORE INSERT ON writeback_outbox
		BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END`)
	check(err)
	if _, err := first.Review(ctx, owner, in); err == nil || !strings.Contains(err.Error(), "injected enqueue failure") {
		t.Fatalf("approval committed without a durable outbox entry: %v", err)
	}
	read("review", 0, "review_approve", 0)
	_, err = first.db.ExecContext(ctx, `DROP TRIGGER fail_enqueue`)
	check(err)
	approved, err := first.Review(ctx, owner, in)
	check(err)
	replayed, err := second.Review(ctx, owner, in)
	check(err)
	if approved.Status != "done" || replayed.ID != approved.ID || replayed.Status != approved.Status {
		t.Fatalf("approval replay disagrees with committed outcome: before=%+v, after=%+v", approved.Task, replayed.Task)
	}
	pending := read("done", 1, "review_approve", 1)
	if pending[0].TaskID != claimed.ID || pending[0].SubmissionRevision != claimed.Attempt {
		t.Fatalf("outbox changed the approved coordinates: %+v", pending)
	}

	report := SyncInput{Project: project, Change: change, Tasks: pending, ConfirmationID: "written", FileSHA256: strings.Repeat("c", 64)}
	conflict := report
	conflict.ConfirmationID = "conflict"
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	faults := &commitFaultConnector{dsn: dsn.String(), commitData: true, cancel: func() {}}
	faultDB := sql.OpenDB(faults)
	t.Cleanup(func() { check(faultDB.Close()) })
	writer := *first
	writer.db = faultDB
	if count, err := writer.RecordWritebackConflict(ctx, owner, conflict); err != nil || count != 1 {
		t.Fatalf("expected committed conflict receipt after lost reply: count=%d, err=%v", count, err)
	}
	read("done", 1, "spec_sync_conflict", 1)

	_, err = first.db.ExecContext(ctx, `CREATE TEMP TRIGGER fail_retire BEFORE DELETE ON writeback_outbox
		BEGIN SELECT RAISE(ABORT, 'injected retirement failure'); END`)
	check(err)
	if _, err := first.Acknowledge(ctx, owner, report); err == nil || !strings.Contains(err.Error(), "injected retirement failure") {
		t.Fatalf("confirmation committed without retiring the outbox entry: %v", err)
	}
	read("done", 1, "spec_synced", 0)
	if _, err := second.GetWritebackReceipt(ctx, owner, project, change, report.ConfirmationID); PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("failed confirmation left an authoritative receipt: %v", err)
	}
	_, err = first.db.ExecContext(ctx, `DROP TRIGGER fail_retire`)
	check(err)
	faults.commitData, faults.cancel = false, func() {}
	if count, err := writer.Acknowledge(ctx, owner, report); count != 0 || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("uncommitted confirmation appeared durable: count=%d, err=%v", count, err)
	}
	read("done", 1, "spec_synced", 0)
	faults.commitData, faults.cancel = true, func() {
		saved, err := second.GetWritebackReceipt(ctx, owner, project, change, report.ConfirmationID)
		check(err)
		if saved.Outcome != "confirmed" || saved.FileSHA256 != report.FileSHA256 {
			t.Fatalf("peer observed a different confirmation after commit: %+v", saved)
		}
	}
	for _, instance := range []*Store{&writer, second} {
		if count, err := instance.Acknowledge(ctx, owner, report); err != nil || count != 1 {
			t.Fatalf("completion replay failed: count=%d, err=%v", count, err)
		}
	}
	read("done", 0, "spec_synced", 1)
	if count, err := second.RecordWritebackConflict(ctx, owner, conflict); err != nil || count != 1 {
		t.Fatalf("original conflict could not be replayed after confirmation: count=%d, err=%v", count, err)
	}
	changed := report
	changed.FileSHA256 = strings.Repeat("d", 64)
	if _, err := second.Acknowledge(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("confirmation ID accepted a different file fingerprint: %v", err)
	}
	read("done", 0, "spec_synced", 1)
	_, err = sqlite.NewSchema(second.db, nil).ChangeCutover(ctx, "freeze", "freeze-checklist-receipts", 1)
	check(err)
	if count, err := first.Acknowledge(ctx, owner, report); err != nil || count != 1 {
		t.Fatalf("frozen source lost the original confirmation: count=%d, err=%v", count, err)
	}
	if count, err := second.RecordWritebackConflict(ctx, owner, conflict); err != nil || count != 1 {
		t.Fatalf("frozen source lost the original conflict: count=%d, err=%v", count, err)
	}
	if _, err := first.Acknowledge(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("frozen source accepted different bytes for the same confirmation: %v", err)
	}
	fresh := report
	fresh.ConfirmationID = "new-while-frozen"
	if count, err := first.Acknowledge(ctx, owner, fresh); count != 0 || PublicFault(err).Code != "STORAGE_FROZEN" {
		t.Fatalf("new report bypassed the frozen source: count=%d, err=%v", count, err)
	}
	if _, err := second.GetWritebackReceipt(ctx, owner, project, change, fresh.ConfirmationID); PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("new report left a receipt in the frozen source: %v", err)
	}
	read("done", 0, "spec_synced", 1)
	read("done", 0, "spec_sync_conflict", 1)
	t.Log("SQLite recovered both original writeback receipts after source freeze")
}

func TestWritebackOutbox_BackfillsOnlyPendingApprovals_WhenUpgradingSQL22(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "legacy.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	old, err := store.applyMigrations(ctx, scripts[:22])
	if err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	const project, change = "demo", "migration"
	if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct {
		key, source, status string
		synced, conflict    bool
	}{
		{"pending", "openspec", "done", false, false},
		{"conflict", "openspec", "done", false, true},
		{"completed", "openspec", "done", true, false},
		{"manual", "manual", "done", true, false},
		{"review", "openspec", "review", false, false},
	} {
		_, err := store.db.ExecContext(ctx, `INSERT INTO tasks
			(id,project,change_key,spec_key,title,fingerprint,position,status,source,attempt,spec_synced,spec_sync_conflict)
			VALUES(?,?,?,?,'historical task',?,0,?,?,3,?,?)`,
			fixture.key, project, change, fixture.key, strings.Repeat("a", 64), fixture.status, fixture.source,
			fixture.synced, fixture.conflict)
		if err != nil {
			t.Fatal(err)
		}
	}
	upgraded, err := store.Migrate(ctx)
	if err != nil || upgraded.Version != len(scripts) || upgraded.History[21] != old.History[21] {
		t.Fatalf("migration did not preserve the existing audit history: version=%d, err=%v", upgraded.Version, err)
	}
	pending, err := store.Pending(ctx, owner, project, change)
	if err != nil || len(pending) != 2 || pending[0].TaskID != "conflict" || pending[1].TaskID != "pending" {
		t.Fatalf("pending historical approvals were not retained: %+v, %v", pending, err)
	}
	for _, item := range pending {
		if item.SubmissionRevision != 3 {
			t.Fatalf("writeback version changed during upgrade: %+v", item)
		}
	}
	task, err := store.GetTask(ctx, owner, project, "conflict")
	if err != nil || task.SpecSyncStatus != "conflict" {
		t.Fatalf("migration lost conflict status: %+v, %v", task.Task, err)
	}
}
