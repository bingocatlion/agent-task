// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLegacyRunnerTerminalRecoversOriginalEvidence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "runner.sqlite")
	check := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{})
		check(t, err)
		t.Cleanup(func() { check(t, s.Close()) })
		return s
	}
	writer, peer := open(), open()
	check(t, writer.Init(ctx))
	const project = "legacy-runner"
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	check(t, err)
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-legacy",
		TaskDraft: TaskDraft{Title: "Old Runner terminal update"}})
	check(t, err)
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Legacy Agent", Scope: "write"})
	check(t, err)
	actor, err := writer.Authenticate(ctx, agent.Token, "")
	check(t, err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(t, err)
	reserved, err := writer.ReserveDispatch(ctx, actor, DispatchInput{ClaimInput: ClaimInput{Project: project},
		TaskID: task.ID, RequestID: "legacy-dispatch", BaseURL: binding.BaseURL,
		PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID})
	check(t, err)
	if reserved == nil || reserved.KeyedCreation() {
		t.Fatal("fixture did not reserve an unmanaged dispatch")
	}
	observation := DispatchUpdate{Project: project, RequestID: "legacy-dispatch", RunID: "original-run", Status: "running"}
	_, err = writer.UpdateDispatch(ctx, actor, observation)
	check(t, err)
	observation.Status, observation.Result = "succeeded", "Original Runner evidence"
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String(), cancel: func() {}}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() { check(t, faultDB.Close()) })
	broken := *writer
	broken.db = faultDB
	if out, err := broken.UpdateDispatch(ctx, actor, observation); out.TaskID != "" || PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("uncommitted terminal update returned evidence: %+v (%v)", out, err)
	}
	current, err := peer.GetTask(ctx, owner, project, task.ID)
	check(t, err)
	if current.Status != "doing" || len(current.Notes) != 0 {
		t.Fatalf("rejected commit changed original task: status=%s notes=%d", current.Status, len(current.Notes))
	}
	_, err = peer.db.ExecContext(ctx, `CREATE TRIGGER reject_legacy_runner_receipt BEFORE INSERT ON command_receipts
		WHEN NEW.kind='runner-terminal'
		BEGIN SELECT RAISE(ABORT,'fixture rejects Runner receipt'); END;`)
	check(t, err)
	if _, err := writer.UpdateDispatch(ctx, actor, observation); err == nil {
		t.Fatal("legacy terminal update succeeded without a durable receipt")
	}
	current, err = peer.GetTask(ctx, owner, project, task.ID)
	check(t, err)
	if current.Status != "doing" || len(current.Notes) != 0 {
		t.Fatal("receipt rejection did not roll back the original task and evidence")
	}
	_, err = peer.db.ExecContext(ctx, "DROP TRIGGER reject_legacy_runner_receipt")
	check(t, err)

	connector.commitData, connector.cancel = true, func() {}
	original, err := broken.UpdateDispatch(ctx, actor, observation)
	if err != nil || original.Status != "succeeded" || original.RunID != observation.RunID || original.TaskID != task.ID {
		t.Fatalf("legacy Runner could not recover its published terminal response: %+v (%v)", original, err)
	}
	replay, err := peer.UpdateDispatch(ctx, actor, observation)
	if err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("peer did not replay the original terminal result: %+v (%v)", replay, err)
	}
	changed := observation
	changed.Result = "Different Runner evidence"
	if _, err := peer.UpdateDispatch(ctx, actor, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed legacy evidence was accepted: %v", err)
	}
	current, err = peer.GetTask(ctx, owner, project, task.ID)
	check(t, err)
	page, err := peer.Events(ctx, owner, project, 0)
	check(t, err)
	handoffs := 0
	for _, item := range page.Items {
		if item.Kind == "task_handoff" {
			handoffs++
		}
	}
	if current.Status != "review" || len(current.Notes) != 1 || handoffs != 1 {
		t.Fatalf("terminal replay changed the task or project event: %s, %d notes, %d handoffs", current.Status, len(current.Notes), handoffs)
	}
	t.Log("Unmanaged Runner recovered the committed evidence and published a single review handoff")

	t.Run("revocation before HTTP terminal readback preserves the committed result", func(t *testing.T) {
		task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-revocation",
			TaskDraft: TaskDraft{Title: "Reconcile after authority changed"}})
		check(t, err)
		const request = "dispatch-revocation"
		reservation, err := writer.ReserveDispatch(ctx, actor, DispatchInput{ClaimInput: ClaimInput{Project: project},
			TaskID: task.ID, RequestID: request, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID})
		check(t, err)
		if reservation == nil || reservation.TaskID != task.ID {
			t.Fatal("did not reserve the task used for revocation")
		}
		observation := DispatchUpdate{Project: project, RequestID: request, RunID: "revoked-agent-run", Status: "running"}
		_, err = writer.UpdateDispatch(ctx, actor, observation)
		check(t, err)
		observation.Status, observation.Result = "succeeded", "Result committed before revocation"
		connector.cancel = func() { check(t, peer.RevokeAgent(ctx, owner, agent.ID)) }
		handler, err := NewHandler(&broken, "runner-fixture-owner-key-for-readback")
		check(t, err)
		body, err := json.Marshal(observation)
		check(t, err)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/dispatches/update", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+agent.Token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var denied Fault
		check(t, json.Unmarshal(rec.Body.Bytes(), &denied))
		if rec.Code != http.StatusUnauthorized || denied.Code != "UNAUTHORIZED" {
			t.Fatalf("terminal readback after revocation returned %d %s, want 401 UNAUTHORIZED", rec.Code, denied.Code)
		}
		confirmed, err := peer.GetTask(ctx, owner, project, task.ID)
		check(t, err)
		events, err := peer.Events(ctx, owner, project, 0)
		check(t, err)
		handoffs := 0
		for _, item := range events.Items {
			if item.TaskID == task.ID && item.Kind == "task_handoff" {
				handoffs++
			}
		}
		if confirmed.Status != "review" || len(confirmed.Notes) != 1 || handoffs != 1 {
			t.Fatalf("revocation changed the committed review: %s, %d notes, %d handoffs", confirmed.Status, len(confirmed.Notes), handoffs)
		}
		receipt, err := inTxOptions(ctx, peer.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Dispatch, error) {
			ref := RunnerDispatchRef{Project: project, RequestID: request}
			dispatch, err := getDispatch(ctx, tx, ref.Project, ref.RequestID)
			if err != nil {
				return Dispatch{}, err
			}
			result, found, err := readRunnerTerminalReceipt(ctx, tx, ref, dispatch, observation)
			if err == nil && !found {
				t.Error("revocation lost the persisted result receipt")
			}
			return result, err
		})
		if err != nil || receipt.TaskID != task.ID || receipt.RunID != observation.RunID || receipt.Status != observation.Status {
			t.Fatalf("unexpected persisted result receipt: %+v (%v)", receipt, err)
		}
	})
}
