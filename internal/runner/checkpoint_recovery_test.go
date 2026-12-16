//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
	"github.com/gorilla/websocket"
)

type recoveryFixtureFence struct{ grant domain.RunnerRecoveryGrant }

func (f recoveryFixtureFence) WithRunnerRecovery(ctx context.Context, g domain.RunnerRecoveryGrant, use func(context.Context) error) error {
	if f.grant != g {
		return errBoundWorkspaceIdentity
	}
	return use(ctx)
}

func TestRunnerCheckpointRecovery(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	original := filepath.Join(target, "workspace")
	if err := os.WriteFile(filepath.Join(original, "approved.txt"), []byte("approved attempt two"), 0600); err != nil {
		t.Fatal(err)
	}
	body, err := runtime.CreateWorkspaceCheckpoint(original)
	if err != nil {
		t.Fatal(err)
	}
	task := domain.RunnerTask{ID: "rt-scc-" + strings.Repeat("a", 64), RunnerID: "registered-original", RunID: "run-one", Workspace: "runs/run-one", ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 3, Attempt: 1}
	proof, err := recoverBoundRunnerWorkspace(t.Context(), root, task, func() {})
	if err != nil {
		t.Fatal(err)
	}
	session := newWorkspaceNonce()
	grant := domain.RunnerRecoveryGrant{Head: domain.RunnerRecoveryHead{
		StageSHA256: newWorkspaceNonce(), HistorySHA256: newWorkspaceNonce(), ProjectID: "project", RunID: task.RunID, RunnerID: task.RunnerID, ResponsibleUserID: 1, RunnerOwnerID: 2, NodeAttempt: 2,
		ArchiveID: strings.Repeat("b", 32), Size: int64(len(body)), SHA256: recoveryHash(body),
		CleanupTask: task.ID, CleanupWitness: proof, OriginalIdentity: identity, CleanupGeneration: task.WorkspaceCleanupGeneration,
	}, OperationSHA256: newWorkspaceNonce(), SessionSHA256: recoveryHash([]byte(session)), UntilMS: time.Now().Add(30 * time.Second).UnixMilli()}
	result := make(chan error, 1)
	bootstrap := newWorkspaceNonce()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/runners/register" {
			var input RegisterRequest
			if r.Header.Get("X-Bootstrap-Token") != bootstrap || json.NewDecoder(r.Body).Decode(&input) != nil || input.RunnerID != task.RunnerID {
				w.WriteHeader(403)
				return
			}
			_ = json.NewEncoder(w).Encode(RegisterResponse{RunnerID: task.RunnerID, SessionToken: session, ExpiresAt: time.Now().Add(time.Hour)})
			return
		}
		if r.URL.Path != "/runners/connect" || r.Header.Get("Authorization") != "Bearer "+session {
			w.WriteHeader(401)
			return
		}
		upgrader := websocket.Upgrader{}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			result <- err
			return
		}
		defer ws.Close()
		result <- sendRecoveryFixture(ws, grant, body)
	}))
	defer srv.Close()
	d := &Daemon{cfg: Config{DefaultWorkspaceRoot: root, ServerURL: srv.URL, StatePath: filepath.Join(root, "state.json")}, client: NewClient(srv.URL)}
	reg, err := d.client.Register(t.Context(), bootstrap, RegisterRequest{RunnerID: task.RunnerID})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.saveState(daemonState{RunnerID: reg.RunnerID, SessionToken: reg.SessionToken, ExpiresAt: reg.ExpiresAt}); err != nil {
		t.Fatal(err)
	}
	fence := recoveryFixtureFence{grant}
	if err := d.RecoverCheckpoint(t.Context(), grant, nil); err == nil {
		t.Fatal("missing external authority accepted")
	}
	for _, mutate := range []func(*domain.RunnerRecoveryGrant){
		func(g *domain.RunnerRecoveryGrant) { g.SessionSHA256 = newWorkspaceNonce() },
		func(g *domain.RunnerRecoveryGrant) { g.Head.CleanupWitness = newWorkspaceNonce() },
		func(g *domain.RunnerRecoveryGrant) { g.Head.RunnerID = "another" },
		func(g *domain.RunnerRecoveryGrant) { g.UntilMS = 1 },
	} {
		bad := grant
		mutate(&bad)
		if err := d.RecoverCheckpoint(t.Context(), bad, recoveryFixtureFence{bad}); err == nil {
			t.Fatal("invalid recovery admitted")
		}
	}
	bad := grant
	bad.Head.NodeAttempt--
	if err := d.RecoverCheckpoint(t.Context(), bad, fence); err == nil {
		t.Fatal("different approval admitted")
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatal("failed grant published a workspace")
	}
	if err := d.RecoverCheckpoint(t.Context(), grant, fence); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(target, recoveryReceiptName))
	var receipt domain.RunnerRecoveryReceipt
	if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.Scope != grant.Scope() || receipt.WorkspaceIdentity == identity || verifyRunnerWorkspace(root, task.RunID, receipt.WorkspaceIdentity) != nil {
		t.Fatal("restored workspace lost its new physical binding")
	}
	data, err := os.ReadFile(filepath.Join(original, "approved.txt"))
	if err != nil || string(data) != "approved attempt two" {
		t.Fatal("wrong restored file")
	}
	if err := d.RecoverCheckpoint(t.Context(), grant, fence); err == nil {
		t.Fatal("existing workspace replaced")
	}
}

func sendRecoveryFixture(ws *websocket.Conn, g domain.RunnerRecoveryGrant, body []byte) error {
	_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
	var hello controlMessage
	if err := ws.ReadJSON(&hello); err != nil {
		return err
	}
	if hello.Type != "hello" || hello.RequestID != g.Scope() {
		return errors.New("wrong recovery hello")
	}
	send := func(op string, info domain.WorkspaceCheckpointTransfer, dst any) error {
		request := domain.RunnerWorkspaceRequest{Operation: op, RunID: g.Head.RunID, WorkspaceLayout: domain.RunnerWorkspaceLayoutShared, NativeCheckpointScope: g.Scope(), CheckpointTransfer: &info}
		if err := ws.WriteJSON(controlMessage{Type: "workspace.request", RequestID: op, WorkspaceRequest: &request}); err != nil {
			return err
		}
		var response controlMessage
		if err := ws.ReadJSON(&response); err != nil {
			return err
		}
		if response.RequestID != op || response.WorkspaceResponse == nil || response.WorkspaceResponse.Status != 200 {
			return fmt.Errorf("failed %s", op)
		}
		return json.Unmarshal(response.WorkspaceResponse.Payload, dst)
	}
	var upload, ack domain.WorkspaceCheckpointTransfer
	if err := send(domain.RunnerWorkspaceOperationCheckpointUpload, domain.WorkspaceCheckpointTransfer{NativeArchiveID: g.Head.ArchiveID, Size: g.Head.Size, SHA256: g.Head.SHA256}, &upload); err != nil {
		return err
	}
	if upload.NativeCheckpointScope != g.Scope() || upload.ID == "" {
		return errors.New("missing scoped handle")
	}
	if err := send(domain.RunnerWorkspaceOperationCheckpointAppend, domain.WorkspaceCheckpointTransfer{ID: upload.ID, Data: body}, &ack); err != nil {
		return err
	}
	if ack.ID != upload.ID || ack.Offset != g.Head.Size || ack.NativeCheckpointScope != g.Scope() {
		return errors.New("bad acknowledgement")
	}
	var receipt domain.RunnerRecoveryReceipt
	if err := send(domain.RunnerWorkspaceOperationCheckpointCommit, domain.WorkspaceCheckpointTransfer{ID: upload.ID}, &receipt); err != nil {
		return err
	}
	if receipt.Scope != g.Scope() || !domain.ValidRunnerWorkspaceIdentity(receipt.WorkspaceIdentity) {
		return errors.New("wrong publication receipt")
	}
	return nil
}
