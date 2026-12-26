//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"bytes"
	"context"
	"crypto/ed25519"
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

type localRecoveryFence struct {
	recoveryFixtureFence
	lost bool
}

func (f *localRecoveryFence) CheckPublication(context.Context) error {
	if f.lost {
		return errBoundWorkspaceIdentity
	}
	return nil
}

func TestRunnerCheckpointRecoveryOnHost(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	original := filepath.Join(target, "workspace")
	if err := os.WriteFile(filepath.Join(original, "file"), []byte("current"), 0600); err != nil {
		t.Fatal(err)
	}
	body, err := runtime.CreateWorkspaceCheckpoint(original)
	if err != nil {
		t.Fatal(err)
	}
	task := domain.RunnerTask{ID: "rt-scc-" + newWorkspaceNonce(), RunnerID: "runner", RunID: "run-one", Workspace: "runs/run-one", ExpectedWorkspaceIdentity: identity, WorkspaceCleanupGeneration: 2, Attempt: 1}
	proof, err := recoverBoundRunnerWorkspace(t.Context(), root, task, func() {})
	if err != nil {
		t.Fatal(err)
	}
	public, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := domain.RunnerRecoveryGrant{Head: domain.RunnerRecoveryHead{StageSHA256: newWorkspaceNonce(), HistorySHA256: newWorkspaceNonce(), ProjectID: "project", RunID: task.RunID, RunnerID: task.RunnerID, ResponsibleUserID: 1, RunnerOwnerID: 1, NodeAttempt: 2, ArchiveID: strings.Repeat("c", 32), Size: int64(len(body)), SHA256: recoveryHash(body), CleanupTask: task.ID, CleanupWitness: proof, CleanupGeneration: task.WorkspaceCleanupGeneration, OriginalIdentity: identity}, OperationSHA256: newWorkspaceNonce(), SessionSHA256: domain.RecoverySession(public), UntilMS: time.Now().Add(time.Minute).UnixMilli()}
	fence := &localRecoveryFence{recoveryFixtureFence{grant}, true}
	apply := func(seed, archive []byte) (domain.SignedRunnerRecovery, error) {
		return RecoverOnHost(t.Context(), root, seed, grant, fence, bytes.NewReader(archive))
	}
	expiredGrant := grant
	expiredGrant.UntilMS = time.Now().Add(-time.Minute).UnixMilli()
	expiredFence := &localRecoveryFence{recoveryFixtureFence: recoveryFixtureFence{expiredGrant}}
	expiredResult, err := RecoverOnHost(t.Context(), root, key.Seed(), expiredGrant, expiredFence, bytes.NewReader(body))
	if !errors.Is(err, errBoundWorkspaceIdentity) || expiredResult != (domain.SignedRunnerRecovery{}) {
		t.Fatalf("expired grant returned receipt %+v, err=%v", expiredResult, err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("expired grant published workspace, stat err=%v", err)
	}
	if _, err := apply(key.Seed(), body); err == nil {
		t.Fatal("lost publication fence accepted")
	}
	fence.lost = false
	if _, err := apply(make([]byte, 32), body); err == nil {
		t.Fatal("wrong registration accepted")
	}
	if _, err := apply(key.Seed(), body[:len(body)/2]); err == nil {
		t.Fatal("truncated archive accepted")
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatal("failed lease published workspace")
	}
	result, err := apply(key.Seed(), body)
	if err != nil || !result.ValidFor(grant) {
		t.Fatalf("invalid publication: %v", err)
	}
	fence.lost = true
	if again, err := apply(key.Seed(), nil); err != nil || again != result {
		t.Fatalf("lost response did not resolve to the same identity: %v", err)
	}
	unavailable := target + "-unavailable"
	if err := os.Rename(target, unavailable); err != nil {
		t.Fatal(err)
	}
	fence.lost = false
	retry, err := apply(key.Seed(), body)
	if !errors.Is(err, errBoundWorkspaceIdentity) || retry != (domain.SignedRunnerRecovery{}) {
		t.Fatalf("retry with a missing published workspace returned receipt %+v, err=%v", retry, err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("retry replaced the published workspace, stat err=%v", err)
	}
	if err := os.Rename(unavailable, target); err != nil {
		t.Fatal(err)
	}
	if again, err := apply(key.Seed(), nil); err != nil || again != result {
		t.Fatalf("restored workspace did not resolve to the original identity: %v", err)
	}
	result.WorkspaceIdentity = newWorkspaceNonce()
	if result.ValidFor(grant) {
		t.Fatal("substituted receipt accepted")
	}
	if err := os.WriteFile(filepath.Join(target, recoveryReceiptName), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := apply(key.Seed(), body); err == nil {
		t.Fatal("tampered receipt was silently replaced")
	}
}
