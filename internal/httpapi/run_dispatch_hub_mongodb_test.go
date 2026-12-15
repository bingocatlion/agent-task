// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
)

const mongoWorkbenchChecklist = `## 1. Acceptance
- [ ] 1.1 Execute and approve on the assigned Runner
- [ ] 1.2 Leave the independent task pending
`

type mongoWorkbenchHub struct {
	t            *testing.T
	ctx          context.Context
	url          string
	ownerToken   string
	agentToken   string
	taskID       string
	pendingID    string
	checklist    string
	dispatchBody []byte
	command      func(...string) []byte
}

type mongoWorkbenchHubDispatch struct {
	TaskID string `json:"task_id"`
	RunID  string `json:"run_id"`
	Key    string `json:"dispatch_key"`
	Status string `json:"status"`
}

func startMongoWorkbenchHub(t *testing.T, ctx context.Context, binary, platformURL, projectID, workflowID, runnerID string, owner domain.User, tokens *executionmongo.TokensRepo) *mongoWorkbenchHub {
	t.Helper()
	const platformToken = "afp_mongo_workbench_to_hub_fixture"
	digest := sha256.Sum256([]byte(platformToken))
	if err := tokens.PutAPIToken(domain.APIToken{ID: "fixture-hub-dispatch", UserID: owner.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
		t.Fatal(err)
	}
	return launchMongoWorkbenchHub(t, ctx, binary, platformURL, projectID, workflowID, runnerID, platformToken)
}

func launchMongoWorkbenchHub(t *testing.T, ctx context.Context, binary, platformURL, projectID, workflowID, runnerID, platformToken string) *mongoWorkbenchHub {
	t.Helper()
	const ownerToken = "mongo-workbench-hub-owner-fixture"
	env := append(os.Environ(), "MANTIS_TOKEN=", "MANTIS_OWNER_TOKEN="+ownerToken, "MANTIS_LOOPFORGE_URL="+platformURL,
		"MANTIS_LOOPFORGE_TOKEN="+platformToken, "MANTIS_CONSOLE_ACCOUNTS_FILE=", "MANTIS_NOTIFICATION_PLATFORM_TOKEN=")
	command := func(args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = env
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("actual Hub command %s: %v\n%s", args[0], err, output)
		}
		return output
	}
	root := t.TempDir()
	db := filepath.Join(root, "hub.sqlite")
	command("init", "-db", db)
	serverCtx, stopServer := context.WithCancel(context.Background())
	t.Cleanup(stopServer)
	server := exec.CommandContext(serverCtx, binary, "serve", "-db", db, "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin", "-dispatch-interval", "1s")
	server.Env = env
	server.Stderr = os.Stderr
	stdin, err := server.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- server.Wait() }()
	t.Cleanup(func() {
		if err := stdin.Close(); err != nil {
			t.Error("stop Hub process:", err)
		}
		select {
		case err := <-exited:
			if err != nil {
				t.Error("wait for Hub process:", err)
			}
		case <-time.After(8 * time.Second):
			stopServer()
			<-exited
			t.Error("Hub did not exit after its parent closed stdin")
		}
	})
	address, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(address, "127.0.0.1:") {
		t.Fatalf("could not obtain loopback address from Hub: %q %v", address, err)
	}
	hubURL := "http://" + strings.TrimSpace(address)
	checklist := filepath.Join(root, "tasks.md")
	if err := os.WriteFile(checklist, []byte(mongoWorkbenchChecklist), 0o600); err != nil {
		t.Fatal(err)
	}
	command("project", "-url", hubURL, "-project", "demo")
	var imported []struct{ ID string }
	if err := json.Unmarshal(command("import", "-url", hubURL, "-project", "demo", "-change", "mongo-proof", "-file", checklist), &imported); err != nil ||
		len(imported) != 2 || imported[0].ID == "" || imported[1].ID == "" || imported[0].ID == imported[1].ID {
		t.Fatalf("Hub did not import both fixture tasks: %v", err)
	}
	var agent struct{ Token string }
	if err := json.Unmarshal(command("agent", "-url", hubURL, "-project", "demo", "-name", "mongo-runner-dispatcher"), &agent); err != nil || agent.Token == "" {
		t.Fatalf("Hub did not create the dispatch credential: %v", err)
	}
	command("dispatch-bind", "-url", hubURL, "-project", "demo", "-loopforge-url", platformURL,
		"-loopforge-project", projectID, "-workflow", workflowID, "-runner", runnerID, "-request-id", "mongo-workbench-binding")
	input, err := json.Marshal(map[string]string{"project": "demo", "change": "mongo-proof", "request_id": "mongo-workbench-dispatch", "task_id": imported[0].ID,
		"base_url": platformURL, "platform_project": projectID, "workflow_id": workflowID})
	if err != nil {
		t.Fatal(err)
	}
	return &mongoWorkbenchHub{t: t, ctx: ctx, url: hubURL, ownerToken: ownerToken, agentToken: agent.Token,
		taskID: imported[0].ID, pendingID: imported[1].ID, checklist: checklist, dispatchBody: input, command: command}
}

func (h *mongoWorkbenchHub) submit() mongoWorkbenchHubDispatch {
	h.t.Helper()
	var receipt mongoWorkbenchHubDispatch
	h.request(http.MethodPost, "/dispatches/submit", h.agentToken, h.dispatchBody, &receipt)
	return receipt
}

func (h *mongoWorkbenchHub) request(method, path, token string, input []byte, output any) {
	h.t.Helper()
	req, err := http.NewRequestWithContext(h.ctx, method, h.url+"/api/hub/v1"+path, bytes.NewReader(input))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 8<<10))
		h.t.Fatalf("actual Hub %s %s returned %d: %s", method, path, response.StatusCode, detail)
	}
	if err := json.NewDecoder(response.Body).Decode(output); err != nil {
		h.t.Fatal(err)
	}
}

func (h *mongoWorkbenchHub) verifyReviewedChecklist(runID, key string) {
	h.t.Helper()
	awaitMongoWorkbench(h.t, h.ctx, "Hub receiving the approved execution result", func() bool {
		receipt := h.submit()
		if receipt.RunID != runID || receipt.Key != key || receipt.TaskID != h.taskID || receipt.Status == "failed" {
			h.t.Fatalf("Hub result did not belong to the original task: %+v", receipt)
		}
		return receipt.Status == "succeeded"
	})
	var task struct{ Status string }
	h.request(http.MethodGet, "/projects/demo/tasks/"+h.taskID, h.ownerToken, nil, &task)
	if task.Status != "review" {
		h.t.Fatalf("Hub task status before human review = %q", task.Status)
	}
	if original, err := os.ReadFile(h.checklist); err != nil || string(original) != mongoWorkbenchChecklist {
		h.t.Fatalf("source tasks.md changed before review: %q (%v)", original, err)
	}
	h.command("review", "-url", h.url, "-project", "demo", "-id", h.taskID, "-verdict", "approve")
	h.command("sync", "-url", h.url, "-project", "demo", "-change", "mongo-proof", "-file", h.checklist)
	if updated, err := os.ReadFile(h.checklist); err != nil || string(updated) != strings.Replace(mongoWorkbenchChecklist, "[ ]", "[x]", 1) {
		h.t.Fatalf("reviewed task was not checked in the original tasks.md: %q (%v)", updated, err)
	}
	h.request(http.MethodGet, "/projects/demo/tasks/"+h.taskID, h.ownerToken, nil, &task)
	if task.Status != "done" {
		h.t.Fatalf("Hub task status after human review = %q", task.Status)
	}
	h.request(http.MethodGet, "/projects/demo/tasks/"+h.pendingID, h.ownerToken, nil, &task)
	if task.Status != "todo" {
		h.t.Fatalf("independent Hub task status = %q, want todo", task.Status)
	}
	h.t.Logf("actual Hub reviewed task %s for execution %s and wrote back its tasks.md entry", h.taskID, runID)
}
