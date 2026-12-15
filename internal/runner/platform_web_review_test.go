// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestPlatformWebReviewWithCodex(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" || os.Getenv("MANTIS_LIVE_CODEX") != "1" {
		t.Skip("requires built web bundles, an authenticated Codex Runner and Chromium")
	}
	t.Setenv("AGENTFLOW_SESSION_SECRET", rand.Text())
	testMantisHubDispatchThroughRunner(t, "web-review")
}

func setupWebReviewAccount(t *testing.T, root string) string {
	t.Helper()
	token := rand.Text() + rand.Text()
	file := filepath.Join(root, "account-token")
	if err := os.WriteFile(file, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal([]map[string]string{{"user_id": "workbench-owner", "project": "demo", "token_sha256": fmt.Sprintf("%x", sha256.Sum256([]byte(token)))}})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "accounts.json"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func verifyPlatformWebReview(t *testing.T, ctx context.Context, store *repo.Store, wf domain.WorkflowDefinition, platform, hubURL, binary, file, dispatcher, owner, task string, user domain.User, platformToken string) {
	t.Helper()
	t.Setenv("MANTIS_HUB_WEB_URL", hubURL)
	var err error
	role := "web-review-codex"
	if err = store.PutMCPServer(domain.MCPServerDefinition{ID: "mantis", Name: "mantis", Scope: "project", ProjectID: wf.ProjectID, Transport: "stdio", Command: binary, Args: []string{"stdio", "-account", "-url", hubURL, "-account-token-file", file}}); err != nil {
		t.Fatal(err)
	}
	if err = store.PutAgent(domain.AgentDefinition{ID: role, Name: role, ExecutorID: "codex", MCPServers: []string{"mantis"}, Prompt: "Call mantis.whoami. Return your actual Hub agent_id and the sum of 19 and 23. Submit a passing gate result with the exact ID and computed sum as evidence. Do not modify files."}); err != nil {
		t.Fatal(err)
	}
	wf, _ = store.Workflow(wf.ID)
	wf.Nodes = []domain.WorkflowNode{{ID: "work", Name: "Codex verification", Type: "agent", AgentID: role, ExecutorID: "codex", MaxAttempts: 1}, {ID: "gate", Name: "Human review", Type: "approval", MaxAttempts: 1}}
	wf.Edges = []domain.WorkflowEdge{{ID: "review", Source: "work", Target: "gate", When: "success"}}
	if err = store.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	cookie, err := auth.SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now()}, os.Getenv("AGENTFLOW_SESSION_SECRET"))
	if err != nil {
		t.Fatal(err)
	}
	script := "platform-web-review.mjs"
	var viewerToken string
	if os.Getenv("MANTIS_DESKTOP_WORKBENCH") == "1" {
		script = "desktop-workbench-review.mjs"
		if err := store.PutUser(domain.User{LoginName: "execution-workbench-viewer"}); err != nil {
			t.Fatal(err)
		}
		viewer, ok := store.UserByLoginName("execution-workbench-viewer")
		project, found := store.Project(wf.ProjectID)
		if !ok || !found {
			t.Fatal("desktop review fixture is incomplete")
		}
		project.Members = append(project.Members, domain.ProjectMember{UserID: viewer.ID, Role: domain.ProjectRoleViewer})
		if err := store.PutProject(project); err != nil {
			t.Fatal(err)
		}
		viewerToken = rand.Text() + rand.Text()
		digest := sha256.Sum256([]byte(viewerToken))
		if err := store.PutAPIToken(domain.APIToken{ID: "desktop-review-viewer", UserID: viewer.ID, TokenHash: fmt.Sprintf("%x", digest)}); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(ctx, "node", "../../e2e/mantis/"+script)
	cmd.Env = append(os.Environ(), "WEB_REVIEW_PLATFORM="+platform, "WEB_REVIEW_COOKIE="+cookie, "WEB_REVIEW_HUB="+hubURL, "WEB_REVIEW_TASK="+task, "WEB_REVIEW_DISPATCHER="+dispatcher, "WEB_REVIEW_OWNER="+owner, "WEB_REVIEW_PLATFORM_TOKEN="+platformToken, "WEB_REVIEW_VIEWER="+viewerToken)
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		runs, _ := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: wf.ProjectID}, "")
		for _, r := range runs {
			run, _ := store.Run(r.ID)
			for id, n := range run.Nodes {
				t.Log(id, n.Status, n.Error)
			}
		}
		t.Fatal(err)
	}
	var proof struct {
		Run      string
		Instance string
	}
	if err = json.Unmarshal(output, &proof); err != nil {
		t.Fatal(err)
	}
	run, ok := store.Run(proof.Run)
	if !ok || run.Status != "succeeded" || proof.Instance == "" || run.Nodes["gate"].Status != "succeeded" {
		t.Fatal("missing run or instance")
	}
	logs, err := store.DumpRunLogs(proof.Run, "work")
	if err != nil {
		t.Fatal(err)
	}
	matched := false
	for _, record := range logs {
		if strings.Contains(record.Body, proof.Instance) && strings.Contains(record.Body, "42") {
			matched = true
			break
		}
	}
	if !matched {
		t.Fatal("Codex node logs do not corroborate the Hub instance and result")
	}
	t.Log(string(output))
}
