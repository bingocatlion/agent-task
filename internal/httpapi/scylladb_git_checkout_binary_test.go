// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/auth"
	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryChecksOutProtectedGitHTTPS(t *testing.T) {
	if os.Getenv("MANTIS_TEST_SCYLLADB_GIT_HTTPS") != "1" {
		t.Skip("set MANTIS_TEST_SCYLLADB_GIT_HTTPS=1 for the isolated HTTPS checkout fixture")
	}
	execution, runnerBinary := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN")
	if execution == "" || runnerBinary == "" {
		t.Fatal("provide native MANTIS_EXECUTION_BIN and MANTIS_RUNNER_BIN binaries")
	}
	_, _, observer, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	root := t.TempDir()
	git := startPrivateExecutionGit(t, ctx, root)
	const ownerLogin = "scylla-git-owner"
	const password = "scylla-git-isolated-fixture-password"
	const executionKey = "fixture:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	accounts, err := scylladb.OpenAccountsRepo(ctx, observer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	provisioned, first, err := accounts.RegisterLocalAccount(ownerLogin, password, accountstore.SignupPolicy{AllowBootstrap: true})
	if err != nil || !first || !domain.IsPlatformAdmin(provisioned) {
		t.Fatalf("could not provision the disposable execution administrator: %v", err)
	}
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_ALLOW_SIGNUP=true", "AGENTFLOW_AUTH_REQUIRED=true", credcrypt.EnvKeys+"="+executionKey)
	api := startMongoFixtureProcess(t, root, "scylla-git-api", execution, env, "-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	base := executionProcessURL(t, ctx, api)
	call := mongoExecutionHTTPCall(t, ctx)
	var ownerIdentity struct{ User auth.User }
	owner := call(base, http.MethodPost, "/api/auth/password", map[string]string{"login": ownerLogin, "password": password},
		nil, http.StatusOK, &ownerIdentity)
	if owner == nil || ownerIdentity.User.ID != provisioned.ID || !ownerIdentity.User.IsPlatformAdmin {
		t.Fatal("the operator-provisioned administrator could not sign in through the normal password endpoint")
	}
	ownerIdentity.User = auth.User{}
	call(base, http.MethodGet, "/api/auth/current", nil, owner, http.StatusOK, &ownerIdentity)
	if ownerIdentity.User.ID != provisioned.ID || !ownerIdentity.User.IsPlatformAdmin {
		t.Fatal("the signed administrator session did not retain its operator-provisioned role")
	}
	ownerID := provisioned.ID
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User auth.User }
		session := call(base, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": password}, nil, http.StatusOK, &result)
		if result.User.ID <= 0 || session == nil || result.User.IsPlatformAdmin {
			t.Fatal("the execution API did not issue an unprivileged fixture session")
		}
		return session, result.User.ID
	}
	member, memberID := register("scylla-git-member")
	viewer, viewerID := register("scylla-git-viewer")
	const projectID, repoID, workflowID, sandboxID = "scylla-git-project", "scylla-git-repository", "scylla-git-workflow", "scylla-git-sandbox"
	project := domain.Project{ID: projectID, Name: "Git HTTPS project", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}}}
	call(base, http.MethodPut, "/api/projects", project, owner, http.StatusOK, nil)
	repository := domain.Repository{ID: repoID, ProjectID: projectID, Provider: domain.RepositoryProviderHTTPS, Name: "code",
		CloneURL: git.remote, DefaultBranch: privateExecutionGitBase}
	call(base, http.MethodPut, "/api/repositories", repository, member, http.StatusForbidden, nil)
	call(base, http.MethodPut, "/api/repositories", repository, owner, http.StatusOK, nil)
	project.DefaultRepositoryID, project.Members = repoID, nil
	call(base, http.MethodPut, "/api/projects", project, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, ProjectID: projectID, Name: "Native", Driver: domain.SandboxDriverNative},
		owner, http.StatusOK, nil)
	const script = `set -e
test -z "${AGENTFLOW_GIT_HTTP_PASSWORD-}"
test -z "${AGENTFLOW_GIT_TOKEN-}"
test -z "${AGENTFLOW_GIT_HTTP_USER-}"
git -C code rev-parse HEAD > checkout.txt
git -C code branch --show-current >> checkout.txt
cat code/proof.txt >> checkout.txt
cat checkout.txt`
	call(base, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Protected checkout", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Verify private checkout", Type: "script", ScriptLanguage: "shell", Script: script,
			ArtifactOutputs: []domain.ArtifactContract{{Name: "checkout-proof", Path: "checkout.txt", Required: true}}}}},
		owner, http.StatusOK, nil)
	call(base, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var bind struct{ Code string }
	call(base, http.MethodPost, "/api/runners/bind-codes", nil, owner, http.StatusOK, &bind)
	if bind.Code == "" {
		t.Fatal("Runner registration did not issue a one-time binding")
	}
	state := filepath.Join(root, "git-native-runner.json")
	nativeRunner := startMongoFixtureProcess(t, root, "scylla-git-native-runner", runnerBinary,
		executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+bind.Code, "GIT_SSL_CAINFO="+git.caPath),
		"-server", base, "-name", "scylla-git-runner", "-state", state, "-workspace", filepath.Join(root, "runner-work"),
		"-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	var runnerID string
	awaitMongoWorkbench(t, ctx, "native Git checkout Runner registration", func() bool {
		nativeRunner.requireRunning(t)
		var session struct{ RunnerID string }
		raw, err := os.ReadFile(state)
		if err != nil || json.Unmarshal(raw, &session) != nil || session.RunnerID == "" {
			return false
		}
		runnerID = session.RunnerID
		return true
	})
	call(base, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)

	dispatch := map[string]string{"projectId": projectID, "workflowId": workflowID, "runnerId": runnerID, "dispatchKey": "native-git-proof"}
	call(base, http.MethodPost, "/api/runs/dispatch", dispatch, viewer, http.StatusForbidden, nil)
	call(base, http.MethodPost, "/api/runs/dispatch", dispatch, member, http.StatusBadRequest, nil)
	call(base, http.MethodGet, "/api/runs/by-dispatch-key/native-git-proof?projectId="+projectID, nil, member, http.StatusNotFound, nil)
	policy := map[string]any{"host": git.authority, "platform": domain.GitPlatformOther, "addresses": []string{git.address}}
	call(base, http.MethodPost, "/api/platform/git-https-hosts", policy, member, http.StatusForbidden, nil)
	var host gitcredentialstore.HTTPSHost
	call(base, http.MethodPost, "/api/platform/git-https-hosts", policy, owner, http.StatusCreated, &host)
	credentials := fmt.Sprintf("/api/users/%d/git-http-credentials", memberID)
	credential := map[string]string{"host": git.authority, "platform": domain.GitPlatformOther, "name": "Member checkout token",
		"username": privateExecutionGitUser, "token": git.token}
	call(base, http.MethodPut, credentials, credential, viewer, http.StatusForbidden, nil)
	call(base, http.MethodPut, credentials, credential, member, http.StatusOK, nil)
	var publicCredentials json.RawMessage
	call(base, http.MethodGet, credentials, nil, member, http.StatusOK, &publicCredentials)
	if !bytes.Contains(publicCredentials, []byte(git.authority)) || bytes.Contains(publicCredentials, []byte(git.token)) {
		t.Fatal("public Git credential response lost metadata or disclosed the token")
	}
	var accepted domain.Run
	call(base, http.MethodPost, "/api/runs/dispatch", dispatch, member, http.StatusCreated, &accepted)
	if accepted.ID == "" || len(accepted.Repositories) != 1 || accepted.Repositories[0].BaseBranch != privateExecutionGitBase {
		t.Fatal("published workflow did not retain the scoped literal base branch")
	}

	// Changing the catalog after publication must leave the queued checkout
	// pinned to the selected source branch, through a replacement process.
	repository.DefaultBranch = "main"
	call(base, http.MethodPut, "/api/repositories", repository, owner, http.StatusOK, nil)
	worker := startMongoFixtureProcess(t, root, "scylla-git-worker", execution, scyllaBinaryEnv(keyspace),
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=2")
	var terminal domain.Run
	awaitMongoWorkbench(t, ctx, "private native Git checkout and original task completion", func() bool {
		worker.requireRunning(t)
		nativeRunner.requireRunning(t)
		call(base, http.MethodGet, "/api/runs/"+accepted.ID, nil, member, http.StatusOK, &terminal)
		return domain.TerminalRunStatus(terminal.Status)
	})
	if terminal.Status != "succeeded" || terminal.Nodes["proof"] == nil {
		t.Fatalf("protected native checkout did not succeed: %q", terminal.Status)
	}
	git.assertCheckout(t, terminal, terminal.Nodes["proof"].Output)
	var replay domain.Run
	call(base, http.MethodPost, "/api/runs/dispatch", dispatch, member, http.StatusCreated, &replay)
	if replay.ID != accepted.ID || replay.Repositories[0].BaseBranch != privateExecutionGitBase {
		t.Fatal("same-key reconciliation changed the frozen checkout after catalog edits")
	}
	taskID, err := scylladb.FixedNativeScriptTaskID(accepted.ID, "proof", 1)
	if err != nil {
		t.Fatal(err)
	}
	table := fmt.Sprintf("%q.mantis_execution_runner_tasks", keyspace)
	var taskPayload []byte
	if err := observer.QueryWithContext(ctx, "SELECT input_payload FROM "+table+" WHERE task_id=? AND cursor=0", taskID).
		Consistency(gocql.LocalSerial).Scan(&taskPayload); err != nil {
		t.Fatal(err)
	}
	cmdTable := fmt.Sprintf("%q.mantis_execution_run_commands", keyspace)
	var runPayload, intent []byte
	if err := observer.QueryWithContext(ctx, "SELECT run_payload,native_script FROM "+cmdTable+" WHERE command_id=?", strings.TrimPrefix(accepted.ID, "run-sc-")).
		Consistency(gocql.LocalSerial).Scan(&runPayload, &intent); err != nil {
		t.Fatal(err)
	}
	var proof struct{ Input []byte }
	if json.Unmarshal(intent, &proof) != nil || !bytes.Equal(proof.Input, taskPayload) || !bytes.Contains(taskPayload, []byte(git.remote)) {
		t.Fatal("durable native task and intent no longer agree on the frozen checkout")
	}
	for _, payload := range [][]byte{taskPayload, runPayload, proof.Input} {
		if bytes.Contains(payload, []byte(git.token)) || bytes.Contains(payload, []byte(`"gitHttpCredentials"`)) ||
			bytes.Contains(payload, []byte(`"gitHttpsOrigins"`)) {
			t.Fatal("claim-only Git HTTPS transport data leaked into a durable task or Run")
		}
	}

	worker.stop()
	dispatch["dispatchKey"] = "native-git-revoked"
	var waiting domain.Run
	call(base, http.MethodPost, "/api/runs/dispatch", dispatch, member, http.StatusCreated, &waiting)
	if waiting.ID == "" || waiting.Status != "queued" {
		t.Fatalf("fixture did not pause the second checkout before Runner claim: %q", waiting.Status)
	}
	gitAuthorities, err := scylladb.OpenGitHTTPSRepo(ctx, observer, keyspace, accounts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := gitAuthorities.DeletePlatformGitHTTPSHost(ctx, git.authority, host.Revision); err != nil {
		t.Fatal(err)
	}
	fetched := git.uploads.Load()
	replacement := startMongoFixtureProcess(t, root, "scylla-git-worker-after-revocation", execution, scyllaBinaryEnv(keyspace),
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=2")
	var blocked domain.Run
	awaitMongoWorkbench(t, ctx, "Git endpoint revocation at the native task claim", func() bool {
		replacement.requireRunning(t)
		call(base, http.MethodGet, "/api/runs/"+waiting.ID, nil, member, http.StatusOK, &blocked)
		return domain.TerminalRunStatus(blocked.Status)
	})
	if blocked.Status != "failed" || git.uploads.Load() != fetched {
		t.Fatalf("revoked Git endpoint allowed a new authenticated checkout: %q", blocked.Status)
	}
}
