// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	testScyllaExecutionProtectedGitHTTPS(t, false)
}

func TestScyllaExecutionBinaryContinuesProtectedGitHTTPSChain(t *testing.T) {
	testScyllaExecutionProtectedGitHTTPS(t, true)
}

func testScyllaExecutionProtectedGitHTTPS(t *testing.T, chain bool) {
	t.Helper()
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
	const checkGitEnvironment = `set -e
test -z "${AGENTFLOW_GIT_HTTP_PASSWORD-}"
test -z "${AGENTFLOW_GIT_TOKEN-}"
test -z "${AGENTFLOW_GIT_HTTP_USER-}"
`
	const script = checkGitEnvironment + `git -C code rev-parse HEAD > checkout.txt
git -C code branch --show-current >> checkout.txt
cat code/proof.txt >> checkout.txt
cat checkout.txt`
	workflow := domain.WorkflowDefinition{ID: workflowID, Name: "Protected checkout", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Verify private checkout", Type: "script", ScriptLanguage: "shell", Script: script,
			ArtifactOutputs: []domain.ArtifactContract{{Name: "checkout-proof", Path: "checkout.txt", Required: true}}}}}
	const retainedMarker = "local private checkout edit"
	if chain {
		workflow.Nodes[0].Script += "\nprintf '%s\\n' '" + retainedMarker + "' >> code/proof.txt"
		workflow.Nodes = append(workflow.Nodes,
			domain.WorkflowNode{ID: "review", Type: "approval", Name: "Review the checked out revision"},
			domain.WorkflowNode{ID: "continue", Type: "script", Name: "Continue the original checkout",
				Script: checkGitEnvironment + `test -n "$AGENTFLOW_WORK_BRANCHES"
grep -Fx '` + retainedMarker + `' code/proof.txt
git -C code rev-parse HEAD > continued.txt
git -C code branch --show-current >> continued.txt
cat code/proof.txt >> continued.txt
cat continued.txt`,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "continued-proof", Path: "continued.txt", Required: true}}})
		workflow.Edges = []domain.WorkflowEdge{{ID: "proof-review", Source: "proof", Target: "review", When: "success"},
			{ID: "review-continue", Source: "review", Target: "continue", When: "success"}}
	}
	call(base, http.MethodPut, "/api/workflows", workflow, owner, http.StatusOK, nil)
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
	if chain {
		path := "/api/runs/" + accepted.ID
		runs := requireNativeHTTPStore(t, func() (*scylladb.RunsRepo, error) { return scylladb.OpenRunsRepo(ctx, observer, keyspace) })
		projects := requireNativeHTTPStore(t, func() (*scylladb.ProjectsRepo, error) {
			return scylladb.OpenProjectsRepo(ctx, observer, keyspace)
		})
		runners := requireNativeHTTPStore(t, func() (*scylladb.RunnersRepo, error) {
			return scylladb.OpenRunnersRepo(ctx, observer, keyspace, accounts, projects)
		})
		tasks := requireNativeHTTPStore(t, func() (*scylladb.RunnerTasksRepo, error) {
			return scylladb.OpenRunnerTasksRepo(ctx, observer, keyspace, runners)
		})
		var waiting domain.Run
		awaitMongoWorkbench(t, ctx, "original private checkout awaiting review", func() bool {
			worker.requireRunning(t)
			nativeRunner.requireRunning(t)
			call(base, http.MethodGet, path, nil, member, http.StatusOK, &waiting)
			if domain.TerminalRunStatus(waiting.Status) {
				redact := func(message string) string { return strings.ReplaceAll(message, git.token, "[fixture credential]") }
				if proof := waiting.Nodes["proof"]; proof != nil {
					t.Logf("persisted checkout node status=%s attempt=%d reason=%q", proof.Status, proof.Attempt, redact(proof.Error))
				}
				intent, found, err := runs.ReadFixedNativeScript(ctx, accepted.ID)
				if err != nil || !found {
					t.Logf("persisted native intent found=%t err=%v", found, err)
				} else if task, found := tasks.RunnerTask(intent.Task.ID); found {
					t.Logf("persisted Runner task %s status=%s attempt=%d reason=%q", task.ID, task.Status, task.Attempt, redact(task.Error))
				}
				t.Fatalf("checkout chain stopped before review: run=%s status=%s generation=%d authenticated_uploads=%d",
					waiting.ID, waiting.Status, waiting.Generation, git.uploads.Load())
			}
			return waiting.Status == "waiting" && waiting.Nodes["review"] != nil && waiting.Nodes["review"].Status == "waiting_approval"
		})
		if proof := waiting.Nodes["proof"]; proof != nil && proof.Status == "succeeded" {
			git.assertCheckout(t, waiting, proof.Output)
		} else {
			t.Fatal("approval did not retain the completed checkout node")
		}
		held, found, err := runs.ReadFixedRunAdmission(ctx, accepted.ID)
		if err != nil || !found || held.State != scylladb.FixedAdmissionHeld || held.Run.Generation < 1 ||
			held.Run.OwnerInstanceID != "" || held.Run.Nodes["continue"] == nil || held.Run.Nodes["continue"].Status != "pending" ||
			len(held.Run.Artifacts) != 1 || held.Run.Artifacts[0].NodeID != "proof" {
			t.Fatalf("approval did not retain the original admission and artifact: %v", err)
		}
		artifacts := requireNativeHTTPStore(t, func() (*scylladb.ArtifactsRepo, error) {
			return scylladb.OpenArtifactsRepo(ctx, observer, keyspace)
		})
		readArtifact := func(id string) string {
			t.Helper()
			_, reader, err := artifacts.OpenArtifactContent(ctx, accepted.ID, id)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			content, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			return string(content)
		}
		originalArtifact := held.Run.Artifacts[0]
		originalBytes := readArtifact(originalArtifact.ID)
		workBranch := held.Run.Repositories[0].WorkBranch
		if originalBytes != git.commit+"\n"+workBranch+"\n"+executionBinaryProof+"\n" {
			t.Fatal("initial checkout artifact lost the source commit and frozen branch")
		}
		originalIntent, found, err := runs.ReadFixedNativeScript(ctx, accepted.ID)
		if err != nil || !found || originalIntent.Task.NodeID != "proof" || originalIntent.Task.Invocation == nil ||
			!originalIntent.Task.Invocation.VerifiedGitHTTPS {
			t.Fatalf("the first stage lacks its original verified checkout: %v", err)
		}
		readTaskIdentity := func(id string) string {
			t.Helper()
			task, found := tasks.RunnerTask(id)
			if !found || task.Attempt != 1 || task.Status != domain.RunnerTaskSuccess || task.Outputs == nil ||
				!domain.ValidRunnerWorkspaceIdentity(task.Outputs.WorkspaceIdentity) {
				t.Fatalf("task %q did not retain its first successful workspace receipt", id)
			}
			return task.Outputs.WorkspaceIdentity
		}
		identity := readTaskIdentity(originalIntent.Task.ID)

		// Revocation makes another verified checkout impossible. The existing
		// lease-fenced workspace and its local edit still belong to this run.
		gitAuthorities := requireNativeHTTPStore(t, func() (*scylladb.GitHTTPSRepo, error) {
			return scylladb.OpenGitHTTPSRepo(ctx, observer, keyspace, accounts, nil)
		})
		if err := gitAuthorities.DeletePlatformGitHTTPSHost(ctx, git.authority, host.Revision); err != nil {
			t.Fatal(err)
		}
		uploads := git.uploads.Load()
		gate := waiting.Nodes["review"]
		decision := domain.HumanDecision{NodeID: gate.NodeID, Expected: &domain.NodeDecisionExpectation{
			Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
		call(base, http.MethodPost, path+"/approve", decision, viewer, http.StatusForbidden, nil)
		call(base, http.MethodPost, path+"/approve", decision, member, http.StatusOK, nil)

		var final scylladb.FixedRunAdmission
		awaitMongoWorkbench(t, ctx, "original private checkout continued and cleaned", func() bool {
			worker.requireRunning(t)
			nativeRunner.requireRunning(t)
			var err error
			final, found, err = runs.ReadFixedRunAdmission(ctx, accepted.ID)
			if err != nil {
				t.Fatal(err)
			}
			return found && final.State == scylladb.FixedAdmissionReleased
		})
		approved := final.Run.Nodes["review"]
		continued := final.Run.Nodes["continue"]
		if final.Run.Status != "succeeded" || final.Run.Generation <= held.Run.Generation ||
			final.Ticket.Sequence != held.Ticket.Sequence || final.Run.WorkspaceCleanedAt.IsZero() ||
			approved == nil || approved.Approval == nil || approved.Approval.UserID != memberID ||
			continued == nil || continued.Attempt != 1 || !strings.Contains(continued.Output, originalBytes+retainedMarker) ||
			git.uploads.Load() != uploads {
			t.Fatalf("approval, original worktree or cleanup proof changed after Git origin revocation (status=%s generation=%d uploads=%d)",
				final.Run.Status, final.Run.Generation, git.uploads.Load())
		}
		if _, err := os.Stat(filepath.Join(root, "runner-work", "runs", accepted.ID)); !os.IsNotExist(err) {
			t.Fatalf("Runner retained the cleaned workspace: %v", err)
		}
		intent, found, err := runs.ReadFixedNativeScript(ctx, accepted.ID)
		if err != nil || !found || !intent.Completed || intent.Task.Action != domain.RunnerTaskActionContinueScript ||
			intent.Task.ExpectedWorkspaceIdentity != identity || intent.Task.Invocation == nil ||
			intent.Task.Invocation.VerifiedGitHTTPS || intent.Task.Invocation.GitHTTPUserID != 0 ||
			len(intent.Task.Invocation.Repositories)+len(intent.Task.Invocation.GitHTTPCredentials)+len(intent.Task.Invocation.GitHTTPSOrigins) != 0 ||
			readTaskIdentity(intent.Task.ID) != identity || readTaskIdentity(originalIntent.Task.ID) != identity {
			t.Fatalf("continuation requested another checkout or lost the original workspace receipt: %v", err)
		}
		var finalArtifact domain.Artifact
		for _, artifact := range final.Run.Artifacts {
			if artifact.NodeID == "continue" && artifact.Name == "continued-proof" {
				finalArtifact = artifact
				break
			}
		}
		if readArtifact(originalArtifact.ID) != originalBytes || finalArtifact.ID == "" ||
			readArtifact(finalArtifact.ID) != originalBytes+retainedMarker+"\n" {
			t.Fatal("cleanup changed the first artifact or lost the continued checkout artifact")
		}
		var replay domain.Run
		call(base, http.MethodPost, "/api/runs/dispatch", dispatch, member, http.StatusCreated, &replay)
		if replay.ID != accepted.ID || len(replay.Repositories) != 1 || replay.Repositories[0].WorkBranch != workBranch || replay.Status != "succeeded" {
			t.Fatal("replay after origin revocation changed the original chain")
		}
		t.Logf("protected checkout continued after origin revocation, generation %d to %d, authenticated uploads %d to %d, original artifacts and cleanup verified",
			held.Run.Generation, final.Run.Generation, uploads, git.uploads.Load())
		return
	}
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
