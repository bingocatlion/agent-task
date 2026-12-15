// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryCalendarResumesOriginalScheduledIssue(t *testing.T) {
	executionBin := os.Getenv("MANTIS_EXECUTION_BIN")
	if executionBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN")
	}
	runnerBin := scyllaNativeRunnerBinary(t)
	_, writer, reader, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true")
	call := mongoExecutionHTTPCall(t, ctx)
	catalog, err := scylladb.AuditCatalog(ctx, writer, keyspace)
	if err != nil || catalog.Version < 20 || catalog.Version != catalog.TargetVersion || catalog.History[19].Version != 20 {
		t.Fatalf("fixture does not include the applied v20 Issue calendar catalog: %+v %v", catalog, err)
	}
	schema := fmt.Sprintf("schema_version=%d keyspace=%s", catalog.Version, keyspace)
	startAPI := func(name string) string {
		t.Helper()
		process := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
		base := executionProcessURL(t, ctx, process)
		var health struct{ Role string }
		call(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
		if health.Role != "api" || !strings.Contains(process.logs(), "ScyllaDB execution API ready "+schema) {
			t.Fatalf("%s did not become ready as a current API-only process:\n%s", name, process.logs())
		}
		return base
	}
	startWorker := func(name string) mongoFixtureProcess {
		t.Helper()
		return startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	}
	awaitWorker := func(process mongoFixtureProcess) string {
		t.Helper()
		var workerID string
		awaitMongoWorkbench(t, ctx, "ScyllaDB calendar Worker readiness", func() bool {
			process.requireRunning(t)
			for _, line := range strings.Split(process.logs(), "\n") {
				if _, identity, ok := strings.Cut(line, "ScyllaDB execution Worker ready worker_id="); ok {
					workerID, _, ok = strings.Cut(identity, " "+schema)
					return ok && workerID != ""
				}
			}
			return false
		})
		return workerID
	}
	primary, peer := startAPI("scylla-calendar-api"), startAPI("scylla-calendar-peer")
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		session := call(primary, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-issue-calendar-fixture-passphrase"}, nil, http.StatusOK, &result)
		if session == nil || result.User.ID <= 0 {
			t.Fatalf("registration did not issue a session for %s", login)
		}
		return session, result.User.ID
	}
	owner, ownerID := register("scylla-calendar-owner")
	member, memberID := register("scylla-calendar-member")
	viewer, viewerID := register("scylla-calendar-viewer")
	outsider, outsiderID := register("scylla-calendar-outsider")
	const projectID, otherProjectID = "scylla-calendar-project", "scylla-calendar-other-project"
	const workflowID, sandboxID, scheduleID = "scylla-calendar-flow", "scylla-calendar-native", "scylla-native-issue-calendar"
	call(primary, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Native Issue calendar", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	call(peer, http.MethodPut, "/api/projects", domain.Project{ID: otherProjectID, Name: "Other project", OwnerID: outsiderID},
		outsider, http.StatusOK, nil)
	for _, api := range []string{primary, peer} {
		var capabilities struct{ IssueCalendarEnabled, SchedulerEnabled bool }
		call(api, http.MethodGet, "/api/capabilities", nil, member, http.StatusOK, &capabilities)
		if !capabilities.IssueCalendarEnabled || capabilities.SchedulerEnabled {
			t.Fatalf("v20 API returned unexpected calendar capabilities: %+v", capabilities)
		}
	}
	call(primary, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Calendar native sandbox",
		ProjectID: projectID, Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	const proof, proofFile = "Original native Runner output for Issue calendar", "calendar-proof.txt"
	call(primary, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Native calendar proof",
		ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script: "printf '%s\\n' '" + proof + "'; printf '%s' '" + proof + "' > " + proofFile},
			{ID: "gate", Name: "Review the Runner output", Type: "approval"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	call(primary, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var issue domain.Issue
	call(peer, http.MethodPost, "/api/issues", domain.Issue{ProjectID: projectID, Title: "Run the original calendar occurrence",
		Status: "todo", WorkflowID: workflowID, AssigneeUserID: ownerID}, member, http.StatusOK, &issue)
	if issue.ID == "" || issue.ProjectID != projectID || issue.WorkflowID != workflowID || issue.LatestTaskID != "" {
		t.Fatalf("API did not create the intended pending Issue: %+v", issue)
	}
	issuePath := "/api/issues/" + url.PathEscape(issue.ID)
	var binding struct{ Code string }
	call(primary, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	if binding.Code == "" {
		t.Fatal("Scylla API did not issue a Runner binding code")
	}
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, writer, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	runnerTasks, err := scylladb.OpenRunnerTasksRepo(ctx, writer, keyspace, runners)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := scylladb.OpenRunsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBin, primary, binding.Code, runners, ownerID)
	call(primary, http.MethodPut, "/api/runners/"+url.PathEscape(runnerID)+"/shared-projects",
		map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)

	// A distant cron time makes fixture clock changes the only source of due work.
	collection := "/api/projects/" + projectID + "/issue-schedules"
	schedulePath := collection + "/" + scheduleID
	occurrencesPath := schedulePath + "/occurrences"
	hour := (time.Now().In(cronexpr.Location).Hour() + 12) % 24
	body := map[string]any{"issueId": issue.ID, "workflowId": workflowID, "runnerId": runnerID,
		"cron": fmt.Sprintf("0 %d * * *", hour), "enabled": true, "version": 0}
	call(primary, http.MethodPut, schedulePath, body, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodPut, schedulePath, body, outsider, http.StatusForbidden, nil)
	var schedule issuestore.IssueSchedule
	call(primary, http.MethodPut, schedulePath, body, member, http.StatusOK, &schedule)
	if schedule.ID != scheduleID || schedule.ProjectID != projectID || schedule.IssueID != issue.ID || schedule.WorkflowID != workflowID ||
		schedule.Version != 1 || schedule.ActorID != memberID || schedule.RunnerID != runnerID || !schedule.Enabled || schedule.NextRunAt.IsZero() {
		t.Fatalf("packaged API did not publish the intended calendar: %+v", schedule)
	}
	for _, role := range []*http.Cookie{owner, member, viewer} {
		var items []issuestore.IssueSchedule
		call(peer, http.MethodGet, collection, nil, role, http.StatusOK, &items)
		if len(items) != 1 || items[0] != schedule {
			t.Fatalf("peer API returned a different saved calendar: %+v", items)
		}
	}
	call(peer, http.MethodGet, collection, nil, outsider, http.StatusForbidden, nil)
	call(primary, http.MethodGet, occurrencesPath, nil, outsider, http.StatusForbidden, nil)
	var otherOccurrences []issuestore.IssueOccurrence
	call(peer, http.MethodGet, "/api/projects/"+otherProjectID+"/issue-schedules/"+scheduleID+"/occurrences",
		nil, outsider, http.StatusOK, &otherOccurrences)
	if len(otherOccurrences) != 0 {
		t.Fatalf("the other project saw foreign occurrences: %+v", otherOccurrences)
	}

	runner.stop()
	awaitMongoWorkbench(t, ctx, "the bound Runner to disconnect", func() bool {
		registered, found := runners.Runner(runnerID)
		return found && registered.OwnerUserID == ownerID && registered.Status == domain.RunnerStatusOffline
	})
	first, second := startWorker("scylla-calendar-worker-a"), startWorker("scylla-calendar-worker-b")
	firstID, secondID := awaitWorker(first), awaitWorker(second)
	if firstID == secondID {
		t.Fatal("competing Workers did not have distinct process identities")
	}
	isolate := scyllaBinaryCalendarFixture{ctx: ctx, session: writer, keyspace: keyspace, projectID: projectID, scheduleID: scheduleID}
	due := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute)
	isolate.retime(t, due, 0)
	var original scyllaBinaryCalendarOccurrence
	awaitMongoWorkbench(t, ctx, "a persisted, prepared occurrence while both Workers run and the Runner is offline", func() bool {
		first.requireRunning(t)
		second.requireRunning(t)
		var found bool
		original, found = isolate.occurrence(t, due)
		return found && original.SourceDigest != ""
	})
	if original.Generation != 1 || original.Value.Status != "claimed" || original.Value.TaskID != "" || original.Value.RunID != "" ||
		original.Value.ID.ScheduleID != scheduleID || !original.Value.ID.DueAt.Equal(due) || original.Value.Version != schedule.Version ||
		original.Value.ProjectID != projectID || original.Value.WorkflowID != workflowID || original.Value.RunnerID != runnerID ||
		original.Principal != ownerID || original.FlowVersion <= 0 || original.FlowRevision <= 0 || original.AuthorizedRevision != 0 ||
		original.Intent.Mode != "scheduled" || original.Intent.ProjectID != projectID || original.Intent.IssueID != issue.ID ||
		original.Intent.ActorID != memberID || original.Intent.Key == "" || original.Intent.Fingerprint == "" {
		t.Fatalf("Workers did not persist exactly one prepared occurrence before dispatch: %+v", original)
	}
	first.stop()
	second.stop()
	var claimed []issuestore.IssueOccurrence
	call(peer, http.MethodGet, occurrencesPath, nil, viewer, http.StatusOK, &claimed)
	if len(claimed) != 1 || claimed[0] != original.Value {
		t.Fatalf("the other API did not expose the original claim after both Workers stopped: %+v", claimed)
	}
	var issueRuns []domain.Run
	call(primary, http.MethodGet, issuePath+"/runs", nil, viewer, http.StatusOK, &issueRuns)
	if len(issueRuns) != 0 {
		t.Fatalf("the offline Runner's Issue unexpectedly had a Run before takeover: %+v", issueRuns)
	}
	issuePartition := ` FROM "` + keyspace + `".mantis_execution_issues WHERE issue_id=? AND kind=5`
	ticketPartition := ` FROM "` + keyspace + `".mantis_execution_fixed_admission WHERE runner_id=? AND kind=2 AND sequence=0`
	assertScyllaBinaryCalendarPartition(t, ctx, reader, `SELECT entry_id`+issuePartition, issue.ID, "")
	assertScyllaBinaryCalendarPartition(t, ctx, reader, `SELECT run_id`+ticketPartition, runnerID, "")
	isolate.retime(t, due, original.Generation)
	if aged, found := isolate.occurrence(t, due); !found || aged != original {
		t.Fatalf("expiring the fixture lease changed its prepared occurrence: %+v", aged)
	}

	runnerRoot := filepath.Dir(runner.logPath)
	resumedRunner := startMongoFixtureProcess(t, runnerRoot, "scylla-calendar-runner-reconnected", runnerBin,
		executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding.Code, "PATH="+filepath.Join(runnerRoot, "bin")),
		"-server", primary, "-name", "scylla-native-runner", "-state", filepath.Join(runnerRoot, "runner.json"),
		"-workspace", filepath.Join(runnerRoot, "workspace"), "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	awaitMongoWorkbench(t, ctx, "the original Runner to reconnect from its saved state", func() bool {
		resumedRunner.requireRunning(t)
		registered, found := runners.Runner(runnerID)
		return found && registered.OwnerUserID == ownerID && registered.Status == domain.RunnerStatusOnline && registered.SupportsRecoverableWorkspaceCleanup()
	})
	successor := startWorker("scylla-calendar-worker-successor")
	successorID := awaitWorker(successor)
	if successorID == firstID || successorID == secondID {
		t.Fatal("replacement Worker reused an earlier process identity")
	}
	var resumed scyllaBinaryCalendarOccurrence
	awaitMongoWorkbench(t, ctx, "the replacement Worker to finish the original calendar occurrence", func() bool {
		successor.requireRunning(t)
		resumedRunner.requireRunning(t)
		var found bool
		resumed, found = isolate.occurrence(t, due)
		if found && resumed.Value.Status != "claimed" && resumed.Value.Status != "succeeded" {
			t.Fatalf("the original occurrence settled without its native execution: %+v", resumed)
		}
		return found && resumed.Value.Status == "succeeded"
	})
	completed := resumed.Value
	if completed.ID != original.Value.ID || completed.Version != original.Value.Version || completed.ProjectID != projectID ||
		completed.WorkflowID != workflowID || completed.RunnerID != runnerID || completed.TaskID != original.Intent.TaskID(workflowID) ||
		completed.RunID == "" || completed.FinishedAt.IsZero() || resumed.Generation != original.Generation+1 || resumed.Intent != original.Intent ||
		resumed.SourceDigest != original.SourceDigest || resumed.Principal != original.Principal || resumed.FlowVersion != original.FlowVersion ||
		resumed.FlowRevision != original.FlowRevision || resumed.AuthorizedRevision <= 0 {
		t.Fatalf("takeover changed the original due identity, prepared context, or execution IDs: original=%+v resumed=%+v", original, resumed)
	}
	call(peer, http.MethodGet, occurrencesPath, nil, viewer, http.StatusOK, &claimed)
	if len(claimed) != 1 || claimed[0] != completed {
		t.Fatalf("peer API did not expose the one original completed occurrence: %+v", claimed)
	}
	call(peer, http.MethodGet, "/api/projects/"+otherProjectID+"/issue-schedules/"+scheduleID+"/occurrences",
		nil, outsider, http.StatusOK, &otherOccurrences)
	if len(otherOccurrences) != 0 {
		t.Fatalf("the other project saw a completed foreign occurrence: %+v", otherOccurrences)
	}
	var receipt struct {
		Intent       issuestore.DispatchIntent
		State        string
		Task         domain.Task
		SourceDigest string
		Calendar     struct {
			ID      issuestore.OccurrenceID
			Version int64
		}
	}
	payload, publishOp := readScyllaBinaryIssueDispatchReceipt(t, ctx, reader, keyspace, issue.ID, original.Intent.Key)
	if err := json.Unmarshal(payload, &receipt); err != nil || receipt.State != "published" || receipt.Intent != original.Intent ||
		receipt.SourceDigest != original.SourceDigest || receipt.Calendar.ID != completed.ID || receipt.Calendar.Version != completed.Version ||
		receipt.Task.ID != completed.TaskID || receipt.Task.RunID != completed.RunID || receipt.Task.IssueID != issue.ID ||
		receipt.Task.WorkflowID != workflowID || receipt.Task.DispatchMode != "scheduled" || receipt.Task.TriggerOrigin != "timer" ||
		receipt.Task.ScheduleJobID != scheduleID {
		t.Fatalf("calendar did not keep the original published timer Task and receipt: %+v error=%v", receipt, err)
	}

	runPath := "/api/runs/" + url.PathEscape(completed.RunID)
	var waiting domain.Run
	awaitMongoWorkbench(t, ctx, "the original native Runner attempt to reach approval", func() bool {
		successor.requireRunning(t)
		resumedRunner.requireRunning(t)
		call(primary, http.MethodGet, runPath, nil, viewer, http.StatusOK, &waiting)
		if domain.TerminalRunStatus(waiting.Status) {
			t.Fatalf("scheduled Run reached %s before approval: %+v", waiting.Status, waiting.Nodes["proof"])
		}
		return waiting.Status == "waiting" && waiting.Nodes["gate"] != nil && waiting.Nodes["gate"].Status == "waiting_approval"
	})
	target, proofNode, gate := waiting.ExecutionContext, waiting.Nodes["proof"], waiting.Nodes["gate"]
	if waiting.ID != completed.RunID || waiting.WorkflowID != workflowID || target.ProjectID != projectID || target.IssueID != issue.ID ||
		target.TaskID != completed.TaskID || target.ResponsibleUserID != ownerID || target.ExecutionRunnerID != runnerID ||
		target.ExecutionMode != domain.ExecutionModeRunner || !target.ExecutionPinned || proofNode == nil || proofNode.Attempt != 1 ||
		proofNode.Status != "succeeded" || !strings.Contains(proofNode.Output, proof) {
		t.Fatalf("Run did not retain the original Issue, Task, execution target and script output: %+v proof=%+v", target, proofNode)
	}
	workspace := filepath.Join(runnerRoot, "workspace", "runs", completed.RunID)
	if data, err := os.ReadFile(filepath.Join(workspace, "workspace", proofFile)); err != nil || string(data) != proof {
		t.Fatalf("the original Runner did not retain its shell output in the Run workspace: %q (%v)", data, err)
	}
	var result struct{ Issue issueDeletionView }
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: "Reviewed the original scheduled Runner output",
		Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	call(primary, http.MethodPost, runPath+"/approve", decision, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodPost, runPath+"/approve", decision, member, http.StatusOK, nil)
	var settled scylladb.FixedRunAdmission
	awaitMongoWorkbench(t, ctx, "approval, original Runner cleanup and single ticket release", func() bool {
		successor.requireRunning(t)
		resumedRunner.requireRunning(t)
		var found bool
		settled, found, err = runs.ReadFixedRunAdmission(ctx, completed.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if !found || settled.State != scylladb.FixedAdmissionReleased {
			return false
		}
		call(peer, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &result)
		return result.Issue.Status == "in_review" && result.Issue.LatestTaskID == completed.TaskID
	})
	approved := settled.Run.Nodes["gate"]
	if settled.Run.Status != "succeeded" || approved == nil || approved.Approval == nil || approved.Approval.UserID != memberID ||
		settled.Run.WorkspaceCleanedAt.IsZero() || settled.Ticket.RunID != completed.RunID || settled.Ticket.RunnerID != runnerID ||
		settled.Ticket.Sequence != 1 || settled.Ticket.Epoch != 1 || settled.Ticket.Version != 3 {
		t.Fatalf("Run did not retain its member approval and release its original ticket: %+v", settled.Ticket)
	}
	if _, err := os.Stat(workspace); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace remained after the original Runner confirmed cleanup: %v", err)
	}
	attemptID, err := scylladb.FixedNativeScriptTaskID(completed.RunID, proofNode.NodeID, proofNode.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	tasks := scyllaBinaryIssueRunnerTasks(t, runnerTasks, completed.RunID)
	script := tasks[attemptID]
	var cleanup domain.RunnerTask
	for _, task := range tasks {
		if task.Action == domain.RunnerTaskActionCleanupRun {
			cleanup = task
		}
	}
	if len(tasks) != 2 || script.RunnerID != runnerID || script.Attempt != 1 || script.Status != domain.RunnerTaskSuccess ||
		script.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(script.Outputs.WorkspaceIdentity) ||
		cleanup.RunnerID != runnerID || cleanup.Attempt != 1 || cleanup.Status != domain.RunnerTaskSuccess || cleanup.CompletedAt == nil ||
		!cleanup.CompletedAt.Equal(settled.Run.WorkspaceCleanedAt) || cleanup.ExpectedWorkspaceIdentity != script.Outputs.WorkspaceIdentity {
		t.Fatalf("expected one native script and one cleanup of its workspace: script=%+v cleanup=%+v", script, cleanup)
	}
	dispatches := 0
	for _, operation := range result.Issue.Operations {
		if operation.Action == "dispatch" {
			dispatches++
			if operation.ActorUserID != memberID || operation.At.IsZero() {
				t.Fatalf("timer dispatch audit lost its calendar author's identity or time: %+v", operation)
			}
		}
	}
	if dispatches != 1 {
		t.Fatalf("the Issue has %d dispatch audit entries, want one", dispatches)
	}

	// Exercise the production replay adapter with the displaced Worker lease.
	issues, err := scylladb.OpenIssuesRepo(ctx, writer, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := scylladb.OpenRunsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := scylladb.OpenFixedAdmissionCoordinator(ctx, writer, keyspace, authority, runners)
	if err != nil {
		t.Fatal(err)
	}
	dispatch, err := scylladb.NewIssueDispatches(issues, admission, runnerTasks, nil)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, writer, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	calendar, err := scylladb.OpenIssueCalendar(ctx, writer, keyspace, dispatch, workflows)
	if err != nil {
		t.Fatal(err)
	}
	oldLease := issuestore.CalendarLease{ID: completed.ID, Generation: original.Generation}
	if _, err := dispatch.ReplayIssueOccurrence(ctx, oldLease); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("displaced Worker generation could replay the saved occurrence: %v", err)
	}
	if err := calendar.FailIssueOccurrence(ctx, oldLease, "already_started"); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("displaced Worker generation could overwrite the outcome: %v", err)
	}
	lease := issuestore.CalendarLease{ID: completed.ID, Generation: resumed.Generation}
	if replay, err := dispatch.ReplayIssueOccurrence(ctx, lease); err != nil || replay.Created ||
		replay.Task.ID != completed.TaskID || replay.Run.ID != completed.RunID {
		t.Fatalf("current generation could not recover the original published result: %+v (%v)", replay.Task, err)
	}
	if after, found := isolate.occurrence(t, due); !found || after != resumed {
		t.Fatalf("replaying either Worker generation changed the completed occurrence: %+v", after)
	}
	if _, op := readScyllaBinaryIssueDispatchReceipt(t, ctx, reader, keyspace, issue.ID, original.Intent.Key); op != publishOp {
		t.Fatal("calendar replay rewrote the original dispatch receipt")
	}
	call(peer, http.MethodGet, issuePath+"/runs", nil, owner, http.StatusOK, &issueRuns)
	if len(issueRuns) != 1 || issueRuns[0].ID != completed.RunID {
		t.Fatalf("calendar takeover published more than the original Issue Run: %+v", issueRuns)
	}
	assertScyllaBinaryCalendarPartition(t, ctx, reader, `SELECT entry_id`+issuePartition, issue.ID, original.Intent.Key)
	assertScyllaBinaryCalendarPartition(t, ctx, reader, `SELECT run_id`+ticketPartition, runnerID, completed.RunID)

	body["enabled"] = false
	call(primary, http.MethodPut, schedulePath, body, member, http.StatusConflict, nil)
	body["version"] = schedule.Version
	var disabled issuestore.IssueSchedule
	call(peer, http.MethodPut, schedulePath, body, owner, http.StatusOK, &disabled)
	if disabled.Enabled || !disabled.NextRunAt.IsZero() || disabled.Version != 2 || disabled.ActorID != ownerID {
		t.Fatalf("project owner did not disable the calendar with its current version: %+v", disabled)
	}
	t.Logf("Scylla v20 calendar %s due %s recovered generation %d→%d after two Workers stopped; Issue=%s Task=%s Run=%s Runner=%s approved and cleaned",
		scheduleID, due.Format(time.RFC3339), original.Generation, resumed.Generation, issue.ID, completed.TaskID, completed.RunID, runnerID)
}

type scyllaBinaryCalendarOccurrence struct {
	Value              issuestore.IssueOccurrence `json:"value"`
	Generation         int64                      `json:"generation"`
	Intent             issuestore.DispatchIntent  `json:"intent"`
	SourceDigest       string                     `json:"sourceDigest"`
	Principal          int64                      `json:"principal"`
	FlowVersion        int                        `json:"workflowVersion"`
	FlowRevision       int                        `json:"workflowRevision"`
	AuthorizedRevision int64                      `json:"authorizedIssueRevision"`
}

type scyllaBinaryCalendarFixture struct {
	ctx                             context.Context
	session                         *gocql.Session
	keyspace, projectID, scheduleID string
}

func (f scyllaBinaryCalendarFixture) occurrence(t *testing.T, due time.Time) (scyllaBinaryCalendarOccurrence, bool) {
	t.Helper()
	var item scyllaBinaryCalendarOccurrence
	var payload []byte
	var project string
	query := `SELECT project_id,payload FROM "` + f.keyspace + `".mantis_execution_issue_calendar WHERE schedule_id=? AND kind=1 AND due_ms=?`
	err := f.session.QueryWithContext(f.ctx, query, f.scheduleID, due.UnixMilli()).Consistency(gocql.LocalSerial).Scan(&project, &payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return item, false
	}
	if err != nil || project != f.projectID {
		t.Fatalf("could not read the exact fixture occurrence: project=%s error=%v", project, err)
	}
	if err := json.Unmarshal(payload, &item); err != nil {
		t.Fatal(err)
	}
	return item, true
}

// retime changes the fixture's clock through the normal v20 index/head shape.
// Workers create and publish every occurrence. Expiry leaves its row untouched.
func (f scyllaBinaryCalendarFixture) retime(t *testing.T, due time.Time, generation int64) {
	t.Helper()
	authority := `"` + f.keyspace + `".mantis_execution_issue_calendar`
	directory := `"` + f.keyspace + `".mantis_execution_issue_calendar_due`
	var head struct {
		Schedule     issuestore.IssueSchedule `json:"schedule"`
		Generation   int64                    `json:"generation"`
		LeaseUntilMS int64                    `json:"leaseUntilMs,omitempty"`
		LastDueMS    int64                    `json:"lastDueMs,omitempty"`
		ReadyOp      gocql.UUID               `json:"readyOperation,omitempty"`
		ProjectOp    gocql.UUID               `json:"projectOperation,omitempty"`
	}
	var payload []byte
	var revision, oldReady, oldLease, now int64
	var operation gocql.UUID
	var project string
	query := `SELECT project_id,revision,operation_id,payload,ready_ms,lease_until_ms,toUnixTimestamp(now()) FROM ` + authority +
		` WHERE schedule_id=? AND kind=0 AND due_ms=0`
	if err := f.session.QueryWithContext(f.ctx, query, f.scheduleID).Consistency(gocql.LocalSerial).
		Scan(&project, &revision, &operation, &payload, &oldReady, &oldLease, &now); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(payload, &head); err != nil || project != f.projectID || head.Schedule.ProjectID != f.projectID ||
		head.Schedule.ID != f.scheduleID || !head.Schedule.Enabled || head.Generation != generation || oldLease != head.LeaseUntilMS {
		t.Fatalf("fixture clock change did not match the exact calendar head: project=%s generation=%d error=%v", project, head.Generation, err)
	}
	ready := due.UnixMilli()
	if generation == 0 {
		if oldLease != 0 || oldReady != head.Schedule.NextRunAt.UnixMilli() || oldReady <= now || ready >= now {
			t.Fatal("fixture did not find the original unclaimed future schedule")
		}
		head.Schedule.NextRunAt = due
	} else {
		if oldReady != oldLease || oldLease <= now || head.LastDueMS != ready || !head.Schedule.NextRunAt.Equal(due) {
			t.Fatal("fixture did not find the live lease on the original due instant")
		}
		ready = now - time.Second.Milliseconds()
		if ready <= head.LastDueMS {
			t.Fatal("fixture expiry must follow the original due instant")
		}
		head.LeaseUntilMS = ready
	}
	dueOp, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	headOp, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	head.ReadyOp = dueOp
	payload, err = json.Marshal(head)
	if err != nil {
		t.Fatal(err)
	}
	cas := func(statement string, args ...any) {
		t.Helper()
		applied, err := f.session.QueryWithContext(f.ctx, statement, args...).Consistency(gocql.LocalQuorum).
			SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(map[string]any{})
		if err != nil || !applied {
			t.Fatalf("fixture clock CAS failed: applied=%t error=%v", applied, err)
		}
	}
	const dueBuckets = 16
	bucket := int(sha256.Sum256([]byte(f.scheduleID))[0]) % dueBuckets
	cas(`INSERT INTO `+directory+` (bucket,ready_ms,schedule_id,operation_id,project_id,predecessor_revision,staged_ms)`+
		` VALUES (?,?,?,?,?,?,toUnixTimestamp(now())) IF NOT EXISTS`, bucket, ready, f.scheduleID, dueOp, f.projectID, revision)
	cas(`UPDATE `+authority+` SET revision=?,operation_id=?,payload=?,ready_ms=?,lease_until_ms=?`+
		` WHERE schedule_id=? AND kind=0 AND due_ms=0 IF project_id=? AND revision=? AND operation_id=? AND ready_ms=? AND lease_until_ms=?`,
		revision+1, headOp, payload, ready, head.LeaseUntilMS, f.scheduleID, f.projectID, revision, operation, oldReady, oldLease)
}

func assertScyllaBinaryCalendarPartition(t *testing.T, ctx context.Context, session *gocql.Session, query, scope, want string) {
	t.Helper()
	rows := session.QueryWithContext(ctx, query, scope).Consistency(gocql.LocalQuorum).Iter()
	var id string
	var ids []string
	for rows.Scan(&id) {
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if want == "" && len(ids) == 0 || len(ids) == 1 && ids[0] == want {
		return
	}
	t.Fatalf("fixture partition %s has records %q, expected only %q", scope, ids, want)
}
